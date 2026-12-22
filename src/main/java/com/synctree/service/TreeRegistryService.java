package com.synctree.service;

import com.synctree.config.SyncTreeProperties;
import com.synctree.core.SyncTreeEngine;
import com.synctree.dto.ActiveLocksResponse;
import com.synctree.dto.AddNodeRequest;
import com.synctree.dto.CreateTreeRequest;
import com.synctree.dto.NestedNodeDto;
import com.synctree.dto.NodeDefinitionDto;
import com.synctree.dto.TreeDeletedResponse;
import com.synctree.exception.InvalidRequestException;
import com.synctree.exception.InvalidTreeException;
import com.synctree.exception.LockOperationException;
import com.synctree.exception.TreeAlreadyExistsException;
import com.synctree.exception.TreeNotFoundException;
import com.synctree.model.ActiveLockEntry;
import com.synctree.model.InvariantReport;
import com.synctree.model.LockResult;
import com.synctree.model.NodeDeletionResult;
import com.synctree.model.NodeStatus;
import com.synctree.model.TreeMetricsSnapshot;
import com.synctree.model.TreeNodeDefinition;
import com.synctree.model.TreeSnapshot;
import com.synctree.model.TreeSummary;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Application service coordinating multiple named {@link SyncTreeEngine} instances.
 */
@Service
public class TreeRegistryService {

    private static final Logger log = LoggerFactory.getLogger(TreeRegistryService.class);
    private static final Pattern TREE_ID_PATTERN = Pattern.compile("^[a-zA-Z0-9._-]+$");
    private static final int MAX_TREE_ID_LENGTH = 100;
    private static final int MAX_OWNER_ID_LENGTH = 128;

    private final TreeRepository repository;
    private final SyncTreeProperties properties;

    public TreeRegistryService(TreeRepository repository, SyncTreeProperties properties) {
        this.repository = repository;
        this.properties = properties;
    }

    public TreeSnapshot createTree(CreateTreeRequest request) {
        if (request == null) {
            throw new InvalidRequestException("Request body must not be null.");
        }
        String treeId = resolveTreeId(request.treeId());
        if (repository.exists(treeId)) {
            throw new TreeAlreadyExistsException(treeId);
        }

        List<TreeNodeDefinition> definitions = extractDefinitions(request, properties.getMaxTreeNodes());
        SyncTreeEngine engine = new SyncTreeEngine(
                treeId,
                request.name(),
                definitions,
                Duration.ofMillis(properties.getDefaultLockTimeoutMs()),
                properties.getMaxTreeNodes()
        );
        repository.saveIfAbsent(engine, properties.getMaxTrees());

        TreeSnapshot snapshot = engine.getSnapshot();
        log.info("Created tree '{}' with {} node(s)", treeId, snapshot.nodeCount());
        return snapshot;
    }

    public List<TreeSummary> listTrees() {
        List<TreeSummary> summaries = new ArrayList<>();
        for (SyncTreeEngine engine : repository.findAll()) {
            try {
                summaries.add(engine.getSummary());
            } catch (TreeNotFoundException ignored) {
                // Concurrently deleted between findAll() and getSummary().
            }
        }
        return List.copyOf(summaries);
    }

    public TreeSnapshot getTreeSnapshot(String treeId) {
        return requireEngine(treeId).getSnapshot();
    }

    public TreeDeletedResponse deleteTree(String treeId, boolean force) {
        String normalizedId = normalizeTreeIdParam(treeId);
        SyncTreeEngine engine = requireEngine(normalizedId);
        int droppedLocks = engine.markDeletedIfAllowed(force);
        repository.remove(normalizedId, engine);
        log.info("Deleted tree '{}' (force={}, droppedActiveLocks={})", normalizedId, force, droppedLocks);
        return new TreeDeletedResponse(normalizedId, true, droppedLocks);
    }

    public NodeStatus addNode(String treeId, AddNodeRequest request) {
        if (request == null) {
            throw new InvalidRequestException("Request body must not be null.");
        }
        return requireEngine(treeId).addNode(request.parentId(), request.nodeId(), request.label());
    }

    public NodeDeletionResult deleteNode(String treeId, String nodeId) {
        return requireEngine(treeId).deleteNode(nodeId);
    }

    public LockResult lock(String treeId, String nodeId, String bodyOwnerId, String headerOwnerId) {
        String ownerId = resolveOwnerId(bodyOwnerId, headerOwnerId);
        LockResult result = requireEngine(treeId).lock(nodeId, ownerId);
        if (!result.success()) {
            throw new LockOperationException(result);
        }
        return result;
    }

    public LockResult unlock(String treeId, String nodeId, String bodyOwnerId, String headerOwnerId) {
        String ownerId = resolveOwnerId(bodyOwnerId, headerOwnerId);
        LockResult result = requireEngine(treeId).unlock(nodeId, ownerId);
        if (!result.success()) {
            throw new LockOperationException(result);
        }
        return result;
    }

    public LockResult upgrade(String treeId, String nodeId, String bodyOwnerId, String headerOwnerId) {
        String ownerId = resolveOwnerId(bodyOwnerId, headerOwnerId);
        LockResult result = requireEngine(treeId).upgrade(nodeId, ownerId);
        if (!result.success()) {
            throw new LockOperationException(result);
        }
        return result;
    }

    public NodeStatus getNodeStatus(String treeId, String nodeId) {
        return requireEngine(treeId).getNodeStatus(nodeId);
    }

    public ActiveLocksResponse getActiveLocks(String treeId) {
        String normalizedId = normalizeTreeIdParam(treeId);
        List<ActiveLockEntry> locks = requireEngine(normalizedId).getActiveLocks();
        return new ActiveLocksResponse(normalizedId, locks.size(), locks);
    }

    public TreeMetricsSnapshot getMetrics(String treeId) {
        return requireEngine(treeId).getMetrics();
    }

    public InvariantReport verifyInvariants(String treeId) {
        return requireEngine(treeId).verifyInvariants();
    }

    private SyncTreeEngine requireEngine(String treeId) {
        String normalizedId = normalizeTreeIdParam(treeId);
        return repository.findById(normalizedId)
                .orElseThrow(() -> new TreeNotFoundException(normalizedId));
    }

    private static String normalizeTreeIdParam(String treeId) {
        if (treeId == null || treeId.isBlank()) {
            throw new InvalidRequestException("INVALID_TREE_ID", "treeId must not be null or blank.");
        }
        return treeId.trim();
    }

    private static String resolveTreeId(String rawTreeId) {
        if (rawTreeId == null || rawTreeId.isBlank()) {
            return "tree-" + UUID.randomUUID().toString().substring(0, 8);
        }
        String trimmed = rawTreeId.trim();
        if (trimmed.length() > MAX_TREE_ID_LENGTH || !TREE_ID_PATTERN.matcher(trimmed).matches()) {
            throw new InvalidRequestException(
                    "INVALID_TREE_ID",
                    "treeId must match [a-zA-Z0-9._-]+ and be at most " + MAX_TREE_ID_LENGTH + " characters."
            );
        }
        return trimmed;
    }

    private static String resolveOwnerId(String bodyOwnerId, String headerOwnerId) {
        String body = (bodyOwnerId == null || bodyOwnerId.isBlank()) ? null : bodyOwnerId.trim();
        String header = (headerOwnerId == null || headerOwnerId.isBlank()) ? null : headerOwnerId.trim();

        if (body != null && header != null && !body.equals(header)) {
            throw new InvalidRequestException(
                    "OWNER_ID_CONFLICT",
                    "Conflicting ownerId values supplied in request body ('" + body
                            + "') and X-Owner-Id header ('" + header + "')."
            );
        }
        String resolved = body != null ? body : header;
        if (resolved == null) {
            throw new InvalidRequestException(
                    "MISSING_OWNER_ID",
                    "An explicit non-blank ownerId is required in the request body or X-Owner-Id header."
            );
        }
        if (resolved.length() > MAX_OWNER_ID_LENGTH) {
            throw new InvalidRequestException(
                    "INVALID_OWNER_ID",
                    "ownerId exceeds maximum length of " + MAX_OWNER_ID_LENGTH + " characters."
            );
        }
        for (int i = 0; i < resolved.length(); i++) {
            char ch = resolved.charAt(i);
            if (ch < 0x20 || ch == 0x7F) {
                throw new InvalidRequestException(
                        "INVALID_OWNER_ID",
                        "ownerId must not contain control characters."
                );
            }
        }
        return resolved;
    }

    private static List<TreeNodeDefinition> extractDefinitions(CreateTreeRequest request, int maxNodes) {
        boolean hasNodesField = request.nodes() != null;
        boolean hasRootField = request.root() != null;

        if (hasNodesField && hasRootField) {
            throw new InvalidRequestException(
                    "AMBIGUOUS_TREE_DEFINITION",
                    "Provide either flat 'nodes' or nested 'root', not both."
            );
        }
        if (!hasNodesField && !hasRootField) {
            throw new InvalidRequestException(
                    "MISSING_TREE_DEFINITION",
                    "Provide either flat 'nodes' or nested 'root' to define the tree."
            );
        }

        if (hasNodesField) {
            List<NodeDefinitionDto> rawNodes = request.nodes();
            if (rawNodes.isEmpty()) {
                throw new InvalidTreeException("EMPTY_TREE", "Tree definition 'nodes' must not be empty.");
            }
            List<TreeNodeDefinition> defs = new ArrayList<>(rawNodes.size());
            for (NodeDefinitionDto dto : rawNodes) {
                if (dto == null) {
                    throw new InvalidTreeException("INVALID_NODE", "Node entry in 'nodes' must not be null.");
                }
                defs.add(new TreeNodeDefinition(dto.nodeId(), dto.parentId(), dto.label()));
            }
            return defs;
        }

        return flattenNestedIterative(request.root(), maxNodes);
    }

    private static List<TreeNodeDefinition> flattenNestedIterative(NestedNodeDto root, int maxNodes) {
        List<TreeNodeDefinition> defs = new ArrayList<>();
        Deque<NestedFrame> stack = new ArrayDeque<>();
        stack.push(new NestedFrame(root, null));

        while (!stack.isEmpty()) {
            NestedFrame frame = stack.pop();
            NestedNodeDto current = frame.node();
            if (current == null) {
                throw new InvalidTreeException("INVALID_NODE", "Nested child node cannot be null.");
            }
            if (maxNodes > 0 && defs.size() >= maxNodes) {
                throw new InvalidTreeException(
                        "TREE_TOO_LARGE",
                        "Nested tree definition exceeds maximum allowed node count of " + maxNodes + "."
                );
            }
            defs.add(new TreeNodeDefinition(current.nodeId(), frame.parentId(), current.label()));
            List<NestedNodeDto> children = current.children();
            if (children != null && !children.isEmpty()) {
                String parentId = current.nodeId() == null ? null : current.nodeId().trim();
                for (int i = children.size() - 1; i >= 0; i--) {
                    stack.push(new NestedFrame(children.get(i), parentId));
                }
            }
        }
        return defs;
    }

    private record NestedFrame(NestedNodeDto node, String parentId) {
    }
}
