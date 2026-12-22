package com.synctree.core;

import com.synctree.exception.InvalidTreeException;
import com.synctree.model.TreeNode;
import com.synctree.model.TreeNodeDefinition;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Pure Java validator and builder for hierarchical tree definitions.
 * Uses iterative traversal so deep chain trees cannot cause stack overflows.
 */
public final class TreeValidator {

    private static final int MAX_ID_LENGTH = 128;

    private TreeValidator() {
    }

    public record ValidatedTree(TreeNode root, Map<String, TreeNode> nodesById) {
    }

    public static ValidatedTree validateAndBuild(List<TreeNodeDefinition> definitions, int maxNodes) {
        if (definitions == null || definitions.isEmpty()) {
            throw new InvalidTreeException("EMPTY_TREE", "Tree definition must contain at least one node.");
        }
        if (maxNodes > 0 && definitions.size() > maxNodes) {
            throw new InvalidTreeException(
                    "TREE_TOO_LARGE",
                    "Tree exceeds maximum allowed node count of " + maxNodes + " (got " + definitions.size() + ")."
            );
        }

        Map<String, TreeNodeDefinition> normalizedDefs = new LinkedHashMap<>();
        String rootId = null;

        for (TreeNodeDefinition raw : definitions) {
            if (raw == null) {
                throw new InvalidTreeException("INVALID_NODE", "Node definition cannot be null.");
            }
            String nodeId = normalizeNodeId(raw.nodeId());
            String parentId = normalizeOptionalParentId(raw.parentId());
            String label = (raw.label() == null || raw.label().isBlank()) ? nodeId : raw.label().trim();

            if (parentId != null && parentId.equals(nodeId)) {
                throw new InvalidTreeException(
                        "SELF_PARENT_CYCLE",
                        "Node '" + nodeId + "' cannot be its own parent."
                );
            }
            if (normalizedDefs.containsKey(nodeId)) {
                throw new InvalidTreeException(
                        "DUPLICATE_NODE_ID",
                        "Duplicate nodeId found in tree definition: '" + nodeId + "'."
                );
            }
            if (parentId == null) {
                if (rootId != null) {
                    throw new InvalidTreeException(
                            "MULTIPLE_ROOTS",
                            "Tree definition must have exactly one root node; found both '" + rootId + "' and '" + nodeId + "'."
                    );
                }
                rootId = nodeId;
            }
            normalizedDefs.put(nodeId, new TreeNodeDefinition(nodeId, parentId, label));
        }

        if (rootId == null) {
            throw new InvalidTreeException(
                    "MISSING_ROOT",
                    "Tree definition must contain exactly one root node (parentId == null)."
            );
        }

        Map<String, TreeNode> nodesById = new HashMap<>(normalizedDefs.size() * 2);
        for (TreeNodeDefinition def : normalizedDefs.values()) {
            nodesById.put(def.nodeId(), new TreeNode(def.nodeId(), def.label(), null));
        }

        for (TreeNodeDefinition def : normalizedDefs.values()) {
            if (def.parentId() != null) {
                TreeNode parent = nodesById.get(def.parentId());
                if (parent == null) {
                    throw new InvalidTreeException(
                            "UNKNOWN_PARENT",
                            "Node '" + def.nodeId() + "' references unknown parentId '" + def.parentId() + "'."
                    );
                }
                TreeNode child = nodesById.get(def.nodeId());
                child.setParent(parent);
                parent.getChildren().put(child.getNodeId(), child);
            }
        }

        TreeNode root = nodesById.get(rootId);
        verifyAcyclicAndConnected(root, nodesById.size(), normalizedDefs);

        return new ValidatedTree(root, nodesById);
    }

    private static void verifyAcyclicAndConnected(
            TreeNode root,
            int totalNodes,
            Map<String, TreeNodeDefinition> defs
    ) {
        Set<String> visited = new HashSet<>(totalNodes * 2);
        Deque<TreeNode> stack = new ArrayDeque<>();
        stack.push(root);

        while (!stack.isEmpty()) {
            TreeNode current = stack.pop();
            if (!visited.add(current.getNodeId())) {
                throw new InvalidTreeException(
                        "CYCLE_DETECTED",
                        "Cycle detected involving node '" + current.getNodeId() + "'."
                );
            }
            for (TreeNode child : current.getChildren().values()) {
                stack.push(child);
            }
        }

        if (visited.size() != totalNodes) {
            List<String> unreachable = new ArrayList<>();
            for (String nodeId : defs.keySet()) {
                if (!visited.contains(nodeId)) {
                    unreachable.add(nodeId);
                }
            }
            throw new InvalidTreeException(
                    "DISCONNECTED_OR_CYCLIC_TREE",
                    "Tree contains unreachable nodes (cycles or orphan subtrees): " + unreachable
            );
        }
    }

    public static String normalizeNodeId(String nodeId) {
        if (nodeId == null || nodeId.isBlank()) {
            throw new InvalidTreeException("INVALID_NODE_ID", "nodeId must not be null or blank.");
        }
        String trimmed = nodeId.trim();
        if (trimmed.length() > MAX_ID_LENGTH) {
            throw new InvalidTreeException(
                    "INVALID_NODE_ID",
                    "nodeId exceeds maximum length of " + MAX_ID_LENGTH + " characters."
            );
        }
        if (trimmed.indexOf('/') >= 0 || trimmed.indexOf('\\') >= 0) {
            throw new InvalidTreeException(
                    "INVALID_NODE_ID",
                    "nodeId must not contain path separators ('/' or '\\'): '" + trimmed + "'."
            );
        }
        if (containsControlChar(trimmed)) {
            throw new InvalidTreeException(
                    "INVALID_NODE_ID",
                    "nodeId must not contain control characters."
            );
        }
        return trimmed;
    }

    private static boolean containsControlChar(String value) {
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (ch < 0x20 || ch == 0x7F) {
                return true;
            }
        }
        return false;
    }

    private static String normalizeOptionalParentId(String parentId) {
        if (parentId == null || parentId.isBlank()) {
            return null;
        }
        return normalizeNodeId(parentId);
    }
}
