package com.synctree.core;

import com.synctree.exception.InvalidRequestException;
import com.synctree.exception.LockOperationException;
import com.synctree.exception.NodeNotFoundException;
import com.synctree.exception.StructuralConflictException;
import com.synctree.exception.TreeNotFoundException;
import com.synctree.model.ActiveLockEntry;
import com.synctree.model.InvariantReport;
import com.synctree.model.LockMetrics;
import com.synctree.model.LockResult;
import com.synctree.model.LockStatus;
import com.synctree.model.NodeDeletionResult;
import com.synctree.model.NodeSnapshot;
import com.synctree.model.NodeStatus;
import com.synctree.model.TreeMetricsSnapshot;
import com.synctree.model.TreeNode;
import com.synctree.model.TreeNodeDefinition;
import com.synctree.model.TreeSnapshot;
import com.synctree.model.TreeSummary;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Pure Java, framework-agnostic concurrent hierarchical locking engine.
 *
 * <h2>Deadlock-Free Top-Down Locking Protocol</h2>
 * <p>Every operation acquires locks strictly along a Directed Acyclic Graph (DAG) partial order:
 * <pre>
 *   structureLock -> root -> ... -> parent -> target -> lockedDescendants (sorted by canonical nodeId)
 * </pre>
 * <p>Because cycles cannot exist in the lock wait-for graph, deadlock is mathematically impossible.
 * Disjoint subtrees only share read locks on common ancestors, allowing full parallel lock/unlock/upgrade
 * throughput across independent branches.
 *
 * <p>All locks are fair {@link ReentrantReadWriteLock} instances ({@code fair = true}) and use bounded
 * {@code tryLock} deadlines so extreme contention returns {@link LockStatus#TIMEOUT} cleanly rather
 * than blocking indefinitely. Every acquired lock is released in LIFO order inside {@code finally}.
 */
public final class SyncTreeEngine {

    private static final long DEFAULT_TIMEOUT_MS = 2_000L;
    private static final int DEFAULT_MAX_NODES = 10_000;
    private static final Comparator<TreeNode> BY_NODE_ID = Comparator.comparing(TreeNode::getNodeId);

    private final String treeId;
    private final String name;
    private final Instant createdAt;
    private final long defaultTimeoutNanos;
    private final int maxNodes;

    private final ReentrantReadWriteLock structureLock = new ReentrantReadWriteLock(true);
    private final Map<String, TreeNode> nodesById = new ConcurrentHashMap<>();
    private final TreeNode root;
    private final AtomicInteger activeLockCount = new AtomicInteger(0);
    private final LockMetrics metrics = new LockMetrics();

    private volatile boolean deleted = false;

    public SyncTreeEngine(String treeId, String name, List<TreeNodeDefinition> definitions) {
        this(treeId, name, definitions, Duration.ofMillis(DEFAULT_TIMEOUT_MS), DEFAULT_MAX_NODES);
    }

    public SyncTreeEngine(
            String treeId,
            String name,
            List<TreeNodeDefinition> definitions,
            Duration defaultTimeout,
            int maxNodes
    ) {
        this.treeId = requireNonBlank(treeId, "treeId");
        this.name = (name == null || name.isBlank()) ? this.treeId : name.trim();
        this.createdAt = Instant.now();
        this.defaultTimeoutNanos = validateTimeout(defaultTimeout).toNanos();
        this.maxNodes = maxNodes > 0 ? maxNodes : DEFAULT_MAX_NODES;

        TreeValidator.ValidatedTree validated = TreeValidator.validateAndBuild(definitions, this.maxNodes);
        this.root = validated.root();
        this.nodesById.putAll(validated.nodesById());
    }

    public String getTreeId() {
        return treeId;
    }

    public String getName() {
        return name;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Duration getDefaultTimeout() {
        return Duration.ofNanos(defaultTimeoutNanos);
    }

    /**
     * Convenience in-process overload deriving ownerId from the current Java thread.
     *
     * <p><strong>WARNING:</strong> Do NOT call from HTTP controllers or worker-pool threads;
     * always pass an explicit logical {@code ownerId} for network/service requests.
     */
    public LockResult lock(String nodeId) {
        return lock(nodeId, currentThreadOwnerId());
    }

    /**
     * Convenience in-process overload deriving ownerId from the current Java thread.
     *
     * <p><strong>WARNING:</strong> Do NOT call from HTTP controllers or worker-pool threads.
     */
    public LockResult unlock(String nodeId) {
        return unlock(nodeId, currentThreadOwnerId());
    }

    /**
     * Convenience in-process overload deriving ownerId from the current Java thread.
     *
     * <p><strong>WARNING:</strong> Do NOT call from HTTP controllers or worker-pool threads.
     */
    public LockResult upgrade(String nodeId) {
        return upgrade(nodeId, currentThreadOwnerId());
    }

    public LockResult lock(String nodeId, String ownerId) {
        return lock(nodeId, ownerId, defaultTimeoutNanos);
    }

    public LockResult lock(String nodeId, String ownerId, Duration timeout) {
        return lock(nodeId, ownerId, validateTimeout(timeout).toNanos());
    }

    public LockResult unlock(String nodeId, String ownerId) {
        return unlock(nodeId, ownerId, defaultTimeoutNanos);
    }

    public LockResult unlock(String nodeId, String ownerId, Duration timeout) {
        return unlock(nodeId, ownerId, validateTimeout(timeout).toNanos());
    }

    public LockResult upgrade(String nodeId, String ownerId) {
        return upgrade(nodeId, ownerId, defaultTimeoutNanos);
    }

    public LockResult upgrade(String nodeId, String ownerId, Duration timeout) {
        return upgrade(nodeId, ownerId, validateTimeout(timeout).toNanos());
    }

    private LockResult lock(String rawNodeId, String rawOwnerId, long timeoutNanos) {
        String nodeId = requireNonBlank(rawNodeId, "nodeId");
        String ownerId = requireNonBlank(rawOwnerId, "ownerId");
        long startNanos = System.nanoTime();
        long deadlineNanos = startNanos + timeoutNanos;
        Deque<Lock> acquired = new ArrayDeque<>();

        try {
            acquireWithDeadline(structureLock.readLock(), deadlineNanos, acquired);
            ensureNotDeleted();

            TreeNode target = findNode(nodeId);
            List<TreeNode> ancestors = buildAncestorPath(target);

            for (TreeNode ancestor : ancestors) {
                acquireWithDeadline(ancestor.getRwLock().readLock(), deadlineNanos, acquired);
                if (ancestor.isLocked()) {
                    long elapsed = System.nanoTime() - startNanos;
                    metrics.recordLock(LockStatus.ANCESTOR_LOCKED, elapsed);
                    return LockResult.failure(
                            LockStatus.ANCESTOR_LOCKED,
                            treeId,
                            nodeId,
                            ownerId,
                            ancestor.getNodeId(),
                            ancestor.getOwnerId(),
                            elapsed,
                            "Cannot lock '" + nodeId + "': ancestor '" + ancestor.getNodeId() + "' is already locked."
                    );
                }
            }

            acquireWithDeadline(target.getRwLock().writeLock(), deadlineNanos, acquired);

            if (target.isLocked()) {
                long elapsed = System.nanoTime() - startNanos;
                metrics.recordLock(LockStatus.ALREADY_LOCKED, elapsed);
                return LockResult.failure(
                        LockStatus.ALREADY_LOCKED,
                        treeId,
                        nodeId,
                        ownerId,
                        target.getNodeId(),
                        target.getOwnerId(),
                        elapsed,
                        "Node '" + nodeId + "' is already locked."
                );
            }

            if (!target.getLockedDescendants().isEmpty()) {
                TreeNode conflict = firstSorted(target.getLockedDescendants());
                long elapsed = System.nanoTime() - startNanos;
                metrics.recordLock(LockStatus.DESCENDANT_LOCKED, elapsed);
                return LockResult.failure(
                        LockStatus.DESCENDANT_LOCKED,
                        treeId,
                        nodeId,
                        ownerId,
                        conflict.getNodeId(),
                        conflict.getOwnerId(),
                        elapsed,
                        "Cannot lock '" + nodeId + "': descendant '" + conflict.getNodeId() + "' is already locked."
                );
            }

            Instant now = Instant.now();
            target.setLocked(ownerId, now);
            for (int i = ancestors.size() - 1; i >= 0; i--) {
                ancestors.get(i).getLockedDescendants().add(target);
            }
            activeLockCount.incrementAndGet();

            long elapsed = System.nanoTime() - startNanos;
            metrics.recordLock(LockStatus.LOCKED, elapsed);
            return LockResult.success(
                    LockStatus.LOCKED,
                    treeId,
                    nodeId,
                    ownerId,
                    0,
                    elapsed,
                    "Locked node '" + nodeId + "' for owner '" + ownerId + "'."
            );
        } catch (LockTimeoutException e) {
            long elapsed = System.nanoTime() - startNanos;
            metrics.recordLock(LockStatus.TIMEOUT, elapsed);
            return LockResult.failure(
                    LockStatus.TIMEOUT,
                    treeId,
                    nodeId,
                    ownerId,
                    null,
                    null,
                    elapsed,
                    "Timed out acquiring lock on node '" + nodeId + "'."
            );
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            long elapsed = System.nanoTime() - startNanos;
            metrics.recordLock(LockStatus.INTERRUPTED, elapsed);
            return LockResult.failure(
                    LockStatus.INTERRUPTED,
                    treeId,
                    nodeId,
                    ownerId,
                    null,
                    null,
                    elapsed,
                    "Interrupted while acquiring lock on node '" + nodeId + "'."
            );
        } finally {
            releaseAll(acquired);
        }
    }

    private LockResult unlock(String rawNodeId, String rawOwnerId, long timeoutNanos) {
        String nodeId = requireNonBlank(rawNodeId, "nodeId");
        String ownerId = requireNonBlank(rawOwnerId, "ownerId");
        long startNanos = System.nanoTime();
        long deadlineNanos = startNanos + timeoutNanos;
        Deque<Lock> acquired = new ArrayDeque<>();

        try {
            acquireWithDeadline(structureLock.readLock(), deadlineNanos, acquired);
            ensureNotDeleted();

            TreeNode target = findNode(nodeId);
            List<TreeNode> ancestors = buildAncestorPath(target);

            for (TreeNode ancestor : ancestors) {
                acquireWithDeadline(ancestor.getRwLock().readLock(), deadlineNanos, acquired);
            }

            acquireWithDeadline(target.getRwLock().writeLock(), deadlineNanos, acquired);

            if (!target.isLocked()) {
                long elapsed = System.nanoTime() - startNanos;
                metrics.recordUnlock(LockStatus.NOT_LOCKED, elapsed);
                return LockResult.failure(
                        LockStatus.NOT_LOCKED,
                        treeId,
                        nodeId,
                        ownerId,
                        null,
                        null,
                        elapsed,
                        "Node '" + nodeId + "' is not currently locked."
                );
            }

            if (!ownerId.equals(target.getOwnerId())) {
                long elapsed = System.nanoTime() - startNanos;
                metrics.recordUnlock(LockStatus.OWNERSHIP_MISMATCH, elapsed);
                return LockResult.failure(
                        LockStatus.OWNERSHIP_MISMATCH,
                        treeId,
                        nodeId,
                        ownerId,
                        target.getNodeId(),
                        target.getOwnerId(),
                        elapsed,
                        "Owner '" + ownerId + "' cannot unlock node '" + nodeId + "' owned by '" + target.getOwnerId() + "'."
                );
            }

            target.clearLock();
            for (int i = ancestors.size() - 1; i >= 0; i--) {
                ancestors.get(i).getLockedDescendants().remove(target);
            }
            activeLockCount.decrementAndGet();

            long elapsed = System.nanoTime() - startNanos;
            metrics.recordUnlock(LockStatus.UNLOCKED, elapsed);
            return LockResult.success(
                    LockStatus.UNLOCKED,
                    treeId,
                    nodeId,
                    ownerId,
                    0,
                    elapsed,
                    "Unlocked node '" + nodeId + "'."
            );
        } catch (LockTimeoutException e) {
            long elapsed = System.nanoTime() - startNanos;
            metrics.recordUnlock(LockStatus.TIMEOUT, elapsed);
            return LockResult.failure(
                    LockStatus.TIMEOUT,
                    treeId,
                    nodeId,
                    ownerId,
                    null,
                    null,
                    elapsed,
                    "Timed out releasing lock on node '" + nodeId + "'."
            );
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            long elapsed = System.nanoTime() - startNanos;
            metrics.recordUnlock(LockStatus.INTERRUPTED, elapsed);
            return LockResult.failure(
                    LockStatus.INTERRUPTED,
                    treeId,
                    nodeId,
                    ownerId,
                    null,
                    null,
                    elapsed,
                    "Interrupted while releasing lock on node '" + nodeId + "'."
            );
        } finally {
            releaseAll(acquired);
        }
    }

    private LockResult upgrade(String rawNodeId, String rawOwnerId, long timeoutNanos) {
        String nodeId = requireNonBlank(rawNodeId, "nodeId");
        String ownerId = requireNonBlank(rawOwnerId, "ownerId");
        long startNanos = System.nanoTime();
        long deadlineNanos = startNanos + timeoutNanos;
        Deque<Lock> acquired = new ArrayDeque<>();

        try {
            acquireWithDeadline(structureLock.readLock(), deadlineNanos, acquired);
            ensureNotDeleted();

            TreeNode target = findNode(nodeId);
            List<TreeNode> ancestors = buildAncestorPath(target);

            for (TreeNode ancestor : ancestors) {
                acquireWithDeadline(ancestor.getRwLock().readLock(), deadlineNanos, acquired);
                if (ancestor.isLocked()) {
                    long elapsed = System.nanoTime() - startNanos;
                    metrics.recordUpgrade(LockStatus.ANCESTOR_LOCKED, elapsed);
                    return LockResult.failure(
                            LockStatus.ANCESTOR_LOCKED,
                            treeId,
                            nodeId,
                            ownerId,
                            ancestor.getNodeId(),
                            ancestor.getOwnerId(),
                            elapsed,
                            "Cannot upgrade '" + nodeId + "': ancestor '" + ancestor.getNodeId() + "' is already locked."
                    );
                }
            }

            // Holding target.writeLock() blocks all lock/unlock/upgrade calls on any descendant of target.
            acquireWithDeadline(target.getRwLock().writeLock(), deadlineNanos, acquired);

            if (target.isLocked()) {
                long elapsed = System.nanoTime() - startNanos;
                metrics.recordUpgrade(LockStatus.ALREADY_LOCKED, elapsed);
                return LockResult.failure(
                        LockStatus.ALREADY_LOCKED,
                        treeId,
                        nodeId,
                        ownerId,
                        target.getNodeId(),
                        target.getOwnerId(),
                        elapsed,
                        "Cannot upgrade '" + nodeId + "': node is already locked."
                );
            }

            if (target.getLockedDescendants().isEmpty()) {
                long elapsed = System.nanoTime() - startNanos;
                metrics.recordUpgrade(LockStatus.NO_LOCKED_DESCENDANTS, elapsed);
                return LockResult.failure(
                        LockStatus.NO_LOCKED_DESCENDANTS,
                        treeId,
                        nodeId,
                        ownerId,
                        null,
                        null,
                        elapsed,
                        "Cannot upgrade '" + nodeId + "': no locked descendants exist beneath it."
                );
            }

            // Snapshot and sort canonically by nodeId to preserve strict lock order and avoid CME.
            List<TreeNode> toRelease = new ArrayList<>(target.getLockedDescendants());
            toRelease.sort(BY_NODE_ID);

            // Validate ownership BEFORE acquiring descendant write locks or mutating any state.
            for (TreeNode descendant : toRelease) {
                if (!ownerId.equals(descendant.getOwnerId())) {
                    long elapsed = System.nanoTime() - startNanos;
                    metrics.recordUpgrade(LockStatus.OWNERSHIP_MISMATCH, elapsed);
                    return LockResult.failure(
                            LockStatus.OWNERSHIP_MISMATCH,
                            treeId,
                            nodeId,
                            ownerId,
                            descendant.getNodeId(),
                            descendant.getOwnerId(),
                            elapsed,
                            "Cannot upgrade '" + nodeId + "': descendant '" + descendant.getNodeId()
                                    + "' is owned by '" + descendant.getOwnerId() + "'."
                    );
                }
            }

            // Acquire write locks on every descendant being released, in canonical nodeId order.
            for (TreeNode descendant : toRelease) {
                acquireWithDeadline(descendant.getRwLock().writeLock(), deadlineNanos, acquired);
            }

            // Atomic state transition: clear all descendants and remove from EVERY ancestor up to root
            // (including intermediate nodes strictly between target and descendant, target, and above).
            Instant now = Instant.now();
            for (TreeNode descendant : toRelease) {
                descendant.clearLock();
                TreeNode cursor = descendant.getParent();
                while (cursor != null) {
                    cursor.getLockedDescendants().remove(descendant);
                    cursor = cursor.getParent();
                }
            }

            target.setLocked(ownerId, now);
            for (int i = ancestors.size() - 1; i >= 0; i--) {
                ancestors.get(i).getLockedDescendants().add(target);
            }

            activeLockCount.addAndGet(1 - toRelease.size());

            long elapsed = System.nanoTime() - startNanos;
            metrics.recordUpgrade(LockStatus.UPGRADED, elapsed);
            return LockResult.success(
                    LockStatus.UPGRADED,
                    treeId,
                    nodeId,
                    ownerId,
                    toRelease.size(),
                    elapsed,
                    "Upgraded lock to '" + nodeId + "', atomically releasing " + toRelease.size() + " descendant lock(s)."
            );
        } catch (LockTimeoutException e) {
            long elapsed = System.nanoTime() - startNanos;
            metrics.recordUpgrade(LockStatus.TIMEOUT, elapsed);
            return LockResult.failure(
                    LockStatus.TIMEOUT,
                    treeId,
                    nodeId,
                    ownerId,
                    null,
                    null,
                    elapsed,
                    "Timed out upgrading lock on node '" + nodeId + "'."
            );
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            long elapsed = System.nanoTime() - startNanos;
            metrics.recordUpgrade(LockStatus.INTERRUPTED, elapsed);
            return LockResult.failure(
                    LockStatus.INTERRUPTED,
                    treeId,
                    nodeId,
                    ownerId,
                    null,
                    null,
                    elapsed,
                    "Interrupted while upgrading lock on node '" + nodeId + "'."
            );
        } finally {
            releaseAll(acquired);
        }
    }

    /**
     * Adds a new leaf child under an existing parent.
     *
     * <p>Strict structural-lock semantics: rejected under {@code structureLock.writeLock()} if
     * the parent or any ancestor of the parent is currently locked, preventing mutation of an
     * exclusively locked subtree.
     */
    public NodeStatus addNode(String rawParentId, String rawNodeId, String label) {
        String parentId = requireNonBlank(rawParentId, "parentId");
        String nodeId = TreeValidator.normalizeNodeId(rawNodeId);
        long deadlineNanos = System.nanoTime() + defaultTimeoutNanos;
        Deque<Lock> acquired = new ArrayDeque<>();

        try {
            acquireWithDeadline(structureLock.writeLock(), deadlineNanos, acquired);
            ensureNotDeleted();

            TreeNode parent = findNode(parentId);
            if (nodesById.containsKey(nodeId)) {
                throw new StructuralConflictException(
                        "NODE_ALREADY_EXISTS",
                        "Node '" + nodeId + "' already exists in tree '" + treeId + "'."
                );
            }
            if (nodesById.size() >= maxNodes) {
                throw new InvalidRequestException(
                        "TREE_TOO_LARGE",
                        "Tree '" + treeId + "' has reached the maximum node count of " + maxNodes + "."
                );
            }

            TreeNode lockedAncestor = findLockedSelfOrAncestor(parent);
            if (lockedAncestor != null) {
                throw new StructuralConflictException(
                        "ANCESTOR_LOCKED",
                        "Cannot add child under '" + parentId + "': node '" + lockedAncestor.getNodeId() + "' is locked."
                );
            }

            TreeNode child = new TreeNode(nodeId, label, parent);
            parent.getChildren().put(nodeId, child);
            nodesById.put(nodeId, child);

            return new NodeStatus(
                    child.getNodeId(),
                    child.getLabel(),
                    parent.getNodeId(),
                    false,
                    null,
                    null,
                    0,
                    List.of(),
                    0,
                    false,
                    null,
                    null
            );
        } catch (LockTimeoutException e) {
            throw structuralTimeout("addNode", nodeId);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw structuralInterrupted("addNode", nodeId);
        } finally {
            releaseAll(acquired);
        }
    }

    /**
     * Atomically deletes a non-root node and its entire subtree if and only if no node in the
     * target subtree and no ancestor of the target is currently locked.
     */
    public NodeDeletionResult deleteNode(String rawNodeId) {
        String nodeId = requireNonBlank(rawNodeId, "nodeId");
        long deadlineNanos = System.nanoTime() + defaultTimeoutNanos;
        Deque<Lock> acquired = new ArrayDeque<>();

        try {
            acquireWithDeadline(structureLock.writeLock(), deadlineNanos, acquired);
            ensureNotDeleted();

            TreeNode target = findNode(nodeId);
            if (target == root) {
                throw new StructuralConflictException(
                        "CANNOT_DELETE_ROOT",
                        "Cannot delete root node '" + nodeId + "'. Delete the tree instead."
                );
            }
            if (target.isLocked()) {
                throw new StructuralConflictException(
                        "NODE_LOCKED",
                        "Cannot delete node '" + nodeId + "': it is currently locked by '" + target.getOwnerId() + "'."
                );
            }
            if (!target.getLockedDescendants().isEmpty()) {
                TreeNode conflict = firstSorted(target.getLockedDescendants());
                throw new StructuralConflictException(
                        "DESCENDANT_LOCKED",
                        "Cannot delete node '" + nodeId + "': descendant '" + conflict.getNodeId() + "' is currently locked."
                );
            }
            TreeNode lockedAncestor = findLockedSelfOrAncestor(target.getParent());
            if (lockedAncestor != null) {
                throw new StructuralConflictException(
                        "ANCESTOR_LOCKED",
                        "Cannot delete node '" + nodeId + "': ancestor '" + lockedAncestor.getNodeId() + "' is locked."
                );
            }

            List<TreeNode> toRemove = collectSubtreeIterative(target);
            for (TreeNode node : toRemove) {
                nodesById.remove(node.getNodeId());
            }
            target.getParent().getChildren().remove(target.getNodeId());
            target.setParent(null);

            return new NodeDeletionResult(treeId, nodeId, toRemove.size(), nodesById.size());
        } catch (LockTimeoutException e) {
            throw structuralTimeout("deleteNode", nodeId);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw structuralInterrupted("deleteNode", nodeId);
        } finally {
            releaseAll(acquired);
        }
    }

    /**
     * Marks this tree deleted atomically under {@code structureLock.writeLock()}.
     *
     * @return the number of active locks that existed when deletion occurred.
     */
    public int markDeletedIfAllowed(boolean force) {
        long deadlineNanos = System.nanoTime() + defaultTimeoutNanos;
        Deque<Lock> acquired = new ArrayDeque<>();

        try {
            acquireWithDeadline(structureLock.writeLock(), deadlineNanos, acquired);
            ensureNotDeleted();

            int locks = activeLockCount.get();
            if (!force && locks > 0) {
                throw new StructuralConflictException(
                        "TREE_HAS_ACTIVE_LOCKS",
                        "Cannot delete tree '" + treeId + "': " + locks + " active lock(s) exist. Pass force=true to override."
                );
            }
            this.deleted = true;
            return locks;
        } catch (LockTimeoutException e) {
            throw structuralTimeout("deleteTree", treeId);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw structuralInterrupted("deleteTree", treeId);
        } finally {
            releaseAll(acquired);
        }
    }

    public NodeStatus getNodeStatus(String rawNodeId) {
        String nodeId = requireNonBlank(rawNodeId, "nodeId");
        long deadlineNanos = System.nanoTime() + defaultTimeoutNanos;
        Deque<Lock> acquired = new ArrayDeque<>();

        try {
            acquireWithDeadline(structureLock.readLock(), deadlineNanos, acquired);
            ensureNotDeleted();

            TreeNode target = findNode(nodeId);
            List<TreeNode> ancestors = buildAncestorPath(target);
            TreeNode lockingAncestor = null;

            for (TreeNode ancestor : ancestors) {
                acquireWithDeadline(ancestor.getRwLock().readLock(), deadlineNanos, acquired);
                if (lockingAncestor == null && ancestor.isLocked()) {
                    lockingAncestor = ancestor;
                }
            }

            acquireWithDeadline(target.getRwLock().readLock(), deadlineNanos, acquired);

            // Capture consistent descendant lock info strictly under top-down read locks.
            List<String> lockedDescIds = collectLockedDescendantIdsUnderReadLocks(target, deadlineNanos, acquired);

            return new NodeStatus(
                    target.getNodeId(),
                    target.getLabel(),
                    target.getParent() == null ? null : target.getParent().getNodeId(),
                    target.isLocked(),
                    target.getOwnerId(),
                    target.getLockedAt(),
                    lockedDescIds.size(),
                    lockedDescIds,
                    target.getChildren().size(),
                    lockingAncestor != null,
                    lockingAncestor == null ? null : lockingAncestor.getNodeId(),
                    lockingAncestor == null ? null : lockingAncestor.getOwnerId()
            );
        } catch (LockTimeoutException e) {
            throw structuralTimeout("getNodeStatus", nodeId);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw structuralInterrupted("getNodeStatus", nodeId);
        } finally {
            releaseAll(acquired);
        }
    }

    public List<ActiveLockEntry> getActiveLocks() {
        long deadlineNanos = System.nanoTime() + defaultTimeoutNanos;
        Deque<Lock> acquired = new ArrayDeque<>();

        try {
            acquireWithDeadline(structureLock.readLock(), deadlineNanos, acquired);
            ensureNotDeleted();

            acquireSubtreeReadLocksIterative(root, deadlineNanos, acquired);

            List<ActiveLockEntry> locks = new ArrayList<>();
            Deque<DepthFrame> stack = new ArrayDeque<>();
            stack.push(new DepthFrame(root, 0));

            while (!stack.isEmpty()) {
                DepthFrame frame = stack.pop();
                TreeNode node = frame.node();
                if (node.isLocked()) {
                    locks.add(new ActiveLockEntry(
                            node.getNodeId(),
                            node.getOwnerId(),
                            node.getLockedAt(),
                            node.getParent() == null ? null : node.getParent().getNodeId(),
                            frame.depth()
                    ));
                }
                List<TreeNode> sortedChildren = sortedChildren(node);
                for (int i = sortedChildren.size() - 1; i >= 0; i--) {
                    stack.push(new DepthFrame(sortedChildren.get(i), frame.depth() + 1));
                }
            }

            locks.sort(Comparator.comparing(ActiveLockEntry::nodeId));
            return List.copyOf(locks);
        } catch (LockTimeoutException e) {
            throw structuralTimeout("getActiveLocks", treeId);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw structuralInterrupted("getActiveLocks", treeId);
        } finally {
            releaseAll(acquired);
        }
    }

    public TreeSnapshot getSnapshot() {
        long deadlineNanos = System.nanoTime() + defaultTimeoutNanos;
        Deque<Lock> acquired = new ArrayDeque<>();

        try {
            acquireWithDeadline(structureLock.readLock(), deadlineNanos, acquired);
            ensureNotDeleted();

            // Acquire read locks across the entire tree top-down in canonical nodeId order so the
            // resulting DTO snapshot is strictly serializable and free of torn lock states.
            List<TreeNode> preOrder = acquireSubtreeReadLocksIterative(root, deadlineNanos, acquired);

            Map<TreeNode, List<String>> descendantLockedIds = new IdentityHashMap<>(preOrder.size() * 2);
            Map<TreeNode, NodeSnapshot> snapshots = new IdentityHashMap<>(preOrder.size() * 2);
            int lockedCount = 0;

            // Process in reverse pre-order (strict post-order) so children complete before parents.
            for (int i = preOrder.size() - 1; i >= 0; i--) {
                TreeNode node = preOrder.get(i);
                List<TreeNode> children = sortedChildren(node);
                List<NodeSnapshot> childSnapshots = new ArrayList<>(children.size());
                List<String> lockedDesc = new ArrayList<>();

                for (TreeNode child : children) {
                    childSnapshots.add(snapshots.get(child));
                    if (child.isLocked()) {
                        lockedDesc.add(child.getNodeId());
                    } else {
                        lockedDesc.addAll(descendantLockedIds.get(child));
                    }
                }
                lockedDesc.sort(String::compareTo);
                descendantLockedIds.put(node, lockedDesc);

                if (node.isLocked()) {
                    lockedCount++;
                }

                snapshots.put(node, new NodeSnapshot(
                        node.getNodeId(),
                        node.getLabel(),
                        node.getParent() == null ? null : node.getParent().getNodeId(),
                        node.isLocked(),
                        node.getOwnerId(),
                        node.getLockedAt(),
                        lockedDesc.size(),
                        List.copyOf(lockedDesc),
                        List.copyOf(childSnapshots)
                ));
            }

            return new TreeSnapshot(
                    treeId,
                    name,
                    createdAt,
                    Instant.now(),
                    preOrder.size(),
                    lockedCount,
                    snapshots.get(root)
            );
        } catch (LockTimeoutException e) {
            throw structuralTimeout("getSnapshot", treeId);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw structuralInterrupted("getSnapshot", treeId);
        } finally {
            releaseAll(acquired);
        }
    }

    public TreeSummary getSummary() {
        long deadlineNanos = System.nanoTime() + defaultTimeoutNanos;
        Deque<Lock> acquired = new ArrayDeque<>();

        try {
            acquireWithDeadline(structureLock.readLock(), deadlineNanos, acquired);
            ensureNotDeleted();
            return new TreeSummary(treeId, name, nodesById.size(), activeLockCount.get(), createdAt);
        } catch (LockTimeoutException e) {
            throw structuralTimeout("getSummary", treeId);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw structuralInterrupted("getSummary", treeId);
        } finally {
            releaseAll(acquired);
        }
    }

    public TreeMetricsSnapshot getMetrics() {
        long deadlineNanos = System.nanoTime() + defaultTimeoutNanos;
        Deque<Lock> acquired = new ArrayDeque<>();

        try {
            acquireWithDeadline(structureLock.readLock(), deadlineNanos, acquired);
            ensureNotDeleted();
            return metrics.snapshot(treeId, nodesById.size(), activeLockCount.get());
        } catch (LockTimeoutException e) {
            throw structuralTimeout("getMetrics", treeId);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw structuralInterrupted("getMetrics", treeId);
        } finally {
            releaseAll(acquired);
        }
    }

    /**
     * Built-in invariant auditor executed under {@code structureLock.writeLock()}.
     *
     * <p>Verifies:
     * <ol>
     *   <li>Structure is a single connected acyclic tree matching {@code nodesById} with valid parent links.</li>
     *   <li>No node and any of its ancestors are simultaneously locked.</li>
     *   <li>Every node's {@code lockedDescendants} set EXACTLY equals the set of locked strict descendants.</li>
     *   <li>Lock metadata ({@code ownerId}, {@code lockedAt}) matches locked state on every node.</li>
     *   <li>Tracked {@code activeLockCount} equals the exact number of locked nodes.</li>
     * </ol>
     */
    public InvariantReport verifyInvariants() {
        long deadlineNanos = System.nanoTime() + Math.max(defaultTimeoutNanos, TimeUnit.SECONDS.toNanos(5));
        Deque<Lock> acquired = new ArrayDeque<>();

        try {
            acquireWithDeadline(structureLock.writeLock(), deadlineNanos, acquired);
            ensureNotDeleted();

            List<String> violations = new ArrayList<>();
            if (root == null) {
                violations.add("Root node is null.");
                return new InvariantReport(false, 0, 0, activeLockCount.get(), List.copyOf(violations));
            }
            if (root.getParent() != null) {
                violations.add("Root node '" + root.getNodeId() + "' has non-null parent '" + root.getParent().getNodeId() + "'.");
            }

            Set<TreeNode> visited = java.util.Collections.newSetFromMap(new IdentityHashMap<>());
            List<TreeNode> allNodes = new ArrayList<>(nodesById.size());
            Deque<TreeNode> stack = new ArrayDeque<>();
            stack.push(root);

            while (!stack.isEmpty()) {
                TreeNode node = stack.pop();
                if (!visited.add(node)) {
                    violations.add("Cycle or duplicate node reference detected at '" + node.getNodeId() + "'.");
                    continue;
                }
                allNodes.add(node);

                TreeNode mapped = nodesById.get(node.getNodeId());
                if (mapped != node) {
                    violations.add("nodesById mismatch for node '" + node.getNodeId() + "'.");
                }
                for (Map.Entry<String, TreeNode> entry : node.getChildren().entrySet()) {
                    TreeNode child = entry.getValue();
                    if (!entry.getKey().equals(child.getNodeId())) {
                        violations.add("Child key '" + entry.getKey() + "' does not match child nodeId '" + child.getNodeId() + "'.");
                    }
                    if (child.getParent() != node) {
                        violations.add("Child '" + child.getNodeId() + "' parent pointer does not point back to '" + node.getNodeId() + "'.");
                    }
                    stack.push(child);
                }
            }

            if (visited.size() != nodesById.size()) {
                violations.add("Reachable node count (" + visited.size() + ") != nodesById size (" + nodesById.size() + ").");
            }

            Map<TreeNode, Set<TreeNode>> expectedLockedDesc = new IdentityHashMap<>(allNodes.size() * 2);
            for (TreeNode node : allNodes) {
                expectedLockedDesc.put(node, java.util.Collections.newSetFromMap(new IdentityHashMap<>()));
            }

            int actualLockedCount = 0;
            for (TreeNode node : allNodes) {
                if (node.isLocked()) {
                    actualLockedCount++;
                    if (node.getOwnerId().isBlank()) {
                        violations.add("Node '" + node.getNodeId() + "' is locked with blank ownerId.");
                    }
                    if (node.getLockedAt() == null) {
                        violations.add("Node '" + node.getNodeId() + "' is locked with null lockedAt.");
                    }
                    TreeNode cursor = node.getParent();
                    while (cursor != null) {
                        if (cursor.isLocked()) {
                            violations.add("Mutual exclusion violated: both ancestor '" + cursor.getNodeId()
                                    + "' and descendant '" + node.getNodeId() + "' are locked.");
                        }
                        expectedLockedDesc.get(cursor).add(node);
                        cursor = cursor.getParent();
                    }
                } else {
                    if (node.getOwnerId() != null || node.getLockedAt() != null) {
                        violations.add("Unlocked node '" + node.getNodeId() + "' has leftover lock metadata.");
                    }
                }
            }

            for (TreeNode node : allNodes) {
                Set<TreeNode> expected = expectedLockedDesc.get(node);
                Set<TreeNode> actual = node.getLockedDescendants();

                for (TreeNode extra : actual) {
                    if (!expected.contains(extra)) {
                        violations.add("Stale lockedDescendants entry '" + extra.getNodeId()
                                + "' on node '" + node.getNodeId() + "'.");
                    }
                }
                for (TreeNode missing : expected) {
                    if (!actual.contains(missing)) {
                        violations.add("Missing lockedDescendants entry '" + missing.getNodeId()
                                + "' on node '" + node.getNodeId() + "'.");
                    }
                }
            }

            int tracked = activeLockCount.get();
            if (tracked != actualLockedCount) {
                violations.add("activeLockCount mismatch: tracked=" + tracked + ", actual=" + actualLockedCount + ".");
            }

            return new InvariantReport(
                    violations.isEmpty(),
                    allNodes.size(),
                    actualLockedCount,
                    tracked,
                    List.copyOf(violations)
            );
        } catch (LockTimeoutException e) {
            throw structuralTimeout("verifyInvariants", treeId);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw structuralInterrupted("verifyInvariants", treeId);
        } finally {
            releaseAll(acquired);
        }
    }

    /**
     * Package-private hook for deterministic unit tests validating timeout and interrupt handling.
     */
    TreeNode getInternalNode(String nodeId) {
        structureLock.readLock().lock();
        try {
            return findNode(nodeId);
        } finally {
            structureLock.readLock().unlock();
        }
    }

    private void ensureNotDeleted() {
        if (deleted) {
            throw new TreeNotFoundException(treeId);
        }
    }

    private TreeNode findNode(String nodeId) {
        TreeNode node = nodesById.get(nodeId);
        if (node == null) {
            throw new NodeNotFoundException(treeId, nodeId);
        }
        return node;
    }

    /**
     * Returns strict ancestors ordered top-down: {@code [root, ..., parent]}.
     * Caller must hold {@code structureLock.readLock()}.
     */
    private static List<TreeNode> buildAncestorPath(TreeNode target) {
        List<TreeNode> reversed = new ArrayList<>();
        TreeNode cursor = target.getParent();
        while (cursor != null) {
            reversed.add(cursor);
            cursor = cursor.getParent();
        }
        List<TreeNode> topDown = new ArrayList<>(reversed.size());
        for (int i = reversed.size() - 1; i >= 0; i--) {
            topDown.add(reversed.get(i));
        }
        return topDown;
    }

    private static TreeNode findLockedSelfOrAncestor(TreeNode start) {
        TreeNode cursor = start;
        while (cursor != null) {
            if (cursor.isLocked()) {
                return cursor;
            }
            cursor = cursor.getParent();
        }
        return null;
    }

    private static List<TreeNode> sortedChildren(TreeNode node) {
        List<TreeNode> children = new ArrayList<>(node.getChildren().values());
        children.sort(BY_NODE_ID);
        return children;
    }

    private static TreeNode firstSorted(Set<TreeNode> nodes) {
        TreeNode min = null;
        for (TreeNode node : nodes) {
            if (min == null || node.getNodeId().compareTo(min.getNodeId()) < 0) {
                min = node;
            }
        }
        return min;
    }

    private static List<TreeNode> collectSubtreeIterative(TreeNode subtreeRoot) {
        List<TreeNode> result = new ArrayList<>();
        Deque<TreeNode> stack = new ArrayDeque<>();
        stack.push(subtreeRoot);
        while (!stack.isEmpty()) {
            TreeNode current = stack.pop();
            result.add(current);
            for (TreeNode child : current.getChildren().values()) {
                stack.push(child);
            }
        }
        return result;
    }

    /**
     * Acquires read locks on {@code start} and all of its descendants iteratively in canonical
     * pre-order (children sorted by {@code nodeId}), returning the visited nodes in pre-order.
     */
    private static List<TreeNode> acquireSubtreeReadLocksIterative(
            TreeNode start,
            long deadlineNanos,
            Deque<Lock> acquired
    ) throws InterruptedException, LockTimeoutException {
        List<TreeNode> preOrder = new ArrayList<>();
        Deque<TreeNode> stack = new ArrayDeque<>();
        stack.push(start);

        while (!stack.isEmpty()) {
            TreeNode node = stack.pop();
            acquireWithDeadline(node.getRwLock().readLock(), deadlineNanos, acquired);
            preOrder.add(node);

            List<TreeNode> children = sortedChildren(node);
            for (int i = children.size() - 1; i >= 0; i--) {
                stack.push(children.get(i));
            }
        }
        return preOrder;
    }

    /**
     * Collects IDs of locked strict descendants beneath {@code target} while acquiring read locks
     * top-down on children (target's readLock must already be held). Prunes subtrees that are
     * unlocked and have no locked descendants.
     */
    private static List<String> collectLockedDescendantIdsUnderReadLocks(
            TreeNode target,
            long deadlineNanos,
            Deque<Lock> acquired
    ) throws InterruptedException, LockTimeoutException {
        if (target.isLocked() || target.getLockedDescendants().isEmpty()) {
            return List.of();
        }
        List<String> lockedIds = new ArrayList<>();
        Deque<TreeNode> stack = new ArrayDeque<>();
        List<TreeNode> rootChildren = sortedChildren(target);
        for (int i = rootChildren.size() - 1; i >= 0; i--) {
            stack.push(rootChildren.get(i));
        }

        while (!stack.isEmpty()) {
            TreeNode node = stack.pop();
            acquireWithDeadline(node.getRwLock().readLock(), deadlineNanos, acquired);
            if (node.isLocked()) {
                lockedIds.add(node.getNodeId());
            } else if (!node.getLockedDescendants().isEmpty()) {
                List<TreeNode> children = sortedChildren(node);
                for (int i = children.size() - 1; i >= 0; i--) {
                    stack.push(children.get(i));
                }
            }
        }
        lockedIds.sort(String::compareTo);
        return List.copyOf(lockedIds);
    }

    private static void acquireWithDeadline(Lock lock, long deadlineNanos, Deque<Lock> acquired)
            throws InterruptedException, LockTimeoutException {
        long remaining = deadlineNanos - System.nanoTime();
        if (remaining <= 0L) {
            if (Thread.interrupted()) {
                throw new InterruptedException("Interrupted before acquiring lock.");
            }
            throw new LockTimeoutException();
        }
        if (!lock.tryLock(remaining, TimeUnit.NANOSECONDS)) {
            throw new LockTimeoutException();
        }
        acquired.push(lock);
    }

    private static void releaseAll(Deque<Lock> acquired) {
        while (!acquired.isEmpty()) {
            acquired.pop().unlock();
        }
    }

    private LockOperationException structuralTimeout(String op, String targetId) {
        LockResult result = LockResult.failure(
                LockStatus.TIMEOUT,
                treeId,
                targetId,
                null,
                null,
                null,
                defaultTimeoutNanos,
                "Timed out waiting for lock during " + op + " on '" + targetId + "'."
        );
        return new LockOperationException(result);
    }

    private LockOperationException structuralInterrupted(String op, String targetId) {
        LockResult result = LockResult.failure(
                LockStatus.INTERRUPTED,
                treeId,
                targetId,
                null,
                null,
                null,
                0L,
                "Interrupted waiting for lock during " + op + " on '" + targetId + "'."
        );
        return new LockOperationException(result);
    }

    private static String currentThreadOwnerId() {
        return "thread-" + Thread.currentThread().getId();
    }

    private static String requireNonBlank(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new InvalidRequestException("INVALID_" + fieldName.toUpperCase(), fieldName + " must not be null or blank.");
        }
        return value.trim();
    }

    private static Duration validateTimeout(Duration timeout) {
        if (timeout == null || timeout.isZero() || timeout.isNegative()) {
            throw new InvalidRequestException("INVALID_TIMEOUT", "Lock timeout must be a positive duration.");
        }
        return timeout;
    }

    private static final class LockTimeoutException extends Exception {
        private static final long serialVersionUID = 1L;
    }

    private record DepthFrame(TreeNode node, int depth) {
    }
}
