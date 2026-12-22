package com.synctree.model;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Internal mutable tree node used exclusively by {@code SyncTreeEngine}.
 *
 * <p>Concurrency rules:
 * <ul>
 *   <li>{@code parent} and {@code children} are mutated ONLY under tree-level {@code structureLock.writeLock()}
 *       and read under {@code structureLock.readLock()} (or {@code writeLock()}).</li>
 *   <li>{@code ownerId} and {@code lockedAt} are mutated ONLY while holding {@code this.rwLock.writeLock()}.</li>
 *   <li>{@code lockedDescendants} is backed by {@link ConcurrentHashMap#newKeySet()} and holds the exact
 *       set of strict descendants that are currently exclusively locked.</li>
 *   <li>Each node's {@link ReentrantReadWriteLock} uses fair ordering ({@code true}) to prevent writer
 *       starvation under sustained child contention.</li>
 * </ul>
 *
 * <p>Uses default object identity for {@code equals}/{@code hashCode} and never traverses pointers
 * in {@link #toString()}.
 */
public final class TreeNode {

    private final String nodeId;
    private final String label;
    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock(true);
    private final Map<String, TreeNode> children = new LinkedHashMap<>();
    private final Set<TreeNode> lockedDescendants = ConcurrentHashMap.newKeySet();

    private volatile TreeNode parent;
    private volatile String ownerId;
    private volatile Instant lockedAt;

    public TreeNode(String nodeId, String label, TreeNode parent) {
        this.nodeId = nodeId;
        this.label = (label == null || label.isBlank()) ? nodeId : label.trim();
        this.parent = parent;
    }

    public String getNodeId() {
        return nodeId;
    }

    public String getLabel() {
        return label;
    }

    public ReentrantReadWriteLock getRwLock() {
        return rwLock;
    }

    public Map<String, TreeNode> getChildren() {
        return children;
    }

    public Set<TreeNode> getLockedDescendants() {
        return lockedDescendants;
    }

    public TreeNode getParent() {
        return parent;
    }

    public void setParent(TreeNode parent) {
        this.parent = parent;
    }

    public String getOwnerId() {
        return ownerId;
    }

    public Instant getLockedAt() {
        return lockedAt;
    }

    public boolean isLocked() {
        return ownerId != null;
    }

    public void setLocked(String ownerId, Instant lockedAt) {
        this.ownerId = ownerId;
        this.lockedAt = lockedAt;
    }

    public void clearLock() {
        this.ownerId = null;
        this.lockedAt = null;
    }

    @Override
    public String toString() {
        return "TreeNode{id='" + nodeId + "'}";
    }
}
