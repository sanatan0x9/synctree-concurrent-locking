package com.synctree.benchmark;

import com.synctree.core.TreeValidator;
import com.synctree.exception.NodeNotFoundException;
import com.synctree.model.LockResult;
import com.synctree.model.LockStatus;
import com.synctree.model.TreeNode;
import com.synctree.model.TreeNodeDefinition;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Coarse-grained global-lock baseline implementing the same hierarchical lock rules
 * under a single fair {@link ReentrantLock}, used strictly by {@link SyncTreeBenchmark}.
 */
public final class CoarseGrainedTreeLockBaseline {

    private final String treeId;
    private final ReentrantLock globalLock = new ReentrantLock(true);
    private final Map<String, TreeNode> nodesById;

    public CoarseGrainedTreeLockBaseline(String treeId, List<TreeNodeDefinition> definitions) {
        this.treeId = treeId;
        TreeValidator.ValidatedTree validated = TreeValidator.validateAndBuild(definitions, 100_000);
        this.nodesById = validated.nodesById();
    }

    public LockResult lock(String nodeId, String ownerId) {
        long start = System.nanoTime();
        globalLock.lock();
        try {
            TreeNode target = nodesById.get(nodeId);
            if (target == null) {
                throw new NodeNotFoundException(treeId, nodeId);
            }
            TreeNode ancestor = target.getParent();
            while (ancestor != null) {
                if (ancestor.isLocked()) {
                    return LockResult.failure(
                            LockStatus.ANCESTOR_LOCKED, treeId, nodeId, ownerId,
                            ancestor.getNodeId(), ancestor.getOwnerId(),
                            System.nanoTime() - start, "ancestor locked"
                    );
                }
                ancestor = ancestor.getParent();
            }
            if (target.isLocked()) {
                return LockResult.failure(
                        LockStatus.ALREADY_LOCKED, treeId, nodeId, ownerId,
                        nodeId, target.getOwnerId(),
                        System.nanoTime() - start, "already locked"
                );
            }
            if (!target.getLockedDescendants().isEmpty()) {
                return LockResult.failure(
                        LockStatus.DESCENDANT_LOCKED, treeId, nodeId, ownerId,
                        null, null, System.nanoTime() - start, "descendant locked"
                );
            }
            target.setLocked(ownerId, Instant.now());
            TreeNode cursor = target.getParent();
            while (cursor != null) {
                cursor.getLockedDescendants().add(target);
                cursor = cursor.getParent();
            }
            return LockResult.success(
                    LockStatus.LOCKED, treeId, nodeId, ownerId, 0,
                    System.nanoTime() - start, "locked"
            );
        } finally {
            globalLock.unlock();
        }
    }

    public LockResult unlock(String nodeId, String ownerId) {
        long start = System.nanoTime();
        globalLock.lock();
        try {
            TreeNode target = nodesById.get(nodeId);
            if (target == null) {
                throw new NodeNotFoundException(treeId, nodeId);
            }
            if (!target.isLocked()) {
                return LockResult.failure(
                        LockStatus.NOT_LOCKED, treeId, nodeId, ownerId,
                        null, null, System.nanoTime() - start, "not locked"
                );
            }
            if (!ownerId.equals(target.getOwnerId())) {
                return LockResult.failure(
                        LockStatus.OWNERSHIP_MISMATCH, treeId, nodeId, ownerId,
                        nodeId, target.getOwnerId(),
                        System.nanoTime() - start, "ownership mismatch"
                );
            }
            target.clearLock();
            TreeNode cursor = target.getParent();
            while (cursor != null) {
                cursor.getLockedDescendants().remove(target);
                cursor = cursor.getParent();
            }
            return LockResult.success(
                    LockStatus.UNLOCKED, treeId, nodeId, ownerId, 0,
                    System.nanoTime() - start, "unlocked"
            );
        } finally {
            globalLock.unlock();
        }
    }

    public LockResult upgrade(String nodeId, String ownerId) {
        long start = System.nanoTime();
        globalLock.lock();
        try {
            TreeNode target = nodesById.get(nodeId);
            if (target == null) {
                throw new NodeNotFoundException(treeId, nodeId);
            }
            TreeNode ancestor = target.getParent();
            while (ancestor != null) {
                if (ancestor.isLocked()) {
                    return LockResult.failure(
                            LockStatus.ANCESTOR_LOCKED, treeId, nodeId, ownerId,
                            ancestor.getNodeId(), ancestor.getOwnerId(),
                            System.nanoTime() - start, "ancestor locked"
                    );
                }
                ancestor = ancestor.getParent();
            }
            if (target.isLocked()) {
                return LockResult.failure(
                        LockStatus.ALREADY_LOCKED, treeId, nodeId, ownerId,
                        nodeId, target.getOwnerId(),
                        System.nanoTime() - start, "already locked"
                );
            }
            if (target.getLockedDescendants().isEmpty()) {
                return LockResult.failure(
                        LockStatus.NO_LOCKED_DESCENDANTS, treeId, nodeId, ownerId,
                        null, null, System.nanoTime() - start, "no locked descendants"
                );
            }
            List<TreeNode> toRelease = new ArrayList<>(target.getLockedDescendants());
            for (TreeNode d : toRelease) {
                if (!ownerId.equals(d.getOwnerId())) {
                    return LockResult.failure(
                            LockStatus.OWNERSHIP_MISMATCH, treeId, nodeId, ownerId,
                            d.getNodeId(), d.getOwnerId(),
                            System.nanoTime() - start, "ownership mismatch"
                    );
                }
            }
            Instant now = Instant.now();
            for (TreeNode d : toRelease) {
                d.clearLock();
                TreeNode cursor = d.getParent();
                while (cursor != null) {
                    cursor.getLockedDescendants().remove(d);
                    cursor = cursor.getParent();
                }
            }
            target.setLocked(ownerId, now);
            TreeNode cursor = target.getParent();
            while (cursor != null) {
                cursor.getLockedDescendants().add(target);
                cursor = cursor.getParent();
            }
            return LockResult.success(
                    LockStatus.UPGRADED, treeId, nodeId, ownerId, toRelease.size(),
                    System.nanoTime() - start, "upgraded"
            );
        } finally {
            globalLock.unlock();
        }
    }

    /**
     * Audits that no locked nodes or stale lockedDescendants entries remain in the baseline tree.
     */
    public boolean verifyCleanAndUnlocked() {
        globalLock.lock();
        try {
            for (TreeNode node : nodesById.values()) {
                if (node.isLocked() || !node.getLockedDescendants().isEmpty()) {
                    return false;
                }
            }
            return true;
        } finally {
            globalLock.unlock();
        }
    }
}
