package com.synctree.model;

/**
 * Summary returned after deleting a node and its unlocked subtree.
 */
public record NodeDeletionResult(
        String treeId,
        String deletedNodeId,
        int deletedCount,
        int remainingNodeCount
) {
}
