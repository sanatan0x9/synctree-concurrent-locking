package com.synctree.exception;

/**
 * Thrown when a requested tree does not exist (or has already been deleted).
 */
public class TreeNotFoundException extends SyncTreeException {

    public TreeNotFoundException(String treeId) {
        super("TREE_NOT_FOUND", "Tree not found: " + treeId);
    }
}
