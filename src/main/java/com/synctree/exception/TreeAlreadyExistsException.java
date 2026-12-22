package com.synctree.exception;

/**
 * Thrown when attempting to create a tree with an ID that already exists.
 */
public class TreeAlreadyExistsException extends SyncTreeException {

    public TreeAlreadyExistsException(String treeId) {
        super("TREE_ALREADY_EXISTS", "Tree already exists: " + treeId);
    }
}
