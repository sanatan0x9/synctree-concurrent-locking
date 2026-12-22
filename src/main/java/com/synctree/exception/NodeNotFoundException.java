package com.synctree.exception;

/**
 * Thrown when a requested node does not exist within the target tree.
 */
public class NodeNotFoundException extends SyncTreeException {

    public NodeNotFoundException(String treeId, String nodeId) {
        super("NODE_NOT_FOUND", "Node '" + nodeId + "' not found in tree '" + treeId + "'");
    }
}
