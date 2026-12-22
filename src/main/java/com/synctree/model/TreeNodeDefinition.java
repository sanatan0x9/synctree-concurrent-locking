package com.synctree.model;

/**
 * Pure Java definition of a node passed when constructing a tree.
 */
public record TreeNodeDefinition(String nodeId, String parentId, String label) {
    public TreeNodeDefinition(String nodeId, String parentId) {
        this(nodeId, parentId, null);
    }
}
