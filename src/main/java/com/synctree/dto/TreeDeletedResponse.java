package com.synctree.dto;

/**
 * Response returned after deleting a tree.
 */
public record TreeDeletedResponse(
        String treeId,
        boolean deleted,
        int droppedActiveLocks
) {
}
