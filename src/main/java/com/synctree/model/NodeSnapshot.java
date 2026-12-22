package com.synctree.model;

import java.time.Instant;
import java.util.List;

/**
 * Immutable read-only snapshot of a node within a tree snapshot.
 */
public record NodeSnapshot(
        String nodeId,
        String label,
        String parentId,
        boolean locked,
        String ownerId,
        Instant lockedAt,
        int lockedDescendantCount,
        List<String> lockedDescendantIds,
        List<NodeSnapshot> children
) {
}
