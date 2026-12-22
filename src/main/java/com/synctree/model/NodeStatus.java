package com.synctree.model;

import java.time.Instant;
import java.util.List;

/**
 * Immutable lock status view for a single node.
 */
public record NodeStatus(
        String nodeId,
        String label,
        String parentId,
        boolean locked,
        String ownerId,
        Instant lockedAt,
        int lockedDescendantCount,
        List<String> lockedDescendantIds,
        int childCount,
        boolean ancestorLocked,
        String lockingAncestorId,
        String lockingAncestorOwnerId
) {
}
