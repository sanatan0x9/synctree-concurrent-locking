package com.synctree.model;

import java.time.Instant;

/**
 * Immutable entry describing an actively locked node.
 */
public record ActiveLockEntry(
        String nodeId,
        String ownerId,
        Instant lockedAt,
        String parentId,
        int depth
) {
}
