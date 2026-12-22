package com.synctree.model;

import java.time.Instant;

/**
 * Immutable read-only snapshot of an entire tree.
 */
public record TreeSnapshot(
        String treeId,
        String name,
        Instant createdAt,
        Instant capturedAt,
        int nodeCount,
        int activeLockCount,
        NodeSnapshot root
) {
}
