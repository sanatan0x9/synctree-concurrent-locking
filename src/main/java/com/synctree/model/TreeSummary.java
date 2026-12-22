package com.synctree.model;

import java.time.Instant;

/**
 * Summary metadata for a managed tree.
 */
public record TreeSummary(
        String treeId,
        String name,
        int nodeCount,
        int activeLockCount,
        Instant createdAt
) {
}
