package com.synctree.model;

import java.time.Instant;

/**
 * Immutable result of a lock, unlock, or upgrade operation.
 */
public record LockResult(
        boolean success,
        LockStatus status,
        String treeId,
        String nodeId,
        String ownerId,
        String conflictNodeId,
        String conflictOwnerId,
        int affectedDescendants,
        long durationNanos,
        Instant timestamp,
        String message
) {
    public static LockResult success(
            LockStatus status,
            String treeId,
            String nodeId,
            String ownerId,
            int affectedDescendants,
            long durationNanos,
            String message
    ) {
        return new LockResult(
                true,
                status,
                treeId,
                nodeId,
                ownerId,
                null,
                null,
                affectedDescendants,
                durationNanos,
                Instant.now(),
                message
        );
    }

    public static LockResult failure(
            LockStatus status,
            String treeId,
            String nodeId,
            String ownerId,
            String conflictNodeId,
            String conflictOwnerId,
            long durationNanos,
            String message
    ) {
        return new LockResult(
                false,
                status,
                treeId,
                nodeId,
                ownerId,
                conflictNodeId,
                conflictOwnerId,
                0,
                durationNanos,
                Instant.now(),
                message
        );
    }
}
