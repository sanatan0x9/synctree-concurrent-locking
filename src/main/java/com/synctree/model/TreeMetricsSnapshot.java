package com.synctree.model;

import java.util.Map;

/**
 * Point-in-time snapshot of concurrency and latency metrics for a single tree.
 */
public record TreeMetricsSnapshot(
        String treeId,
        int nodeCount,
        int activeLocks,
        long lockAttempts,
        long lockSuccesses,
        long lockConflicts,
        long lockTimeouts,
        long lockInterrupts,
        long unlockAttempts,
        long unlockSuccesses,
        long unlockConflicts,
        long unlockTimeouts,
        long unlockInterrupts,
        long upgradeAttempts,
        long upgradeSuccesses,
        long upgradeConflicts,
        long upgradeTimeouts,
        long upgradeInterrupts,
        long totalConflicts,
        long totalTimeouts,
        long totalInterrupts,
        double avgLockLatencyMicros,
        double maxLockLatencyMicros,
        double avgUnlockLatencyMicros,
        double maxUnlockLatencyMicros,
        double avgUpgradeLatencyMicros,
        double maxUpgradeLatencyMicros,
        Map<String, Long> conflictBreakdown
) {
}
