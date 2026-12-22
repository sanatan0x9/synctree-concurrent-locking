package com.synctree.model;

import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Lock-free thread-safe metrics tracker using {@link LongAdder} and atomic CAS max tracking.
 */
public final class LockMetrics {

    private final LongAdder lockAttempts = new LongAdder();
    private final LongAdder lockSuccesses = new LongAdder();
    private final LongAdder lockConflicts = new LongAdder();
    private final LongAdder lockTimeouts = new LongAdder();
    private final LongAdder lockInterrupts = new LongAdder();
    private final LongAdder lockLatencyNanosTotal = new LongAdder();
    private final AtomicLong lockLatencyNanosMax = new AtomicLong();

    private final LongAdder unlockAttempts = new LongAdder();
    private final LongAdder unlockSuccesses = new LongAdder();
    private final LongAdder unlockConflicts = new LongAdder();
    private final LongAdder unlockTimeouts = new LongAdder();
    private final LongAdder unlockInterrupts = new LongAdder();
    private final LongAdder unlockLatencyNanosTotal = new LongAdder();
    private final AtomicLong unlockLatencyNanosMax = new AtomicLong();

    private final LongAdder upgradeAttempts = new LongAdder();
    private final LongAdder upgradeSuccesses = new LongAdder();
    private final LongAdder upgradeConflicts = new LongAdder();
    private final LongAdder upgradeTimeouts = new LongAdder();
    private final LongAdder upgradeInterrupts = new LongAdder();
    private final LongAdder upgradeLatencyNanosTotal = new LongAdder();
    private final AtomicLong upgradeLatencyNanosMax = new AtomicLong();

    private final EnumMap<LockStatus, LongAdder> conflictCounts = new EnumMap<>(LockStatus.class);

    public LockMetrics() {
        for (LockStatus status : LockStatus.values()) {
            if (!status.isSuccess()) {
                conflictCounts.put(status, new LongAdder());
            }
        }
    }

    public void recordLock(LockStatus status, long durationNanos) {
        lockAttempts.increment();
        recordLatency(lockLatencyNanosTotal, lockLatencyNanosMax, durationNanos);
        if (status == LockStatus.LOCKED) {
            lockSuccesses.increment();
        } else if (status == LockStatus.TIMEOUT) {
            lockTimeouts.increment();
            conflictCounts.get(status).increment();
        } else if (status == LockStatus.INTERRUPTED) {
            lockInterrupts.increment();
            conflictCounts.get(status).increment();
        } else {
            lockConflicts.increment();
            conflictCounts.get(status).increment();
        }
    }

    public void recordUnlock(LockStatus status, long durationNanos) {
        unlockAttempts.increment();
        recordLatency(unlockLatencyNanosTotal, unlockLatencyNanosMax, durationNanos);
        if (status == LockStatus.UNLOCKED) {
            unlockSuccesses.increment();
        } else if (status == LockStatus.TIMEOUT) {
            unlockTimeouts.increment();
            conflictCounts.get(status).increment();
        } else if (status == LockStatus.INTERRUPTED) {
            unlockInterrupts.increment();
            conflictCounts.get(status).increment();
        } else {
            unlockConflicts.increment();
            conflictCounts.get(status).increment();
        }
    }

    public void recordUpgrade(LockStatus status, long durationNanos) {
        upgradeAttempts.increment();
        recordLatency(upgradeLatencyNanosTotal, upgradeLatencyNanosMax, durationNanos);
        if (status == LockStatus.UPGRADED) {
            upgradeSuccesses.increment();
        } else if (status == LockStatus.TIMEOUT) {
            upgradeTimeouts.increment();
            conflictCounts.get(status).increment();
        } else if (status == LockStatus.INTERRUPTED) {
            upgradeInterrupts.increment();
            conflictCounts.get(status).increment();
        } else {
            upgradeConflicts.increment();
            conflictCounts.get(status).increment();
        }
    }

    private static void recordLatency(LongAdder total, AtomicLong max, long durationNanos) {
        long clamped = Math.max(0L, durationNanos);
        total.add(clamped);
        max.accumulateAndGet(clamped, Math::max);
    }

    private static double avgMicros(LongAdder totalNanos, long attempts) {
        if (attempts <= 0L) {
            return 0.0;
        }
        return round2((totalNanos.sum() / (double) attempts) / 1_000.0);
    }

    private static double nanosToMicros(long nanos) {
        return round2(nanos / 1_000.0);
    }

    private static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    public TreeMetricsSnapshot snapshot(String treeId, int nodeCount, int activeLocks) {
        long la = lockAttempts.sum();
        long ls = lockSuccesses.sum();
        long lc = lockConflicts.sum();
        long lt = lockTimeouts.sum();
        long li = lockInterrupts.sum();

        long ua = unlockAttempts.sum();
        long us = unlockSuccesses.sum();
        long uc = unlockConflicts.sum();
        long ut = unlockTimeouts.sum();
        long ui = unlockInterrupts.sum();

        long ga = upgradeAttempts.sum();
        long gs = upgradeSuccesses.sum();
        long gc = upgradeConflicts.sum();
        long gt = upgradeTimeouts.sum();
        long gi = upgradeInterrupts.sum();

        Map<String, Long> breakdown = new LinkedHashMap<>();
        for (Map.Entry<LockStatus, LongAdder> entry : conflictCounts.entrySet()) {
            long count = entry.getValue().sum();
            if (count > 0L) {
                breakdown.put(entry.getKey().name(), count);
            }
        }

        return new TreeMetricsSnapshot(
                treeId,
                nodeCount,
                activeLocks,
                la, ls, lc, lt, li,
                ua, us, uc, ut, ui,
                ga, gs, gc, gt, gi,
                lc + uc + gc,
                lt + ut + gt,
                li + ui + gi,
                avgMicros(lockLatencyNanosTotal, la),
                nanosToMicros(lockLatencyNanosMax.get()),
                avgMicros(unlockLatencyNanosTotal, ua),
                nanosToMicros(unlockLatencyNanosMax.get()),
                avgMicros(upgradeLatencyNanosTotal, ga),
                nanosToMicros(upgradeLatencyNanosMax.get()),
                Map.copyOf(breakdown)
        );
    }
}
