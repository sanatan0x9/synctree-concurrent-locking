package com.synctree.benchmark;

import com.synctree.core.SyncTreeEngine;
import com.synctree.model.InvariantReport;
import com.synctree.model.LockResult;
import com.synctree.model.TreeNodeDefinition;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Repeatable concurrency benchmark comparing SYNCTREE's fine-grained top-down locking protocol
 * against a single global-lock baseline across disjoint subtrees and thread counts.
 *
 * <p>Both engines use fair locks ({@code fair = true}) on the identical 289-node tree, execute
 * identical workloads after multi-round JIT warmup, and verify zero residual locks and intact
 * invariants after every thread-count measurement.
 *
 * <p>Run via:
 * <pre>
 *   java -cp target/classes com.synctree.benchmark.SyncTreeBenchmark
 * </pre>
 */
public final class SyncTreeBenchmark {

    private static final int BRANCH_COUNT = 32;
    private static final int LEAVES_PER_BRANCH = 8;
    private static final int GLOBAL_WARMUP_ROUNDS = 3;
    private static final int PER_CONFIG_WARMUP_ROUNDS = 2;
    private static final int WARMUP_ITERS_PER_THREAD = 3_000;
    private static final int MEASURED_ITERS_PER_THREAD = 10_000;
    private static final int MEASURED_REPEATS = 3;
    private static final int[] THREAD_COUNTS = {1, 4, 8, 16, 32};

    private SyncTreeBenchmark() {
    }

    public static void main(String[] args) throws Exception {
        List<TreeNodeDefinition> definitions = buildBenchmarkTree(BRANCH_COUNT, LEAVES_PER_BRANCH);
        System.out.println("=== SYNCTREE Concurrency Benchmark ===");
        System.out.printf("Java: %s (%s) | CPUs: %d | OS: %s%n",
                System.getProperty("java.version"),
                System.getProperty("java.vendor"),
                Runtime.getRuntime().availableProcessors(),
                System.getProperty("os.name"));
        System.out.printf("Tree: 1 root -> %d branches -> %d leaves/branch (%d nodes total)%n",
                BRANCH_COUNT, LEAVES_PER_BRANCH, definitions.size());
        System.out.println("Fairness mode: fair = true on BOTH SYNCTREE (structureLock + node rwLocks) and Global ReentrantLock baseline");
        System.out.printf("Warmup: %d global rounds (4 threads x %d iters) + %d rounds/config/engine (%d iters/thread)%n",
                GLOBAL_WARMUP_ROUNDS, WARMUP_ITERS_PER_THREAD, PER_CONFIG_WARMUP_ROUNDS, WARMUP_ITERS_PER_THREAD);
        System.out.printf("Measured: median of %d runs x %d iterations/thread (lock+unlock = 2 ops; every 20th = lock+lock+upgrade+unlock = 4 ops)%n%n",
                MEASURED_REPEATS, MEASURED_ITERS_PER_THREAD);

        // Global JIT warmup across both engines (including multi-thread contended AQS paths) before any timing.
        for (int r = 0; r < GLOBAL_WARMUP_ROUNDS; r++) {
            runFineOnce(definitions, 4, WARMUP_ITERS_PER_THREAD, false);
            runCoarseOnce(definitions, 4, WARMUP_ITERS_PER_THREAD, false);
        }

        double fineOneThreadOpsPerSec = 0.0;

        System.out.println("| Threads | Engine               | Engine Ops | Time (ms) |   Ops/sec | vs Baseline | Self-Scale | Avg/iter (us) | P95/iter (us) | P99/iter (us) | Invariants |");
        System.out.println("|--------:|----------------------|-----------:|----------:|----------:|------------:|-----------:|--------------:|--------------:|--------------:|------------|");

        for (int threads : THREAD_COUNTS) {
            BenchmarkResult fine = measureMedianFine(definitions, threads);
            BenchmarkResult coarse = measureMedianCoarse(definitions, threads);

            if (threads == 1) {
                fineOneThreadOpsPerSec = fine.opsPerSec();
            }
            double vsBaseline = fine.opsPerSec() / Math.max(1.0, coarse.opsPerSec());
            double selfScale = fine.opsPerSec() / Math.max(1.0, fineOneThreadOpsPerSec);

            printRow(threads, "SYNCTREE (fine)", fine, formatFactor(vsBaseline), formatFactor(selfScale));
            printRow(threads, "Global ReentrantLock", coarse, "-", "-");
        }
    }

    private static BenchmarkResult measureMedianFine(List<TreeNodeDefinition> defs, int threads) throws Exception {
        for (int w = 0; w < PER_CONFIG_WARMUP_ROUNDS; w++) {
            runFineOnce(defs, threads, WARMUP_ITERS_PER_THREAD, false);
        }
        List<BenchmarkResult> samples = new ArrayList<>(MEASURED_REPEATS);
        for (int r = 0; r < MEASURED_REPEATS; r++) {
            samples.add(runFineOnce(defs, threads, MEASURED_ITERS_PER_THREAD, true));
        }
        samples.sort((a, b) -> Double.compare(a.opsPerSec(), b.opsPerSec()));
        return samples.get(samples.size() / 2);
    }

    private static BenchmarkResult measureMedianCoarse(List<TreeNodeDefinition> defs, int threads) throws Exception {
        for (int w = 0; w < PER_CONFIG_WARMUP_ROUNDS; w++) {
            runCoarseOnce(defs, threads, WARMUP_ITERS_PER_THREAD, false);
        }
        List<BenchmarkResult> samples = new ArrayList<>(MEASURED_REPEATS);
        for (int r = 0; r < MEASURED_REPEATS; r++) {
            samples.add(runCoarseOnce(defs, threads, MEASURED_ITERS_PER_THREAD, true));
        }
        samples.sort((a, b) -> Double.compare(a.opsPerSec(), b.opsPerSec()));
        return samples.get(samples.size() / 2);
    }

    private static List<TreeNodeDefinition> buildBenchmarkTree(int branches, int leavesPerBranch) {
        List<TreeNodeDefinition> defs = new ArrayList<>(1 + branches + branches * leavesPerBranch);
        defs.add(new TreeNodeDefinition("root", null, "Root"));
        for (int b = 0; b < branches; b++) {
            String branchId = "branch-" + b;
            defs.add(new TreeNodeDefinition(branchId, "root", branchId));
            for (int l = 0; l < leavesPerBranch; l++) {
                String leafId = branchId + "-leaf-" + l;
                defs.add(new TreeNodeDefinition(leafId, branchId, leafId));
            }
        }
        return defs;
    }

    private static BenchmarkResult runFineOnce(
            List<TreeNodeDefinition> defs,
            int threads,
            int itersPerThread,
            boolean recordLatencies
    ) throws Exception {
        SyncTreeEngine engine = new SyncTreeEngine("bench-fine", "Fine", defs, Duration.ofSeconds(10), 100_000);
        RunStats stats = executeWork(threads, itersPerThread, (t, op, owner) -> {
            long s = recordLatencies ? System.nanoTime() : 0L;
            runDisjointSequence(engine, t, op, owner);
            return recordLatencies ? (System.nanoTime() - s) : 0L;
        }, recordLatencies);

        InvariantReport report = engine.verifyInvariants();
        if (!report.valid() || report.actualLockedCount() != 0) {
            throw new IllegalStateException("Invariant violation after fine benchmark: " + report);
        }
        return stats.toResult(true);
    }

    private static BenchmarkResult runCoarseOnce(
            List<TreeNodeDefinition> defs,
            int threads,
            int itersPerThread,
            boolean recordLatencies
    ) throws Exception {
        CoarseGrainedTreeLockBaseline engine = new CoarseGrainedTreeLockBaseline("bench-coarse", defs);
        RunStats stats = executeWork(threads, itersPerThread, (t, op, owner) -> {
            long s = recordLatencies ? System.nanoTime() : 0L;
            runCoarseSequence(engine, t, op, owner);
            return recordLatencies ? (System.nanoTime() - s) : 0L;
        }, recordLatencies);

        boolean clean = engine.verifyCleanAndUnlocked();
        if (!clean) {
            throw new IllegalStateException("Residual lock or stale metadata after coarse benchmark.");
        }
        return stats.toResult(true);
    }

    private static void runDisjointSequence(SyncTreeEngine engine, int branchIdx, int iter, String owner) {
        String branchId = "branch-" + (branchIdx % BRANCH_COUNT);
        String leafA = branchId + "-leaf-" + (iter % LEAVES_PER_BRANCH);
        if (iter % 20 == 0) {
            String leafB = branchId + "-leaf-" + ((iter + 1) % LEAVES_PER_BRANCH);
            requireOk(engine.lock(leafA, owner));
            requireOk(engine.lock(leafB, owner));
            requireOk(engine.upgrade(branchId, owner));
            requireOk(engine.unlock(branchId, owner));
        } else {
            requireOk(engine.lock(leafA, owner));
            requireOk(engine.unlock(leafA, owner));
        }
    }

    private static void runCoarseSequence(CoarseGrainedTreeLockBaseline engine, int branchIdx, int iter, String owner) {
        String branchId = "branch-" + (branchIdx % BRANCH_COUNT);
        String leafA = branchId + "-leaf-" + (iter % LEAVES_PER_BRANCH);
        if (iter % 20 == 0) {
            String leafB = branchId + "-leaf-" + ((iter + 1) % LEAVES_PER_BRANCH);
            requireOk(engine.lock(leafA, owner));
            requireOk(engine.lock(leafB, owner));
            requireOk(engine.upgrade(branchId, owner));
            requireOk(engine.unlock(branchId, owner));
        } else {
            requireOk(engine.lock(leafA, owner));
            requireOk(engine.unlock(leafA, owner));
        }
    }

    private static void requireOk(LockResult result) {
        if (!result.success()) {
            throw new IllegalStateException("Unexpected failure during disjoint benchmark: " + result);
        }
    }

    private static RunStats executeWork(
            int threads,
            int opsPerThread,
            IterationTask task,
            boolean recordLatencies
    ) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger idGen = new AtomicInteger();

        long[][] perThreadLatencies = recordLatencies ? new long[threads][opsPerThread] : null;
        List<Future<?>> futures = new ArrayList<>(threads);

        try {
            for (int i = 0; i < threads; i++) {
                final int threadIdx = idGen.getAndIncrement();
                final String owner = "worker-" + threadIdx;
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    try {
                        start.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    for (int op = 0; op < opsPerThread; op++) {
                        long elapsed = task.run(threadIdx, op, owner);
                        if (recordLatencies) {
                            perThreadLatencies[threadIdx][op] = elapsed;
                        }
                    }
                }));
            }

            if (!ready.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Workers failed to reach start barrier.");
            }
            long wallStart = System.nanoTime();
            start.countDown();
            for (Future<?> f : futures) {
                f.get(60, TimeUnit.SECONDS);
            }
            long wallNanos = System.nanoTime() - wallStart;

            long totalIterations = (long) threads * opsPerThread;
            long totalEngineOps = countEngineOps(threads, opsPerThread);
            if (!recordLatencies) {
                return new RunStats(totalEngineOps, wallNanos, new long[0]);
            }

            long[] all = new long[(int) totalIterations];
            int offset = 0;
            for (long[] arr : perThreadLatencies) {
                System.arraycopy(arr, 0, all, offset, arr.length);
                offset += arr.length;
            }
            Arrays.sort(all);
            return new RunStats(totalEngineOps, wallNanos, all);
        } finally {
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private static long countEngineOps(int threads, int opsPerThread) {
        long perThread = 0L;
        for (int op = 0; op < opsPerThread; op++) {
            perThread += (op % 20 == 0) ? 4L : 2L;
        }
        return perThread * threads;
    }

    private static String formatFactor(double value) {
        return String.format("%.2fx", value);
    }

    private static void printRow(
            int threads,
            String engine,
            BenchmarkResult r,
            String vsBaseline,
            String selfScale
    ) {
        System.out.printf("| %7d | %-20s | %10d | %9.1f | %9.0f | %11s | %10s | %13.2f | %13.2f | %13.2f | %-10s |%n",
                threads,
                engine,
                r.totalOps(),
                r.wallMs(),
                r.opsPerSec(),
                vsBaseline,
                selfScale,
                r.avgMicros(),
                r.p95Micros(),
                r.p99Micros(),
                r.invariantsValid() ? "PASS" : "FAIL");
    }

    @FunctionalInterface
    private interface IterationTask {
        long run(int threadIdx, int iter, String owner);
    }

    private record RunStats(long totalOps, long wallNanos, long[] sortedLatenciesNanos) {
        BenchmarkResult toResult(boolean invariantsValid) {
            double wallMs = wallNanos / 1_000_000.0;
            double opsPerSec = totalOps / Math.max(1e-9, wallNanos / 1_000_000_000.0);
            double sum = 0.0;
            for (long n : sortedLatenciesNanos) {
                sum += n;
            }
            double avgMicros = sortedLatenciesNanos.length == 0 ? 0.0 : (sum / sortedLatenciesNanos.length) / 1_000.0;
            double p95Micros = percentileMicros(sortedLatenciesNanos, 0.95);
            double p99Micros = percentileMicros(sortedLatenciesNanos, 0.99);
            return new BenchmarkResult(totalOps, wallMs, opsPerSec, avgMicros, p95Micros, p99Micros, invariantsValid);
        }

        private static double percentileMicros(long[] sorted, double p) {
            if (sorted.length == 0) {
                return 0.0;
            }
            int idx = Math.min(sorted.length - 1, (int) Math.ceil(p * sorted.length) - 1);
            return sorted[Math.max(0, idx)] / 1_000.0;
        }
    }

    private record BenchmarkResult(
            long totalOps,
            double wallMs,
            double opsPerSec,
            double avgMicros,
            double p95Micros,
            double p99Micros,
            boolean invariantsValid
    ) {
    }
}
