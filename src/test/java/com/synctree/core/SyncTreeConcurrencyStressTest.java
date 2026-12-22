package com.synctree.core;

import com.synctree.model.InvariantReport;
import com.synctree.model.LockResult;
import com.synctree.model.LockStatus;
import com.synctree.model.TreeNodeDefinition;
import com.synctree.model.TreeSnapshot;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

class SyncTreeConcurrencyStressTest {

    private static List<TreeNodeDefinition> buildWideTree(int branches, int subBranches, int leavesPerSub) {
        List<TreeNodeDefinition> defs = new ArrayList<>();
        defs.add(new TreeNodeDefinition("root", null, "Root"));
        for (int b = 0; b < branches; b++) {
            String bId = "b" + b;
            defs.add(new TreeNodeDefinition(bId, "root", bId));
            for (int s = 0; s < subBranches; s++) {
                String sId = bId + "_s" + s;
                defs.add(new TreeNodeDefinition(sId, bId, sId));
                for (int l = 0; l < leavesPerSub; l++) {
                    String lId = sId + "_l" + l;
                    defs.add(new TreeNodeDefinition(lId, sId, lId));
                }
            }
        }
        return defs;
    }

    @Test
    void parentVsChildRaceAllowsAtMostOneWinnerEveryRound() {
        assertTimeoutPreemptively(Duration.ofSeconds(20), () -> {
            List<TreeNodeDefinition> defs = List.of(
                    new TreeNodeDefinition("root", null),
                    new TreeNodeDefinition("mid", "root"),
                    new TreeNodeDefinition("leaf", "mid")
            );
            ExecutorService pool = Executors.newFixedThreadPool(2);
            try {
                for (int round = 0; round < 200; round++) {
                    SyncTreeEngine engine = new SyncTreeEngine("race-" + round, "Race", defs);
                    CyclicBarrier barrier = new CyclicBarrier(2);

                    Future<LockResult> fParent = pool.submit(() -> {
                        barrier.await(5, TimeUnit.SECONDS);
                        return engine.lock("root", "owner-parent");
                    });
                    Future<LockResult> fChild = pool.submit(() -> {
                        barrier.await(5, TimeUnit.SECONDS);
                        return engine.lock("leaf", "owner-child");
                    });

                    LockResult rParent = fParent.get(5, TimeUnit.SECONDS);
                    LockResult rChild = fChild.get(5, TimeUnit.SECONDS);

                    int winners = (rParent.success() ? 1 : 0) + (rChild.success() ? 1 : 0);
                    assertThat(winners).isEqualTo(1);

                    InvariantReport report = engine.verifyInvariants();
                    assertThat(report.valid()).isTrue();
                    assertThat(report.actualLockedCount()).isEqualTo(1);
                }
            } finally {
                pool.shutdownNow();
                pool.awaitTermination(5, TimeUnit.SECONDS);
            }
        });
    }

    @Test
    void disjointSubtreesLockInParallelWithoutConflicts() {
        assertTimeoutPreemptively(Duration.ofSeconds(15), () -> {
            int branches = 16;
            List<TreeNodeDefinition> defs = buildWideTree(branches, 1, 1);
            SyncTreeEngine engine = new SyncTreeEngine("disjoint", "Disjoint", defs);

            ExecutorService pool = Executors.newFixedThreadPool(branches);
            CountDownLatch ready = new CountDownLatch(branches);
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch allLocked = new CountDownLatch(branches);
            AtomicInteger successes = new AtomicInteger();

            try {
                List<Future<?>> futures = new ArrayList<>();
                for (int i = 0; i < branches; i++) {
                    final String leaf = "b" + i + "_s0_l0";
                    final String owner = "owner-" + i;
                    futures.add(pool.submit(() -> {
                        ready.countDown();
                        try {
                            start.await(5, TimeUnit.SECONDS);
                            LockResult res = engine.lock(leaf, owner);
                            if (res.success()) {
                                successes.incrementAndGet();
                            }
                            allLocked.countDown();
                            allLocked.await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }));
                }

                assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
                start.countDown();
                for (Future<?> f : futures) {
                    f.get(5, TimeUnit.SECONDS);
                }

                assertThat(successes.get()).isEqualTo(branches);
                assertThat(engine.getActiveLocks()).hasSize(branches);
                InvariantReport report = engine.verifyInvariants();
                assertThat(report.valid()).isTrue();
                assertThat(report.actualLockedCount()).isEqualTo(branches);
            } finally {
                pool.shutdownNow();
                pool.awaitTermination(5, TimeUnit.SECONDS);
            }
        });
    }

    @Test
    void concurrentUpgradeVsChildLockNeverViolatesExclusivity() {
        assertTimeoutPreemptively(Duration.ofSeconds(20), () -> {
            List<TreeNodeDefinition> defs = List.of(
                    new TreeNodeDefinition("root", null),
                    new TreeNodeDefinition("A", "root"),
                    new TreeNodeDefinition("B", "A"),
                    new TreeNodeDefinition("C1", "B"),
                    new TreeNodeDefinition("C2", "B")
            );
            ExecutorService pool = Executors.newFixedThreadPool(2);
            try {
                for (int round = 0; round < 200; round++) {
                    SyncTreeEngine engine = new SyncTreeEngine("upg-race-" + round, "UpgRace", defs);
                    assertThat(engine.lock("C1", "alice").status()).isEqualTo(LockStatus.LOCKED);

                    CyclicBarrier barrier = new CyclicBarrier(2);
                    Future<LockResult> fUpgrade = pool.submit(() -> {
                        barrier.await(5, TimeUnit.SECONDS);
                        return engine.upgrade("A", "alice");
                    });
                    Future<LockResult> fChild = pool.submit(() -> {
                        barrier.await(5, TimeUnit.SECONDS);
                        return engine.lock("C2", "alice");
                    });

                    LockResult rUpgrade = fUpgrade.get(5, TimeUnit.SECONDS);
                    LockResult rChild = fChild.get(5, TimeUnit.SECONDS);

                    if (rUpgrade.success() && rChild.success()) {
                        // Valid only if child acquired first and was then released by upgrade
                        assertThat(engine.getNodeStatus("A").locked()).isTrue();
                        assertThat(engine.getNodeStatus("C1").locked()).isFalse();
                        assertThat(engine.getNodeStatus("C2").locked()).isFalse();
                    } else if (rUpgrade.success()) {
                        assertThat(rChild.status()).isEqualTo(LockStatus.ANCESTOR_LOCKED);
                        assertThat(engine.getNodeStatus("A").locked()).isTrue();
                        assertThat(engine.getNodeStatus("C1").locked()).isFalse();
                        assertThat(engine.getNodeStatus("C2").locked()).isFalse();
                    } else {
                        throw new AssertionError("Upgrade must succeed because all locked descendants belong to alice: " + rUpgrade);
                    }

                    assertThat(engine.verifyInvariants().valid()).isTrue();
                }
            } finally {
                pool.shutdownNow();
                pool.awaitTermination(5, TimeUnit.SECONDS);
            }
        });
    }

    @Test
    void mixedRandomStormWithReadersPreservesAllInvariants() {
        assertTimeoutPreemptively(Duration.ofSeconds(30), () -> {
            List<TreeNodeDefinition> defs = buildWideTree(4, 3, 3); // 1 + 4 + 12 + 36 = 53 nodes
            List<String> nodeIds = defs.stream().map(TreeNodeDefinition::nodeId).toList();
            SyncTreeEngine engine = new SyncTreeEngine("storm", "Storm", defs, Duration.ofSeconds(5), 1000);

            int workerThreads = 24;
            int opsPerWorker = 400;
            String[] owners = {"alice", "bob", "charlie", "dave"};

            ExecutorService pool = Executors.newFixedThreadPool(workerThreads + 1);
            CountDownLatch ready = new CountDownLatch(workerThreads + 1);
            CountDownLatch start = new CountDownLatch(1);
            AtomicBoolean stopReader = new AtomicBoolean(false);
            AtomicInteger snapshotCount = new AtomicInteger();

            try {
                Future<?> reader = pool.submit(() -> {
                    ready.countDown();
                    try {
                        start.await(5, TimeUnit.SECONDS);
                        while (!stopReader.get()) {
                            TreeSnapshot snap = engine.getSnapshot();
                            assertThat(snap.nodeCount()).isEqualTo(nodeIds.size());
                            snapshotCount.incrementAndGet();
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });

                List<Future<?>> workers = new ArrayList<>(workerThreads);
                for (int w = 0; w < workerThreads; w++) {
                    final long seed = 1000L + w;
                    workers.add(pool.submit(() -> {
                        Random rng = new Random(seed);
                        ready.countDown();
                        try {
                            start.await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                        for (int i = 0; i < opsPerWorker; i++) {
                            String nodeId = nodeIds.get(rng.nextInt(nodeIds.size()));
                            String owner = owners[rng.nextInt(owners.length)];
                            int roll = rng.nextInt(100);
                            LockResult res;
                            if (roll < 45) {
                                res = engine.lock(nodeId, owner);
                            } else if (roll < 80) {
                                res = engine.unlock(nodeId, owner);
                            } else {
                                res = engine.upgrade(nodeId, owner);
                            }
                            assertThat(res.status()).isNotIn(LockStatus.TIMEOUT, LockStatus.INTERRUPTED);
                        }
                    }));
                }

                assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
                start.countDown();

                for (Future<?> f : workers) {
                    f.get(25, TimeUnit.SECONDS);
                }
                stopReader.set(true);
                reader.get(5, TimeUnit.SECONDS);

                assertThat(snapshotCount.get()).isGreaterThan(0);

                InvariantReport report = engine.verifyInvariants();
                assertThat(report.valid())
                        .as("Violations: %s", report.violations())
                        .isTrue();
                assertThat(report.checkedNodes()).isEqualTo(nodeIds.size());
                assertThat(report.actualLockedCount()).isEqualTo(report.trackedActiveLockCount());
            } finally {
                stopReader.set(true);
                pool.shutdownNow();
                pool.awaitTermination(5, TimeUnit.SECONDS);
            }
        });
    }

    @Test
    void structuralMutationsRacingWithLocksPreserveInvariants() {
        assertTimeoutPreemptively(Duration.ofSeconds(20), () -> {
            List<TreeNodeDefinition> defs = buildWideTree(4, 2, 2);
            SyncTreeEngine engine = new SyncTreeEngine("mut-storm", "MutationStorm", defs, Duration.ofSeconds(5), 1000);

            ExecutorService pool = Executors.newFixedThreadPool(10);
            CountDownLatch ready = new CountDownLatch(10);
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> futures = new ArrayList<>();

            try {
                // 8 lock/unlock threads
                for (int w = 0; w < 8; w++) {
                    final int idx = w;
                    futures.add(pool.submit(() -> {
                        Random rng = new Random(500L + idx);
                        ready.countDown();
                        try {
                            start.await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                        String branch = "b" + (idx % 4);
                        String leaf = branch + "_s" + (idx % 2) + "_l0";
                        String owner = "owner-" + (idx % 2);
                        for (int i = 0; i < 150; i++) {
                            if (rng.nextBoolean()) {
                                engine.lock(leaf, owner);
                            } else {
                                engine.unlock(leaf, owner);
                            }
                            if (i % 15 == 0) {
                                engine.upgrade(branch, owner);
                                engine.unlock(branch, owner);
                            }
                        }
                    }));
                }

                // 2 mutator threads attempting add/delete on dynamic nodes
                for (int m = 0; m < 2; m++) {
                    final int mid = m;
                    futures.add(pool.submit(() -> {
                        ready.countDown();
                        try {
                            start.await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                        for (int i = 0; i < 50; i++) {
                            String id = "dyn_" + mid + "_" + i;
                            try {
                                engine.addNode("b" + (i % 4), id, id);
                            } catch (RuntimeException ignored) {
                                // Expected when branch is locked.
                            }
                            try {
                                engine.deleteNode(id);
                            } catch (RuntimeException ignored) {
                                // Expected if node wasn't created or ancestor is locked.
                            }
                        }
                    }));
                }

                assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
                start.countDown();
                for (Future<?> f : futures) {
                    f.get(15, TimeUnit.SECONDS);
                }

                InvariantReport report = engine.verifyInvariants();
                assertThat(report.valid())
                        .as("Violations: %s", report.violations())
                        .isTrue();
            } finally {
                pool.shutdownNow();
                pool.awaitTermination(5, TimeUnit.SECONDS);
            }
        });
    }
}
