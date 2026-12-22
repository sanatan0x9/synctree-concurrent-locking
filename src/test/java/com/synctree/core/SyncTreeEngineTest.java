package com.synctree.core;

import com.synctree.exception.InvalidRequestException;
import com.synctree.exception.InvalidTreeException;
import com.synctree.exception.NodeNotFoundException;
import com.synctree.exception.StructuralConflictException;
import com.synctree.exception.TreeNotFoundException;
import com.synctree.model.ActiveLockEntry;
import com.synctree.model.InvariantReport;
import com.synctree.model.LockResult;
import com.synctree.model.LockStatus;
import com.synctree.model.NodeDeletionResult;
import com.synctree.model.NodeStatus;
import com.synctree.model.TreeMetricsSnapshot;
import com.synctree.model.TreeNode;
import com.synctree.model.TreeNodeDefinition;
import com.synctree.model.TreeSnapshot;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SyncTreeEngineTest {

    private static SyncTreeEngine createSampleEngine() {
        // root -> A -> B -> C
        // root -> A -> D
        // root -> X -> Y
        return new SyncTreeEngine("t1", "Sample", List.of(
                new TreeNodeDefinition("root", null, "Root"),
                new TreeNodeDefinition("A", "root", "Branch A"),
                new TreeNodeDefinition("B", "A", "Sub B"),
                new TreeNodeDefinition("C", "B", "Leaf C"),
                new TreeNodeDefinition("D", "A", "Leaf D"),
                new TreeNodeDefinition("X", "root", "Branch X"),
                new TreeNodeDefinition("Y", "X", "Leaf Y")
        ));
    }

    @Test
    void rootLockAndUnlockHappyPath() {
        SyncTreeEngine engine = new SyncTreeEngine("single", "Single", List.of(
                new TreeNodeDefinition("root", null, "Root")
        ));

        LockResult locked = engine.lock("root", "alice");
        assertThat(locked.success()).isTrue();
        assertThat(locked.status()).isEqualTo(LockStatus.LOCKED);
        assertThat(engine.getActiveLocks()).extracting(ActiveLockEntry::nodeId).containsExactly("root");

        LockResult unlocked = engine.unlock("root", "alice");
        assertThat(unlocked.success()).isTrue();
        assertThat(unlocked.status()).isEqualTo(LockStatus.UNLOCKED);
        assertThat(engine.getActiveLocks()).isEmpty();
        assertThat(engine.verifyInvariants().valid()).isTrue();
    }

    @Test
    void lockConflictsWithAncestorDescendantAndDuplicate() {
        SyncTreeEngine engine = createSampleEngine();

        assertThat(engine.lock("A", "alice").status()).isEqualTo(LockStatus.LOCKED);

        // Descendant blocked by locked ancestor
        LockResult childLock = engine.lock("C", "bob");
        assertThat(childLock.success()).isFalse();
        assertThat(childLock.status()).isEqualTo(LockStatus.ANCESTOR_LOCKED);
        assertThat(childLock.conflictNodeId()).isEqualTo("A");
        assertThat(childLock.conflictOwnerId()).isEqualTo("alice");

        // Ancestor blocked by locked descendant
        LockResult rootLock = engine.lock("root", "bob");
        assertThat(rootLock.success()).isFalse();
        assertThat(rootLock.status()).isEqualTo(LockStatus.DESCENDANT_LOCKED);
        assertThat(rootLock.conflictNodeId()).isEqualTo("A");
        assertThat(rootLock.conflictOwnerId()).isEqualTo("alice");

        // Duplicate lock rejected for both same owner (non-reentrant) and different owner
        assertThat(engine.lock("A", "alice").status()).isEqualTo(LockStatus.ALREADY_LOCKED);
        assertThat(engine.lock("A", "bob").status()).isEqualTo(LockStatus.ALREADY_LOCKED);

        // Disjoint branch succeeds
        assertThat(engine.lock("Y", "bob").status()).isEqualTo(LockStatus.LOCKED);

        NodeStatus cStatus = engine.getNodeStatus("C");
        assertThat(cStatus.ancestorLocked()).isTrue();
        assertThat(cStatus.lockingAncestorId()).isEqualTo("A");
        assertThat(cStatus.lockingAncestorOwnerId()).isEqualTo("alice");

        NodeStatus rootStatus = engine.getNodeStatus("root");
        assertThat(rootStatus.lockedDescendantCount()).isEqualTo(2);
        assertThat(rootStatus.lockedDescendantIds()).containsExactly("A", "Y");

        assertThat(engine.verifyInvariants().valid()).isTrue();
    }

    @Test
    void unlockRejectsUnlockedAndWrongOwner() {
        SyncTreeEngine engine = createSampleEngine();

        assertThat(engine.unlock("C", "alice").status()).isEqualTo(LockStatus.NOT_LOCKED);

        assertThat(engine.lock("C", "alice").status()).isEqualTo(LockStatus.LOCKED);
        LockResult mismatch = engine.unlock("C", "bob");
        assertThat(mismatch.success()).isFalse();
        assertThat(mismatch.status()).isEqualTo(LockStatus.OWNERSHIP_MISMATCH);
        assertThat(mismatch.conflictOwnerId()).isEqualTo("alice");

        // Still locked by alice
        assertThat(engine.getNodeStatus("C").ownerId()).isEqualTo("alice");
        assertThat(engine.unlock("C", "alice").status()).isEqualTo(LockStatus.UNLOCKED);
        assertThat(engine.verifyInvariants().valid()).isTrue();
    }

    @Test
    void singleLevelUpgradeReleasesChildrenAndUpdatesAncestors() {
        SyncTreeEngine engine = createSampleEngine();

        assertThat(engine.lock("B", "alice").status()).isEqualTo(LockStatus.LOCKED);
        assertThat(engine.lock("D", "alice").status()).isEqualTo(LockStatus.LOCKED);

        LockResult upgraded = engine.upgrade("A", "alice");
        assertThat(upgraded.success()).isTrue();
        assertThat(upgraded.status()).isEqualTo(LockStatus.UPGRADED);
        assertThat(upgraded.affectedDescendants()).isEqualTo(2);

        assertThat(engine.getNodeStatus("A").locked()).isTrue();
        assertThat(engine.getNodeStatus("A").ownerId()).isEqualTo("alice");
        assertThat(engine.getNodeStatus("A").lockedDescendantCount()).isZero();
        assertThat(engine.getNodeStatus("B").locked()).isFalse();
        assertThat(engine.getNodeStatus("D").locked()).isFalse();
        assertThat(engine.getNodeStatus("root").lockedDescendantIds()).containsExactly("A");

        InvariantReport report = engine.verifyInvariants();
        assertThat(report.valid()).isTrue();
        assertThat(report.actualLockedCount()).isEqualTo(1);
    }

    @Test
    void multiLevelUpgradeClearsIntermediateNodesAndAncestors() {
        SyncTreeEngine engine = createSampleEngine();

        // root -> A -> B -> C and root -> A -> D
        assertThat(engine.lock("C", "alice").status()).isEqualTo(LockStatus.LOCKED);
        assertThat(engine.lock("D", "alice").status()).isEqualTo(LockStatus.LOCKED);

        assertThat(engine.getNodeStatus("B").lockedDescendantIds()).containsExactly("C");
        assertThat(engine.getNodeStatus("A").lockedDescendantIds()).containsExactly("C", "D");
        assertThat(engine.getNodeStatus("root").lockedDescendantIds()).containsExactly("C", "D");

        LockResult upgraded = engine.upgrade("A", "alice");
        assertThat(upgraded.success()).isTrue();
        assertThat(upgraded.affectedDescendants()).isEqualTo(2);

        // Intermediate node B MUST have zero lockedDescendants entries left!
        assertThat(engine.getInternalNode("B").getLockedDescendants()).isEmpty();
        assertThat(engine.getInternalNode("A").getLockedDescendants()).isEmpty();
        assertThat(engine.getNodeStatus("root").lockedDescendantIds()).containsExactly("A");
        assertThat(engine.getNodeStatus("C").locked()).isFalse();
        assertThat(engine.getNodeStatus("D").locked()).isFalse();
        assertThat(engine.getNodeStatus("A").locked()).isTrue();

        InvariantReport report = engine.verifyInvariants();
        assertThat(report.valid()).isTrue();
        assertThat(report.violations()).isEmpty();
        assertThat(report.actualLockedCount()).isEqualTo(1);
        assertThat(report.trackedActiveLockCount()).isEqualTo(1);
    }

    @Test
    void upgradeWithMixedOwnersRollsBackAtomically() {
        SyncTreeEngine engine = createSampleEngine();

        assertThat(engine.lock("C", "alice").status()).isEqualTo(LockStatus.LOCKED);
        assertThat(engine.lock("D", "bob").status()).isEqualTo(LockStatus.LOCKED);

        LockResult result = engine.upgrade("A", "alice");
        assertThat(result.success()).isFalse();
        assertThat(result.status()).isEqualTo(LockStatus.OWNERSHIP_MISMATCH);
        assertThat(result.conflictNodeId()).isEqualTo("D");
        assertThat(result.conflictOwnerId()).isEqualTo("bob");

        // Zero state mutated
        assertThat(engine.getNodeStatus("A").locked()).isFalse();
        assertThat(engine.getNodeStatus("C").ownerId()).isEqualTo("alice");
        assertThat(engine.getNodeStatus("D").ownerId()).isEqualTo("bob");
        assertThat(engine.getNodeStatus("root").lockedDescendantIds()).containsExactly("C", "D");
        assertThat(engine.verifyInvariants().valid()).isTrue();
    }

    @Test
    void upgradeRejectsNoDescendantsAlreadyLockedAndAncestorLocked() {
        SyncTreeEngine engine = createSampleEngine();

        // Leaf and unlocked internal node with no locked descendants
        assertThat(engine.upgrade("C", "alice").status()).isEqualTo(LockStatus.NO_LOCKED_DESCENDANTS);
        assertThat(engine.upgrade("A", "alice").status()).isEqualTo(LockStatus.NO_LOCKED_DESCENDANTS);

        // Already locked node
        assertThat(engine.lock("A", "alice").status()).isEqualTo(LockStatus.LOCKED);
        assertThat(engine.upgrade("A", "alice").status()).isEqualTo(LockStatus.ALREADY_LOCKED);

        // Ancestor locked
        assertThat(engine.upgrade("B", "alice").status()).isEqualTo(LockStatus.ANCESTOR_LOCKED);
        assertThat(engine.verifyInvariants().valid()).isTrue();
    }

    @Test
    void rejectsMalformedAndCyclicTrees() {
        // Empty
        assertThatThrownBy(() -> new SyncTreeEngine("t", "t", List.of()))
                .isInstanceOf(InvalidTreeException.class);
        // Duplicate node IDs
        assertThatThrownBy(() -> new SyncTreeEngine("t", "t", List.of(
                new TreeNodeDefinition("root", null),
                new TreeNodeDefinition("root", "root")
        ))).isInstanceOf(InvalidTreeException.class);
        // Self-parent cycle
        assertThatThrownBy(() -> new SyncTreeEngine("t", "t", List.of(
                new TreeNodeDefinition("a", "a")
        ))).isInstanceOf(InvalidTreeException.class);
        // Missing root (pure cycle)
        assertThatThrownBy(() -> new SyncTreeEngine("t", "t", List.of(
                new TreeNodeDefinition("a", "b"),
                new TreeNodeDefinition("b", "a")
        ))).isInstanceOf(InvalidTreeException.class);
        // Valid root + disconnected 2-node cycle
        assertThatThrownBy(() -> new SyncTreeEngine("t", "t", List.of(
                new TreeNodeDefinition("root", null),
                new TreeNodeDefinition("a", "b"),
                new TreeNodeDefinition("b", "a")
        ))).isInstanceOf(InvalidTreeException.class);
        // Multiple roots
        assertThatThrownBy(() -> new SyncTreeEngine("t", "t", List.of(
                new TreeNodeDefinition("r1", null),
                new TreeNodeDefinition("r2", null)
        ))).isInstanceOf(InvalidTreeException.class);
        // Unknown parent (orphan)
        assertThatThrownBy(() -> new SyncTreeEngine("t", "t", List.of(
                new TreeNodeDefinition("root", null),
                new TreeNodeDefinition("child", "ghost")
        ))).isInstanceOf(InvalidTreeException.class);
        // Path separator in nodeId
        assertThatThrownBy(() -> new SyncTreeEngine("t", "t", List.of(
                new TreeNodeDefinition("root/bad", null)
        ))).isInstanceOf(InvalidTreeException.class);
        // Exceeds max nodes
        assertThatThrownBy(() -> new SyncTreeEngine("t", "t", List.of(
                new TreeNodeDefinition("root", null),
                new TreeNodeDefinition("a", "root"),
                new TreeNodeDefinition("b", "root")
        ), Duration.ofSeconds(1), 2)).isInstanceOf(InvalidTreeException.class);
    }

    @Test
    void structuralMutationsRespectLocks() {
        SyncTreeEngine engine = createSampleEngine();

        NodeStatus added = engine.addNode("X", "Z", "Leaf Z");
        assertThat(added.nodeId()).isEqualTo("Z");
        assertThat(added.parentId()).isEqualTo("X");

        assertThatThrownBy(() -> engine.addNode("X", "Z", "Duplicate"))
                .isInstanceOf(StructuralConflictException.class);

        // Lock A -> cannot add under A or B, cannot delete A/B/C/D
        assertThat(engine.lock("A", "alice").status()).isEqualTo(LockStatus.LOCKED);
        assertThatThrownBy(() -> engine.addNode("A", "E", "E"))
                .isInstanceOf(StructuralConflictException.class);
        assertThatThrownBy(() -> engine.addNode("B", "F", "F"))
                .isInstanceOf(StructuralConflictException.class);
        assertThatThrownBy(() -> engine.deleteNode("A"))
                .isInstanceOf(StructuralConflictException.class);
        assertThatThrownBy(() -> engine.deleteNode("C"))
                .isInstanceOf(StructuralConflictException.class);
        assertThatThrownBy(() -> engine.deleteNode("root"))
                .isInstanceOf(StructuralConflictException.class);

        // Unlock A, lock C -> cannot delete A, B, or C (descendant/self locked)
        assertThat(engine.unlock("A", "alice").status()).isEqualTo(LockStatus.UNLOCKED);
        assertThat(engine.lock("C", "alice").status()).isEqualTo(LockStatus.LOCKED);
        assertThatThrownBy(() -> engine.deleteNode("A"))
                .isInstanceOf(StructuralConflictException.class);
        assertThatThrownBy(() -> engine.deleteNode("B"))
                .isInstanceOf(StructuralConflictException.class);
        assertThatThrownBy(() -> engine.deleteNode("C"))
                .isInstanceOf(StructuralConflictException.class);

        // Unlocked subtree X (with Y and Z) can be deleted cleanly
        NodeDeletionResult deletion = engine.deleteNode("X");
        assertThat(deletion.deletedCount()).isEqualTo(3);
        assertThat(deletion.remainingNodeCount()).isEqualTo(5);
        assertThatThrownBy(() -> engine.getNodeStatus("Y")).isInstanceOf(NodeNotFoundException.class);

        assertThat(engine.verifyInvariants().valid()).isTrue();
    }

    @Test
    void treeDeletionChecksActiveLocksAndBlocksSubsequentCalls() {
        SyncTreeEngine engine = createSampleEngine();
        assertThat(engine.lock("C", "alice").status()).isEqualTo(LockStatus.LOCKED);

        assertThatThrownBy(() -> engine.markDeletedIfAllowed(false))
                .isInstanceOf(StructuralConflictException.class);

        int dropped = engine.markDeletedIfAllowed(true);
        assertThat(dropped).isEqualTo(1);
        assertThatThrownBy(() -> engine.lock("D", "bob")).isInstanceOf(TreeNotFoundException.class);
    }

    @Test
    void inProcessThreadOwnerConvenienceOverloadWorks() throws Exception {
        SyncTreeEngine engine = createSampleEngine();
        assertThat(engine.lock("C").status()).isEqualTo(LockStatus.LOCKED);

        ExecutorService other = Executors.newSingleThreadExecutor();
        try {
            LockResult otherUnlock = other.submit(() -> engine.unlock("C")).get(5, TimeUnit.SECONDS);
            assertThat(otherUnlock.status()).isEqualTo(LockStatus.OWNERSHIP_MISMATCH);
        } finally {
            other.shutdownNow();
        }

        assertThat(engine.unlock("C").status()).isEqualTo(LockStatus.UNLOCKED);
    }

    @Test
    void deepChainTreeDoesNotStackOverflow() {
        int depth = 1_500;
        List<TreeNodeDefinition> defs = new ArrayList<>(depth);
        defs.add(new TreeNodeDefinition("n0", null));
        for (int i = 1; i < depth; i++) {
            defs.add(new TreeNodeDefinition("n" + i, "n" + (i - 1)));
        }

        SyncTreeEngine engine = new SyncTreeEngine("deep", "Deep", defs);
        assertThat(engine.lock("n1499", "alice").status()).isEqualTo(LockStatus.LOCKED);
        assertThat(engine.upgrade("n750", "alice").status()).isEqualTo(LockStatus.UPGRADED);
        TreeSnapshot snapshot = engine.getSnapshot();
        assertThat(snapshot.nodeCount()).isEqualTo(depth);
        assertThat(snapshot.activeLockCount()).isEqualTo(1);
        assertThat(engine.verifyInvariants().valid()).isTrue();
    }

    @Test
    void timeoutAndInterruptReturnCleanFailuresAndRestoreInterruptFlag() throws Exception {
        SyncTreeEngine engine = createSampleEngine();
        TreeNode target = engine.getInternalNode("C");

        CountDownLatch lockedLatch = new CountDownLatch(1);
        CountDownLatch releaseLatch = new CountDownLatch(1);
        ExecutorService holder = Executors.newSingleThreadExecutor();
        try {
            Future<?> future = holder.submit(() -> {
                target.getRwLock().writeLock().lock();
                try {
                    lockedLatch.countDown();
                    releaseLatch.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    target.getRwLock().writeLock().unlock();
                }
            });

            assertThat(lockedLatch.await(5, TimeUnit.SECONDS)).isTrue();

            LockResult timedOut = engine.lock("C", "alice", Duration.ofMillis(40));
            assertThat(timedOut.success()).isFalse();
            assertThat(timedOut.status()).isEqualTo(LockStatus.TIMEOUT);

            AtomicBoolean flagPreserved = new AtomicBoolean(false);
            ExecutorService waiter = Executors.newSingleThreadExecutor();
            try {
                LockResult interrupted = waiter.submit(() -> {
                    Thread.currentThread().interrupt();
                    LockResult res = engine.lock("C", "alice", Duration.ofSeconds(1));
                    flagPreserved.set(Thread.currentThread().isInterrupted());
                    Thread.interrupted(); // clear before pool reuse
                    return res;
                }).get(5, TimeUnit.SECONDS);
                assertThat(interrupted.status()).isEqualTo(LockStatus.INTERRUPTED);
                assertThat(flagPreserved.get()).isTrue();
            } finally {
                waiter.shutdownNow();
            }

            releaseLatch.countDown();
            future.get(5, TimeUnit.SECONDS);
        } finally {
            releaseLatch.countDown();
            holder.shutdownNow();
        }

        // After holder releases, engine is completely healthy and unlocked
        assertThat(engine.lock("C", "alice").status()).isEqualTo(LockStatus.LOCKED);
        assertThat(engine.verifyInvariants().valid()).isTrue();

        TreeMetricsSnapshot metrics = engine.getMetrics();
        assertThat(metrics.lockTimeouts()).isEqualTo(1);
        assertThat(metrics.lockInterrupts()).isEqualTo(1);
        assertThat(metrics.lockSuccesses()).isEqualTo(1);
        assertThat(metrics.conflictBreakdown()).containsEntry("TIMEOUT", 1L).containsEntry("INTERRUPTED", 1L);
    }

    @Test
    void invariantAuditorDetectsStaleEntry() {
        SyncTreeEngine engine = createSampleEngine();
        TreeNode root = engine.getInternalNode("root");
        TreeNode leaf = engine.getInternalNode("C");
        root.getLockedDescendants().add(leaf); // deliberately inject stale entry

        InvariantReport report = engine.verifyInvariants();
        assertThat(report.valid()).isFalse();
        assertThat(report.violations()).anyMatch(v -> v.contains("Stale lockedDescendants entry 'C' on node 'root'"));
    }

    @Test
    void rejectsInvalidInputs() {
        SyncTreeEngine engine = createSampleEngine();
        assertThatThrownBy(() -> engine.lock(" ", "alice")).isInstanceOf(InvalidRequestException.class);
        assertThatThrownBy(() -> engine.lock("C", " ")).isInstanceOf(InvalidRequestException.class);
        assertThatThrownBy(() -> engine.lock("C", "alice", Duration.ZERO)).isInstanceOf(InvalidRequestException.class);
        assertThatThrownBy(() -> engine.lock("missing", "alice")).isInstanceOf(NodeNotFoundException.class);
    }
}
