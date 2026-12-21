using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// #5941: a reported-bound catch-up whose cut is not taken reads each owed partition to its
/// recorded bound and no further, leaves every partition it owes nothing to the stall drive,
/// and is not counted as stall progress. Uncapped, it replayed every partition to the head,
/// and a hand-off that kept the cut declined re-armed it on every raised bound.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    [NonParallelizable]
    public async Task A_catch_up_whose_cut_is_not_taken_reads_only_to_its_bound()
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var wal = new GrowingWal();
            wal.GrowTo(0);
            var (grain, _, _, _) = CreateLeafForCoverageRepair(
                persistedCheckpoint: 0,
                treeId: UniqueCoverageRepairTreeId("capped-catch-up-bound"),
                maxConcurrentReplays: TimerAdmissionCeiling,
                replayCoordinator: wal.Coordinator);
            await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);
            wal.GrowTo(20);

            grain.NoteReportedBoundCatchUp(0, 1, 5);
            Assert.That(grain.TakeReportedBoundCatchUp(), Is.True, "precondition: the bound is owed");
            wal.Coordinator.ClearReceivedCalls();

            await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.ReportedBoundCatchUpArm);

            var readTo = SliceReadUpperBounds(wal.Coordinator);
            Assert.Multiple(() =>
            {
                Assert.That(readTo, Is.Not.Empty, "precondition: the catch-up read the WAL");
                Assert.That(readTo, Is.All.LessThanOrEqualTo(5L), "the catch-up read past its bound towards the head");
                Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(5L), "the catch-up did not stop at its bound");
                Assert.That(grain.TakeReportedBoundCatchUp(), Is.False, "a bound the catch-up read was owed again");
            });
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    [Test]
    [NonParallelizable]
    public async Task A_capped_catch_up_probes_classifies_and_reads_nothing_on_a_partition_it_owes_nothing()
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var wal = new GrowingWal();
            wal.GrowTo(0);
            var classified = new List<int>();
            var (grain, _, _, _) = CreateLeafForCoverageRepair(
                persistedCheckpoint: 0,
                walPartitions: 2,
                treeId: UniqueCoverageRepairTreeId("capped-catch-up-scope"),
                maxConcurrentReplays: TimerAdmissionCeiling,
                replayCoordinator: wal.Coordinator,
                detectorDecisionForPartition: partition =>
                {
                    classified.Add(partition);
                    return FallOffLogDecision.TailReplay;
                });
            await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);
            using (LatticeApplyOffsetContext.BeginScope(1, 0))
            {
                await ((ILeafProjection)grain).SetCheckpointOffsetAsync(0, CancellationToken.None);
            }

            wal.GrowTo(20);
            grain.NoteReportedBoundCatchUp(0, 2, 5);
            Assert.That(grain.TakeReportedBoundCatchUp(), Is.True, "precondition: partition 0 owes a read");
            wal.Coordinator.ClearReceivedCalls();
            classified.Clear();

            await grain.DispatchTimerDriveAsync(2, BPlusLeafGrain.ReportedBoundCatchUpArm);

            var headProbes = wal.Coordinator.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(ILeafReplayCoordinatorGrain.GetHeadOffsetAsync));
            Assert.Multiple(() =>
            {
                Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(5L), "the owed partition was not read to its bound");
                Assert.That(grain.GetCurrentCheckpointForPartition(1), Is.Zero, "the catch-up read a partition it owed nothing");
                Assert.That(SliceReadUpperBounds(wal.Coordinator), Is.All.LessThanOrEqualTo(5L), "the catch-up read towards a head");
                Assert.That(classified, Is.EqualTo(new[] { 0 }), "the catch-up asked the fall-off detector about a partition it does not read");
                Assert.That(headProbes, Is.EqualTo(1), "the catch-up probed the head of a partition it does not read");
            });
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    [Test]
    [NonParallelizable]
    public async Task A_catch_up_whose_bound_was_passed_before_its_drive_makes_no_call()
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var wal = new GrowingWal();
            wal.GrowTo(0);
            var (grain, _, _, _) = CreateLeafForCoverageRepair(
                persistedCheckpoint: 0,
                treeId: UniqueCoverageRepairTreeId("capped-catch-up-passed"),
                maxConcurrentReplays: TimerAdmissionCeiling,
                replayCoordinator: wal.Coordinator);
            await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);
            wal.GrowTo(20);

            grain.NoteReportedBoundCatchUp(0, 1, 5);
            Assert.That(grain.TakeReportedBoundCatchUp(), Is.True, "precondition: the bound is owed");
            using (LatticeApplyOffsetContext.BeginScope(0, 5))
            {
                await ((ILeafProjection)grain).SetCheckpointOffsetAsync(5, CancellationToken.None);
            }

            wal.Coordinator.ClearReceivedCalls();
            await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.ReportedBoundCatchUpArm);

            Assert.Multiple(() =>
            {
                Assert.That(wal.Coordinator.ReceivedCalls(), Is.Empty, "a catch-up owing nothing still replayed");
                Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(5L), "a catch-up owing nothing moved the checkpoint");
                Assert.That(grain.TakeReportedBoundCatchUp(), Is.False, "a passed bound was re-armed");
            });
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    [Test]
    [NonParallelizable]
    public async Task A_capped_catch_up_is_not_stall_progress()
    {
        // BH1: progress is a replay or a catch-up to the head. A catch-up capped at its bound
        // reaches neither, so the stall count it finds carries on, and the stall drive still
        // reads the partitions the catch-up left. Counted as progress, a catch-up re-armed by
        // every raised bound reset the count on every tick and starved them.
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var wal = new GrowingWal();
            wal.GrowTo(0);
            var (grain, _, _, _) = CreateLeafForCoverageRepair(
                persistedCheckpoint: 0,
                treeId: UniqueCoverageRepairTreeId("capped-catch-up-stall"),
                maxConcurrentReplays: TimerAdmissionCeiling,
                replayCoordinator: wal.Coordinator);
            await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);

            // A real checkpoint: an unassigned one reads as never checkpointed (#2703),
            // which the stall check leaves to the starved arm.
            using (LatticeApplyOffsetContext.BeginScope(0, 0))
            {
                await ((ILeafProjection)grain).SetCheckpointOffsetAsync(0, CancellationToken.None);
            }

            wal.GrowTo(20);

            // A baseline, then every tick below the threshold but the last.
            var stalledBefore = false;
            for (var tick = 0; tick < TicksToReachStalledDrive - 1; tick++)
            {
                stalledBefore |= await grain.IsCheckpointStalledBehindLiveDataAsync(1, CancellationToken.None);
            }

            grain.NoteReportedBoundCatchUp(0, 1, 5);
            Assert.That(grain.TakeReportedBoundCatchUp(), Is.True, "precondition: the bound is owed");
            await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.ReportedBoundCatchUpArm);
            Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(5L), "precondition: the catch-up stopped at its bound");

            var stalledAfter = await grain.IsCheckpointStalledBehindLiveDataAsync(1, CancellationToken.None);

            Assert.Multiple(() =>
            {
                Assert.That(stalledBefore, Is.False, "precondition: the stall count had not reached its threshold");
                Assert.That(stalledAfter, Is.True, "the capped catch-up reset the stall count, so the partition tail it left goes undriven");
            });
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    /// <summary>The inclusive upper bound of every slice read the coordinator served.</summary>
    private static List<long> SliceReadUpperBounds(ILeafReplayCoordinatorGrain coordinator) =>
        coordinator.ReceivedCalls()
            .Where(c => c.GetMethodInfo().Name == nameof(ILeafReplayCoordinatorGrain.ReadSliceAsync))
            .Select(c => (long)c.GetArguments()[1]!)
            .ToList();
}
