using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A full coverage-lag pass that finds the leaf stalled hands over to a drive, and that stores the leaf's snapshot when it has read. While the storage
/// sheds, the drive is put off (issue #6913), and the snapshot must not be: it reads no log, and an opening reads all that stands above it.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    [NonParallelizable]
    public async Task A_full_pass_whose_stall_drive_is_shed_stores_what_the_leaf_has_written([Values] bool isStoredLater)
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var wal = new GrowingWal();
            wal.GrowTo(0);
            var rig = new LiveAdvanceRig(firstOffset: 1);
            rig.FenceGate.IsPreArmOpen = true;
            var (grain, state, _, saved) = CreateLeafForCoverageRepair(
                persistedCheckpoint: 0, treeId: UniqueCoverageRepairTreeId("shed-bank"), maxConcurrentReplays: TimerAdmissionCeiling,
                replayCoordinator: wal.Coordinator, liveAdvance: rig, materialiserCheckpointInterval: isStoredLater ? TimeSpan.FromHours(1) : null);
            await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);
            await InitialiseOwnMarkerAsync(rig);
            var shedding = new SheddingGate();
            grain.UseEstateLoadSheddingForTest(shedding);
            var permits = BPlusLeafGrain.ReplayConcurrencyGateForTest!.CurrentCount;

            var hasRead = false;
            var tick = 0;
            for (; tick < 12 && shedding.Asks.Count < 3; tick++)
            {
                var asked = shedding.Asks.Count;
                hasRead |= await HeadDriveTickAsync(grain, wal, rig, tick, foreign: 3);
                var own = grain.GetCurrentCheckpointForPartition(0);
                Assert.That(own, Is.LessThan(wal.NewestOffset), "precondition: others have written above the leaf");
                var pass = $"pass {tick}, {(shedding.Asks.Count > asked ? "shed" : "not stalled")}";
                Assert.That(saved.LastOrDefault()?.SnapshotOffsetsByPartition?[0], Is.EqualTo(own), $"{pass}: the snapshot");
                Assert.That(state.State.ProjectionCheckpointOffset, Is.EqualTo(own), $"{pass}: the row");
            }

            Assert.That(shedding.Asks, Has.Count.EqualTo(3), "precondition: three drives were offered, and put off");
            await SetStampedAsync(grain, "last", "v");
            wal.GrowTo(rig.Writer.NextOffset(0) - 1);
            Assert.That(await grain.TryAdvanceLiveCheckpointAsync(fetchReports: true), Is.True, "precondition: there is something to store");
            var stored = (saved.Count, state.WriteCount);
            await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.FastStalledDriveArm);

            Assert.Multiple(() =>
            {
                Assert.That((saved.Count, state.WriteCount), Is.EqualTo(stored), "the fast check comes every few seconds and stores nothing");
                Assert.That(hasRead, Is.False, "the log is not read");
                Assert.That(BPlusLeafGrain.ReplayConcurrencyGateForTest!.CurrentCount, Is.EqualTo(permits), "no permit is taken");
                Assert.That(grain.CoverageLagDriveDeferredSinceForTest, Is.EqualTo(shedding.FirstDeferredAt), "the drive stays owed, with its age");
            });

            shedding.Decision = EstateAdmissionDecision.Admit;
            Assert.That(await HeadDriveTickAsync(grain, wal, rig, tick, foreign: 3), Is.True, "the first pass after that drives");
            Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(wal.NewestOffset));
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    /// <summary>
    /// Most of what a leaf is behind belongs to other leaves. A log partition says without a read of the log whether something for this leaf is among it,
    /// so only a drive that then has to read waits while the storage sheds. The fast check is the one that drives most leaves.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task A_drive_that_its_cut_settles_does_not_wait_for_the_gate(
        [Values(BPlusLeafGrain.FastStalledDriveArm, BPlusLeafGrain.StalledDriveArm)] string arm, [Values] bool isForThisLeaf)
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var wal = new GrowingWal();
            wal.GrowTo(0);
            var rig = new LiveAdvanceRig(firstOffset: 1);
            rig.FenceGate.IsPreArmOpen = true;
            var (grain, state, _, saved) = CreateLeafForCoverageRepair(
                persistedCheckpoint: 0, treeId: UniqueCoverageRepairTreeId("shed-cut"), maxConcurrentReplays: TimerAdmissionCeiling,
                replayCoordinator: wal.Coordinator, liveAdvance: rig, materialiserCheckpointInterval: TimeSpan.FromHours(1));
            await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);
            await InitialiseOwnMarkerAsync(rig);
            var highForThisLeaf = -1L;
            rig.Shard.GetSplitCutAsync(Arg.Any<WalAppendStamp>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>()).Returns(
                _ => Task.FromResult(new WalSplitCut(Head: wal.NewestOffset + 1, ForeignHigh: highForThisLeaf, UnstampedWatermark: -1)));
            await SetStampedAsync(grain, "own", "v");
            for (var i = 0; i < 20; i++)
                rig.Writer.ForeignAppend();
            wal.GrowTo(rig.Writer.NextOffset(0) - 1);
            highForThisLeaf = isForThisLeaf ? wal.NewestOffset : -1;
            var shedding = new SheddingGate();
            grain.UseEstateLoadSheddingForTest(shedding);
            var permits = BPlusLeafGrain.ReplayConcurrencyGateForTest!.CurrentCount;
            wal.Coordinator.ClearReceivedCalls();

            await grain.DispatchTimerDriveAsync(1, arm, cutFirst: true);

            var position = grain.GetCurrentCheckpointForPartition(0);
            Assert.Multiple(() =>
            {
                Assert.That(position, isForThisLeaf ? Is.LessThan(wal.NewestOffset) : Is.EqualTo(wal.NewestOffset), "what is for this leaf has to be read");
                Assert.That(shedding.Asks, Has.Count.EqualTo(isForThisLeaf ? 1 : 0), "only a read asks the gate");
                Assert.That(grain.CoverageLagDriveDeferredSinceForTest, Is.EqualTo(isForThisLeaf ? shedding.FirstDeferredAt : null), "whether a drive is owed");
                Assert.That(ReadTheWal(wal), Is.False, "the log is not read");
                Assert.That(BPlusLeafGrain.ReplayConcurrencyGateForTest!.CurrentCount, Is.EqualTo(permits), "no permit is taken");
                if (!isForThisLeaf)
                {
                    Assert.That(state.State.ProjectionCheckpointOffset, Is.EqualTo(position), "the row");
                    Assert.That(saved.LastOrDefault()?.SnapshotOffsetsByPartition?[0], Is.EqualTo(position), "the snapshot");
                }
            });

            // A read that is no longer owed takes its age with it: a later one would be overdue too early.
            highForThisLeaf = -1;
            await grain.DispatchTimerDriveAsync(1, arm, cutFirst: true);
            Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(wal.NewestOffset));
            Assert.That(shedding.Asks, Has.Count.EqualTo(isForThisLeaf ? 1 : 0));
            Assert.That(grain.CoverageLagDriveDeferredSinceForTest, Is.Null);
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    [Test]
    public async Task A_catch_up_that_has_passed_its_bound_meanwhile_does_not_ask_the_gate()
    {
        var (grain, _, _, _) = CreateLeafForCoverageRepair(persistedCheckpoint: 10, treeId: UniqueCoverageRepairTreeId("shed-passed"));
        await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);
        var shedding = new SheddingGate();
        grain.UseEstateLoadSheddingForTest(shedding);
        grain.NoteReportedBoundCatchUp(0, 1, 5);
        Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.GreaterThanOrEqualTo(5), "precondition: the bound is passed");

        await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.ReportedBoundCatchUpArm);

        Assert.That(shedding.Asks, Is.Empty);
        Assert.That(grain.CoverageLagDriveDeferredSinceForTest, Is.Null);
    }
}
