using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The reported-bound catch-up (#5851, a5e2e2ef's ruling 2): a pre-arm leaf whose
/// claimless advance or split hint is held only by a reported foreign or unstamped
/// record above its checkpoint reads past it on its next coverage-lag tick, through the
/// existing drive's replay, once per bound - and never on the write that reported it.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    [NonParallelizable]
    public async Task A_reported_bound_hold_is_read_past_on_the_next_tick_once()
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var wal = new GrowingWal();
            wal.GrowTo(0);
            var rig = new LiveAdvanceRig(firstOffset: 1);
            rig.FenceGate.IsPreArmOpen = true;
            var (grain, _, _, _) = CreateLeafForCoverageRepair(
                persistedCheckpoint: 0,
                treeId: UniqueCoverageRepairTreeId("reported-bound-catch-up"),
                maxConcurrentReplays: TimerAdmissionCeiling,
                replayCoordinator: wal.Coordinator,
                liveAdvance: rig);
            await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);
            await InitialiseOwnMarkerAsync(rig);

            // A warm-up tick banks the leaf's first write, so the tick under test is not the
            // starved arm, whose drive would read the WAL whatever the catch-up does.
            await SetStampedAsync(grain, "w", "0");
            wal.GrowTo(rig.Writer.NextOffset(0) - 1);
            await grain.OnCoverageLagTimerTickAsync(CancellationToken.None);

            var foreign = rig.Writer.ForeignAppend();
            rig.ReportedWatermark = foreign;
            await SetStampedAsync(grain, "a", "1");
            wal.GrowTo(rig.Writer.NextOffset(0) - 1);
            Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.LessThan(foreign),
                "precondition: the reported record is above the leaf's checkpoint");

            wal.Coordinator.ClearReceivedCalls();
            var starvedDeclines = await CountStarvedArmDeclinesAsync(() => grain.OnCoverageLagTimerTickAsync(CancellationToken.None));
            var readOnFirstTick = wal.Coordinator.ReceivedCalls().Any(c => c.GetMethodInfo().Name == nameof(ILeafReplayCoordinatorGrain.ReadSliceAsync));
            var caughtUp = grain.GetCurrentCheckpointForPartition(0);

            wal.Coordinator.ClearReceivedCalls();
            await grain.OnCoverageLagTimerTickAsync(CancellationToken.None);
            var readOnSecondTick = wal.Coordinator.ReceivedCalls().Any(c => c.GetMethodInfo().Name == nameof(ILeafReplayCoordinatorGrain.ReadSliceAsync));

            Assert.Multiple(() =>
            {
                Assert.That(starvedDeclines, Is.Zero, "precondition: the tick under test took the starved arm");
                Assert.That(readOnFirstTick, Is.True, "the tick did not read past the reported record");
                Assert.That(caughtUp, Is.GreaterThanOrEqualTo(foreign), "the catch-up did not move the checkpoint past the reported bound");
                Assert.That(readOnSecondTick, Is.False, "a caught-up bound was read again");
            });
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    [Test]
    [NonParallelizable]
    public async Task A_leaf_owing_a_catch_up_stays_resident_until_it_has_read_past_the_bound()
    {
        // #6166: the owed catch-up is held only in memory, so a leaf that idled out owing one
        // made the next read pay it. It now holds itself resident until its drive has paid.
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var wal = new GrowingWal();
            wal.GrowTo(0);
            var rig = new LiveAdvanceRig(firstOffset: 1);
            rig.FenceGate.IsPreArmOpen = true;
            var (grain, _, _, _) = CreateLeafForCoverageRepair(
                persistedCheckpoint: 0,
                treeId: UniqueCoverageRepairTreeId("owed-catch-up-residency"),
                maxConcurrentReplays: TimerAdmissionCeiling,
                replayCoordinator: wal.Coordinator,
                liveAdvance: rig);
            var holds = new List<TimeSpan>();
            grain.DelayDeactivationForTest = holds.Add;
            await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);
            await InitialiseOwnMarkerAsync(rig);
            await SetStampedAsync(grain, "w", "0");
            wal.GrowTo(rig.Writer.NextOffset(0) - 1);
            await grain.OnCoverageLagTimerTickAsync(CancellationToken.None);
            Assert.That(holds, Is.Empty, "precondition: a leaf owing nothing holds nothing");

            var foreign = rig.Writer.ForeignAppend();
            rig.ReportedWatermark = foreign;
            await SetStampedAsync(grain, "a", "1");
            wal.GrowTo(rig.Writer.NextOffset(0) - 1);

            // The tick records the bound, which holds the leaf, and its drive then pays it.
            await grain.OnCoverageLagTimerTickAsync(CancellationToken.None);
            Assert.Multiple(() =>
            {
                Assert.That(holds, Is.Not.Empty.And.All.EqualTo(BPlusLeafGrain.OwedCatchUpResidencyHold), "the recorded bound held the leaf resident");
                Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.GreaterThanOrEqualTo(foreign), "precondition: the tick's drive paid the debt");
            });

            holds.Clear();
            await grain.OnCoverageLagTimerTickAsync(CancellationToken.None);
            Assert.That(holds, Is.EqualTo(new[] { TimeSpan.Zero }), "a paid debt releases the residency");
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    [Test]
    public async Task An_owed_catch_up_hold_lapses_only_without_progress_and_renews_on_progress()
    {
        // #6166, 10M: the bound rises through a long seed while drives keep paying it, so a
        // cap counted from the first owe dropped converging leaves and their next read paid.
        var grain = CreateGrain(options: new LatticeOptions { WalPartitions = 2 });
        var holds = new List<TimeSpan>();
        grain.DelayDeactivationForTest = holds.Add;
        grain.MaxOwedCatchUpResidencyForTest = TimeSpan.Zero;

        grain.NoteReportedBoundCatchUp(0, 2, 100);
        Assert.That(holds, Has.Count.EqualTo(1), "precondition: the recorded bound held the leaf");

        grain.HoldResidentWhileOwingCatchUp();
        Assert.That(holds, Has.Count.EqualTo(1), "a hold with no progress past its cap lapses");

        using (LatticeApplyOffsetContext.BeginScope(0, 10))
        {
            await ((ILeafProjection)grain).SetCheckpointOffsetAsync(10, CancellationToken.None);
        }

        grain.HoldResidentWhileOwingCatchUp();
        Assert.That(holds, Is.EqualTo(new[] { BPlusLeafGrain.OwedCatchUpResidencyHold, BPlusLeafGrain.OwedCatchUpResidencyHold }),
            "progress renews a lapsed hold");
    }

    [Test]
    [NonParallelizable]
    public async Task An_owed_catch_up_hold_does_not_lapse_across_a_drive_the_replay_gate_refused()
    {
        // #6166, 10M e8b0fa6e: through the seed the gate refused the drives that would have paid
        // owed catch-ups, 1,373 holds expired on that alone, and the first reads paid ~22 s each.
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        var held = 0;
        SemaphoreSlim? gate = null;
        try
        {
            var wal = new GrowingWal();
            wal.GrowTo(0);
            var (grain, _, _, _) = CreateLeafForCoverageRepair(
                persistedCheckpoint: 0,
                treeId: UniqueCoverageRepairTreeId("owed-hold-refused-drive"),
                maxConcurrentReplays: TimerAdmissionCeiling,
                replayCoordinator: wal.Coordinator);
            await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);
            var holds = new List<TimeSpan>();
            grain.DelayDeactivationForTest = holds.Add;
            grain.MaxOwedCatchUpResidencyForTest = TimeSpan.Zero;

            grain.NoteReportedBoundCatchUp(0, 1, 5);
            Assert.That(grain.TakeReportedBoundCatchUp(), Is.True, "precondition: the bound is owed");
            gate = BPlusLeafGrain.ReplayConcurrencyGateForTest!;
            held = HoldTimerShare(gate);
            await grain.DispatchTimerDriveAsync(1, "arm=reported-bound-catch-up");

            grain.HoldResidentWhileOwingCatchUp();
            var afterRefusal = holds.Count;
            grain.HoldResidentWhileOwingCatchUp();

            Assert.Multiple(() =>
            {
                Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.LessThan(5L), "precondition: the refused drive read nothing");
                Assert.That(afterRefusal, Is.EqualTo(2), "a refused drive is no evidence the leaf cannot progress: the hold is renewed");
                Assert.That(holds, Has.Count.EqualTo(2), "a tick with no denied drive and no progress still lapses the hold");
            });
        }
        finally
        {
            if (gate is not null)
            {
                ReleaseTimerShare(gate, held);
            }

            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    [Test]
    [NonParallelizable]
    public async Task A_catch_up_drive_refused_admission_is_owed_again()
    {
        // N1: a dispatched catch-up whose drive never ran its replay is re-armed, so the
        // bound is not lost to a refused or deferred drive. The note and the dispatch go
        // through their seams, so only the re-arm is under test.
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        var held = 0;
        SemaphoreSlim? gate = null;
        try
        {
            var wal = new GrowingWal();
            wal.GrowTo(0);
            var (grain, _, _, _) = CreateLeafForCoverageRepair(
                persistedCheckpoint: 0,
                treeId: UniqueCoverageRepairTreeId("reported-bound-catch-up-refused"),
                maxConcurrentReplays: TimerAdmissionCeiling,
                replayCoordinator: wal.Coordinator);
            await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);

            grain.NoteReportedBoundCatchUp(0, 1, 5);
            var owed = grain.TakeReportedBoundCatchUp();
            var owedTwice = grain.TakeReportedBoundCatchUp();
            gate = BPlusLeafGrain.ReplayConcurrencyGateForTest!;
            held = HoldTimerShare(gate);
            await grain.DispatchTimerDriveAsync(1, "arm=reported-bound-catch-up");

            Assert.Multiple(() =>
            {
                Assert.That(owed, Is.True, "precondition: the bound is owed");
                Assert.That(owedTwice, Is.False, "precondition: a dispatched bound is not owed again before its drive");
                Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.LessThan(5L), "precondition: the refused drive read nothing");
                Assert.That(grain.TakeReportedBoundCatchUp(), Is.True, "a bound whose drive was refused admission was not re-armed");
            });
        }
        finally
        {
            if (gate is not null)
            {
                ReleaseTimerShare(gate, held);
            }

            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    [Test]
    public async Task A_reported_bound_hold_reads_nothing_on_the_write_path()
    {
        var rig = PreArmRig();
        var grain = CreateGrain(liveAdvance: rig);
        await InitialiseOwnMarkerAsync(rig);
        var foreign = rig.Writer.ForeignAppend();
        rig.ReportedWatermark = foreign;
        await SetStampedAsync(grain, "a", "1");

        var held = !await grain.TryAdvanceLiveCheckpointAsync();

        Assert.Multiple(() =>
        {
            Assert.That(held, Is.True, "precondition: the reported bound holds the claimless advance");
            Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.LessThan(foreign), "the hold read past the record itself");
            Assert.That(grain.TakeReportedBoundCatchUp(), Is.True, "the hold owed no catch-up");
            Assert.That(grain.TakeReportedBoundCatchUp(), Is.False, "one bound owed its catch-up twice");
        });
    }

    [Test]
    public async Task A_split_capped_only_by_its_reported_bound_owes_the_donor_a_catch_up()
    {
        var (grain, _, _, _) = await PreArmSplitAsync(new WalSplitCut(Head: 42, ForeignHigh: -1, UnstampedWatermark: 35), frontier: 30);
        var owed = grain.TakeReportedBoundCatchUp();
        var again = grain.TakeReportedBoundCatchUp();

        Assert.Multiple(() =>
        {
            Assert.That(owed, Is.True, "a split capped only by the shared watermark owed its donor no catch-up");
            Assert.That(again, Is.False, "one bound owed its catch-up twice");
        });
    }

    [Test]
    public async Task A_split_capped_by_a_close_head_and_the_watermark_owes_no_catch_up()
    {
        // #5851, W4: a concrete close head alone may be caught up past, but here the shared
        // watermark holds too, and a hold by the watermark owes no catch-up.
        var (grain, _, _, _) = await PreArmSplitAsync(
            new WalSplitCut(Head: 42, ForeignHigh: -1, UnstampedWatermark: 35),
            frontier: 30,
            onState: (_, rig) => rig.ShardMarker = new Orleans.Lattice.BPlusTree.State.ShardHandOffState
            {
                Initialised = true,
                CompactedHeads = [41],
            });

        Assert.That(grain.TakeReportedBoundCatchUp(), Is.False, "a close head held with the shared watermark owed a catch-up read");
    }
}
