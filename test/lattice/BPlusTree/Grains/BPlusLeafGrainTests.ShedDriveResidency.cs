using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Epic #6907, the follow-up to item #6913: a leaf whose coverage-lag drive the estate load
/// gate defers is held resident until the drive runs or is no longer owed. The debt such a
/// drive owes lives only in the activation, so before this an idle leaf was collected with its
/// deferred drive unpaid and the read that next activated it replayed the whole debt on the
/// foreground path (E1, #6917: replay p50 9.5 s after a deferred drive, 5 ms after one that
/// ran). The hold shares the activation's one keep-alive with the owed catch-up's (#6166), so
/// ending either keeps the other, and lapses once it has stood for the maximum deferral.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>The coverage-lag tick's arm label for a never-checkpointed leaf's drive.</summary>
    private const string StarvedDriveArm = "arm=starved-drive";

    [TestCase(BPlusLeafGrain.StalledDriveArm)]
    [TestCase(BPlusLeafGrain.FastStalledDriveArm)]
    [TestCase(StarvedDriveArm)]
    [NonParallelizable]
    public async Task A_shed_drive_of_any_arm_holds_its_leaf_resident_until_the_drive_runs(string arm)
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var (grain, wal, shedding, holds) = await ShedHeldLeafAsync("shed-hold-runs");

            await grain.DispatchTimerDriveAsync(1, arm);
            var heldWhileDeferred = IsHeldResident(holds);
            await grain.DispatchTimerDriveAsync(1, arm);
            var holdsAfterSecondDeferral = holds.Count;

            shedding.Decision = EstateAdmissionDecision.Admit;
            await grain.DispatchTimerDriveAsync(1, arm);

            Assert.Multiple(() =>
            {
                Assert.That(shedding.Asks, Has.Count.EqualTo(3), "precondition: each opportunity asked the gate");
                Assert.That(heldWhileDeferred, Is.True,
                    "a leaf whose drive the gate deferred was left collectable, so its next read pays the deferred debt");
                Assert.That(holdsAfterSecondDeferral, Is.EqualTo(1), "a further deferral of the same drive took the hold again");
                Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(wal.NewestOffset), "precondition: the drive ran once shedding ended");
                Assert.That(holds, Is.EqualTo(new[] { BPlusLeafGrain.OwedCatchUpResidencyHold, TimeSpan.Zero }),
                    "a drive that ran left its leaf held resident");
            });
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    [Test]
    [NonParallelizable]
    public async Task A_shed_drive_hold_renews_on_each_tick_lapses_at_the_maximum_deferral_and_ends_when_the_overdue_drive_runs()
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var (grain, wal, shedding, holds) = await ShedHeldLeafAsync("shed-hold-overdue");
            await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.StalledDriveArm);

            await grain.OnCoverageLagTimerTickAsync(CancellationToken.None);
            var renewed = holds.ToArray();

            // The deferral outlives the maximum deferral - an overdue drive waiting for its
            // trickle token, say - but the hold stops renewing at it.
            grain.MaxShedDriveResidencyForTest = TimeSpan.Zero;
            await grain.OnCoverageLagTimerTickAsync(CancellationToken.None);
            await grain.OnCoverageLagTimerTickAsync(CancellationToken.None);
            var afterBound = holds.Count;
            var stampAfterBound = grain.CoverageLagDriveDeferredSinceForTest;

            shedding.Decision = EstateAdmissionDecision.Overdue;
            await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.StalledDriveArm);

            Assert.Multiple(() =>
            {
                Assert.That(renewed, Is.EqualTo(new[] { BPlusLeafGrain.OwedCatchUpResidencyHold, BPlusLeafGrain.OwedCatchUpResidencyHold }),
                    "the coverage-lag tick did not renew the hold of a drive still deferred");
                Assert.That(stampAfterBound, Is.EqualTo(shedding.FirstDeferredAt), "precondition: the deferral still stands");
                Assert.That(afterBound, Is.EqualTo(2), "a hold that had stood for the maximum deferral renewed, so its residency is unbounded");
                Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(wal.NewestOffset), "precondition: the overdue drive ran");
                Assert.That(shedding.Released, Is.EqualTo(new[] { 1L }), "precondition: the overdue drive returned its trickle tokens");
                Assert.That(holds, Is.EqualTo(new[] { BPlusLeafGrain.OwedCatchUpResidencyHold, BPlusLeafGrain.OwedCatchUpResidencyHold, TimeSpan.Zero }),
                    "the overdue drive ran and its leaf stayed held resident");
            });
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    [Test]
    [NonParallelizable]
    public async Task A_shed_drive_hold_ends_when_other_progress_makes_the_drive_moot()
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var (grain, wal, _, holds) = await ShedHeldLeafAsync("shed-hold-moot");
            await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.StalledDriveArm);

            // Another replay, not this drive, reads the leaf to the head: the stall is gone.
            using (LatticeApplyOffsetContext.BeginScope(0, wal.NewestOffset))
            {
                await ((ILeafProjection)grain).SetCheckpointOffsetAsync(wal.NewestOffset, CancellationToken.None);
            }

            var stalled = await grain.IsCheckpointStalledBehindLiveDataAsync(1, CancellationToken.None);

            Assert.Multiple(() =>
            {
                Assert.That(stalled, Is.False, "precondition: the stall check saw the checkpoint moved by a replay");
                Assert.That(grain.CoverageLagDriveDeferredSinceForTest, Is.Null, "precondition: the drive is no longer owed");
                Assert.That(holds, Is.EqualTo(new[] { BPlusLeafGrain.OwedCatchUpResidencyHold, TimeSpan.Zero }),
                    "a leaf whose deferred drive is no longer owed stayed held resident");
            });
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    [Test]
    [NonParallelizable]
    public async Task Ending_the_owed_catch_up_hold_keeps_a_shed_drive_hold_and_the_reverse()
    {
        // The runtime keeps one keep-alive per activation and a zero span clears it whoever
        // set it, so each hold's ending must leave the other's standing.
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            // The catch-up's hold ends while the stall drive's deferral stands.
            var (first, _, firstGate, firstHolds) = await ShedHeldLeafAsync("shed-hold-catch-up-ends-first");
            first.NoteReportedBoundCatchUp(0, 1, 5);
            await first.DispatchTimerDriveAsync(1, BPlusLeafGrain.StalledDriveArm);
            using (LatticeApplyOffsetContext.BeginScope(0, 5))
            {
                await ((ILeafProjection)first).SetCheckpointOffsetAsync(5, CancellationToken.None);
            }

            first.HoldResidentWhileOwingCatchUp();
            var shedHeldAfterCatchUpEnded = IsHeldResident(firstHolds);
            var shedStamp = first.CoverageLagDriveDeferredSinceForTest;
            var firstCheckpoint = first.GetCurrentCheckpointForPartition(0);

            // The shed drive's hold ends while the catch-up's still stands.
            var (second, _, secondGate, secondHolds) = await ShedHeldLeafAsync("shed-hold-shed-ends-first");
            second.NoteReportedBoundCatchUp(0, 1, 5);
            Assert.That(second.TakeReportedBoundCatchUp(), Is.True, "precondition: the bound is owed");
            await second.DispatchTimerDriveAsync(1, BPlusLeafGrain.ReportedBoundCatchUpArm);
            secondGate.Decision = EstateAdmissionDecision.Admit;
            Assert.That(second.TakeReportedBoundCatchUp(), Is.True, "precondition: the deferred catch-up is owed again");
            await second.DispatchTimerDriveAsync(1, BPlusLeafGrain.ReportedBoundCatchUpArm);
            var catchUpHeldAfterShedEnded = IsHeldResident(secondHolds);
            var shedStampAfterRun = second.CoverageLagDriveDeferredSinceForTest;
            second.HoldResidentWhileOwingCatchUp();

            Assert.Multiple(() =>
            {
                Assert.That(shedStamp, Is.EqualTo(firstGate.FirstDeferredAt), "precondition: the stall drive is still deferred");
                Assert.That(firstCheckpoint, Is.EqualTo(5L), "precondition: another replay paid the catch-up, ending its hold");
                Assert.That(shedHeldAfterCatchUpEnded, Is.True,
                    "ending the owed catch-up's hold cleared the keep-alive a deferred drive still holds");
                Assert.That(shedStampAfterRun, Is.Null, "precondition: the catch-up drive ran and ended its deferral");
                Assert.That(second.GetCurrentCheckpointForPartition(0), Is.EqualTo(5L), "precondition: the catch-up drive paid the catch-up");
                Assert.That(catchUpHeldAfterShedEnded, Is.True,
                    "ending a shed drive's hold cleared the keep-alive the owed catch-up still holds");
                Assert.That(secondHolds[^1], Is.EqualTo(TimeSpan.Zero), "with neither hold standing the leaf stayed held");
            });
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    [TestCase(true)]
    [TestCase(false)]
    [NonParallelizable]
    public async Task With_shedding_disabled_or_no_gate_a_leaf_is_held_only_by_its_owed_catch_up(bool gateRegistered)
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var (grain, _, shedding, holds) = await ShedHeldLeafAsync("shed-hold-disabled");
            shedding.IsEnabled = false;
            grain.UseEstateLoadSheddingForTest(gateRegistered ? shedding : null);

            await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.StalledDriveArm);
            await grain.OnCoverageLagTimerTickAsync(CancellationToken.None);
            var afterStallDrive = holds.ToArray();

            grain.NoteReportedBoundCatchUp(0, 1, grain.GetCurrentCheckpointForPartition(0) + 1);
            grain.HoldResidentWhileOwingCatchUp();

            Assert.Multiple(() =>
            {
                Assert.That(shedding.Asks, Is.Empty, "precondition: a disabled or absent gate is never asked");
                Assert.That(afterStallDrive, Is.Empty, "with shedding disabled a drive or a tick took a residency hold");
                Assert.That(holds, Is.EqualTo(new[] { BPlusLeafGrain.OwedCatchUpResidencyHold, BPlusLeafGrain.OwedCatchUpResidencyHold }),
                    "with shedding disabled the owed catch-up's hold must be exactly what it was before");
            });
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    /// <summary>
    /// Whether the activation is held resident after the keep-alive requests in
    /// <paramref name="holds"/>: the runtime keeps one deadline per activation, set by the
    /// last request, and a zero span clears it.
    /// </summary>
    private static bool IsHeldResident(List<TimeSpan> holds) => holds.Count > 0 && holds[^1] > TimeSpan.Zero;

    /// <summary>
    /// A leaf checkpointed at 0 on a 20-entry WAL, so a stall drive owes a read to the head,
    /// with its stall baseline taken, its keep-alive requests recorded, and a gate that defers
    /// every drive.
    /// </summary>
    private async Task<(BPlusLeafGrain Grain, GrowingWal Wal, SheddingGate Shedding, List<TimeSpan> Holds)> ShedHeldLeafAsync(string name)
    {
        var wal = new GrowingWal();
        wal.GrowTo(0);
        var (grain, _, _, _) = CreateLeafForCoverageRepair(
            persistedCheckpoint: 0,
            treeId: UniqueCoverageRepairTreeId(name),
            maxConcurrentReplays: TimerAdmissionCeiling,
            replayCoordinator: wal.Coordinator);
        await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);
        using (LatticeApplyOffsetContext.BeginScope(0, 0))
        {
            await ((ILeafProjection)grain).SetCheckpointOffsetAsync(0, CancellationToken.None);
        }

        wal.GrowTo(20);
        await grain.IsCheckpointStalledBehindLiveDataAsync(1, CancellationToken.None);
        var holds = new List<TimeSpan>();
        grain.DelayDeactivationForTest = holds.Add;
        var shedding = new SheddingGate();
        grain.UseEstateLoadSheddingForTest(shedding);
        return (grain, wal, shedding, holds);
    }
}
