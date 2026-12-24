using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Epic #6907, item #6913: the coverage-lag timer's drives yield to estate load shedding
/// exactly as they yield to queued replays (#5851, BH3). A drive whose storage sheds takes
/// no replay permit and makes no storage call, stays owed (N1) and resident, and is
/// offered again on the next stall check; one deferred for the maximum deferral runs; and
/// the deactivation persist, coverage capture and pin publish never ask the gate.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    [NonParallelizable]
    public async Task A_shed_catch_up_drive_takes_no_permit_makes_no_storage_call_and_stays_owed_and_resident()
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var wal = new GrowingWal();
            wal.GrowTo(0);
            var (grain, state, snapshot, _) = CreateLeafForCoverageRepair(
                persistedCheckpoint: 0,
                treeId: UniqueCoverageRepairTreeId("shed-catch-up"),
                maxConcurrentReplays: TimerAdmissionCeiling,
                replayCoordinator: wal.Coordinator);
            await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);
            wal.GrowTo(20);
            var holds = new List<TimeSpan>();
            grain.DelayDeactivationForTest = holds.Add;
            grain.MaxOwedCatchUpResidencyForTest = TimeSpan.Zero;
            var shedding = new SheddingGate();
            grain.UseEstateLoadSheddingForTest(shedding);

            grain.NoteReportedBoundCatchUp(0, 1, 5);
            Assert.That(grain.TakeReportedBoundCatchUp(), Is.True, "precondition: the bound is owed");
            var permits = BPlusLeafGrain.ReplayConcurrencyGateForTest!.CurrentCount;
            var writes = state.WriteCount;
            var checkpoint = grain.GetCurrentCheckpointForPartition(0);
            wal.Coordinator.ClearReceivedCalls();
            snapshot.ClearReceivedCalls();

            await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.ReportedBoundCatchUpArm);

            grain.HoldResidentWhileOwingCatchUp();
            var afterDeferral = holds.Count;
            grain.HoldResidentWhileOwingCatchUp();

            Assert.Multiple(() =>
            {
                Assert.That(shedding.Asks.Select(a => a.Kind), Is.EqualTo(new[] { EstateWorkKind.CoverageLagDrive }),
                    "the drive did not ask the gate, once, as a coverage-lag drive");
                Assert.That(BPlusLeafGrain.ReplayConcurrencyGateForTest!.CurrentCount, Is.EqualTo(permits), "a deferred drive took a replay permit");
                Assert.That(wal.Coordinator.ReceivedCalls(), Is.Empty, "a deferred drive called the WAL");
                Assert.That(snapshot.ReceivedCalls(), Is.Empty, "a deferred drive called snapshot storage");
                Assert.That(state.WriteCount, Is.EqualTo(writes), "a deferred drive wrote grain state");
                Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(checkpoint), "a deferred drive moved the checkpoint");
                Assert.That(grain.TakeReportedBoundCatchUp(), Is.True, "N1: a catch-up whose drive was deferred was not re-armed");

                // The catch-up's hold, the deferral's own hold (#6913), then the catch-up's
                // renewal across the drive the gate deferred.
                Assert.That(afterDeferral, Is.EqualTo(3), "the residency hold lapsed across a drive the gate deferred");
                Assert.That(holds, Has.Count.EqualTo(3), "a tick with no denied drive and no progress still lapses the catch-up's hold");
            });
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    [Test]
    [NonParallelizable]
    public async Task A_shed_stall_drive_reads_nothing_and_runs_on_the_first_tick_after_shedding_ends()
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var (grain, wal, rig, _) = await HeadDriveLeafAsync("shed-stall-drive");
            var shedding = new SheddingGate();
            grain.UseEstateLoadSheddingForTest(shedding);

            var drivenWhileShedding = false;
            for (var tick = 0; tick < 8 && shedding.Asks.Count == 0; tick++)
            {
                drivenWhileShedding |= await HeadDriveTickAsync(grain, wal, rig, tick, foreign: 3);
            }

            // The deferral left the stall count one short, so the very next tick drives it.
            shedding.Decision = EstateAdmissionDecision.Admit;
            var drivenAfter = await HeadDriveTickAsync(grain, wal, rig, 8, foreign: 3);

            Assert.Multiple(() =>
            {
                Assert.That(shedding.Asks, Has.Count.EqualTo(2), "precondition: the stall arm offered one drive while shedding and one after");
                Assert.That(drivenWhileShedding, Is.False, "a stall drive read the WAL while its storage shed");
                Assert.That(drivenAfter, Is.True, "a stall drive the gate deferred was not offered on the next tick");
                Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(wal.NewestOffset), "the drive after shedding did not read to the head");
            });
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    [Test]
    [NonParallelizable]
    public async Task A_shed_fast_stall_drive_leaves_its_evidence_for_the_next_fast_tick()
    {
        var (grain, wal, treeId) = await FrozenEmptyLeafForFastCheckAsync("shed-fast-stall");
        try
        {
            grain.SetInterleavedTimerDrivePendingForTest(false);
            var shedding = new SheddingGate();
            grain.UseEstateLoadSheddingForTest(shedding);
            WalCommitLogWriter.RecordAppend(treeId, 0, 5, DateTime.UtcNow.Ticks);

            var offered = await FastTicksAsync(grain, treeId, TicksToReachStalledDrive);
            var offeredAgain = await FastTicksAsync(grain, treeId, 1);

            Assert.Multiple(() =>
            {
                Assert.That(offered, Is.EqualTo(1), "precondition: the local evidence offered a fast drive");
                Assert.That(offeredAgain, Is.EqualTo(1),
                    "a fast drive the gate deferred spent its evidence or reset its stall count, so the next fast tick did not offer it");
                Assert.That(shedding.Asks, Has.Count.EqualTo(2), "each offered fast drive asked the gate once");
                Assert.That(ReadTheWal(wal), Is.False, "a fast drive read the WAL while its storage shed");
            });
        }
        finally
        {
            WalCommitLogWriter._walAppendTimes.TryRemove(treeId, out _);
        }
    }

    /// <summary>
    /// The snapshot capture a drive ends in links a division whose report was lost. The failed
    /// appends that lose a report also make the storage shed (issue #7072).
    /// </summary>
    [Test]
    public async Task A_shed_drive_still_links_a_division_whose_report_was_lost()
    {
        var (grain, state, _, _) = CreateLeafForCoverageRepair(
            persistedCheckpoint: 0, treeId: UniqueCoverageRepairTreeId("shed-link"));
        await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);
        state.State.UnlinkedSplitSiblingId = GrainId.Create("leaf", Guid.NewGuid().ToString("N"));
        state.State.UnlinkedSplitKey = "m";
        var shedding = new SheddingGate();
        grain.UseEstateLoadSheddingForTest(shedding);

        await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.StalledDriveArm);

        Assert.That(shedding.Asks, Has.Count.EqualTo(1), "precondition: the drive was offered, and deferred");
        Assert.That(state.State.UnlinkedSplitSiblingId, Is.Null, "the shard root has linked the division");
    }

    [Test]
    [NonParallelizable]
    public async Task A_shed_starved_drive_reads_nothing_and_runs_once_shedding_ends()
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var wal = new GrowingWal();
            var (grain, _, _, _) = CreateLeafForCoverageRepair(
                persistedCheckpoint: -1L,
                treeId: UniqueCoverageRepairTreeId("shed-starved"),
                maxConcurrentReplays: TimerAdmissionCeiling,
                replayCoordinator: wal.Coordinator);
            await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);
            SeedRow(grain);
            wal.GrowTo(3);
            var shedding = new SheddingGate();
            grain.UseEstateLoadSheddingForTest(shedding);
            wal.Coordinator.ClearReceivedCalls();

            await grain.OnCoverageLagTimerTickAsync(CancellationToken.None);
            var readWhileShedding = ReadTheWal(wal);
            var checkpointWhileShedding = grain.GetCurrentCheckpointForPartition(0);

            shedding.Decision = EstateAdmissionDecision.Admit;
            await grain.OnCoverageLagTimerTickAsync(CancellationToken.None);

            Assert.Multiple(() =>
            {
                Assert.That(shedding.Asks, Has.Count.EqualTo(2), "precondition: each tick offered the starved drive");
                Assert.That(readWhileShedding, Is.False, "a starved drive read the WAL while its storage shed");
                Assert.That(checkpointWhileShedding, Is.LessThan(0L), "a starved drive moved the checkpoint while its storage shed");
                Assert.That(ReadTheWal(wal), Is.True, "the starved drive did not run once shedding ended");
            });
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    [Test]
    public async Task A_drive_names_the_wal_accounts_it_would_read_and_the_grain_state_account()
    {
        var treeId = UniqueCoverageRepairTreeId("shed-targets");
        var (grain, _, _, _) = CreateLeafForCoverageRepair(persistedCheckpoint: 0, walPartitions: 3, treeId: treeId);
        await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);
        var shedding = new SheddingGate();
        grain.UseEstateLoadSheddingForTest(
            shedding, await PlacedStorageTargetsAsync(treeId, (0, "shed-a"), (1, "shed-b"), (2, "shed-a")));

        grain.NoteReportedBoundCatchUp(1, 3, 5);
        await grain.DispatchTimerDriveAsync(3, BPlusLeafGrain.ReportedBoundCatchUpArm);
        await grain.DispatchTimerDriveAsync(3, BPlusLeafGrain.StalledDriveArm, cutFirst: true);

        var a = StorageTargetKey.ForWalProvider("shed-a");
        var b = StorageTargetKey.ForWalProvider("shed-b");
        var grainState = StorageTargetKey.ForGrainStorage(LatticeOptions.StorageProviderName);
        Assert.Multiple(() =>
        {
            Assert.That(shedding.Asks, Has.Count.EqualTo(2), "precondition: each drive asked the gate");
            Assert.That(shedding.Asks[0].Targets, Is.EquivalentTo(new[] { b, grainState }),
                "a capped catch-up must name only the accounts of the partitions it owes a read (#5941), and grain state");
            Assert.That(shedding.Asks[1].Targets, Is.EquivalentTo(new[] { a, b, grainState }),
                "a stall drive must name every partition's account once, and grain state");
        });
    }

    [Test]
    [NonParallelizable]
    public async Task An_overdue_drive_runs_returns_its_trickle_tokens_and_ends_its_deferral()
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var (grain, shedding) = await SheddingCatchUpLeafAsync("shed-overdue");

            Assert.That(grain.TakeReportedBoundCatchUp(), Is.True, "precondition: the bound is owed");
            await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.ReportedBoundCatchUpArm);
            Assert.That(grain.TakeReportedBoundCatchUp(), Is.True, "precondition: the deferred catch-up is owed again");
            await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.ReportedBoundCatchUpArm);
            var deferredSince = grain.CoverageLagDriveDeferredSinceForTest;

            shedding.Decision = EstateAdmissionDecision.Overdue;
            Assert.That(grain.TakeReportedBoundCatchUp(), Is.True, "precondition: the deferred catch-up is owed again");
            await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.ReportedBoundCatchUpArm);

            Assert.Multiple(() =>
            {
                Assert.That(shedding.Asks.Select(ask => ask.DeferredSince),
                    Is.EqualTo(new DateTimeOffset?[] { null, shedding.FirstDeferredAt, shedding.FirstDeferredAt }),
                    "every opportunity after the first deferral must carry that deferral's stamp, or the drive is never overdue");
                Assert.That(deferredSince, Is.EqualTo(shedding.FirstDeferredAt), "precondition: the deferral was stamped");
                Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(5L), "an overdue drive did not run");
                Assert.That(shedding.Released, Is.EqualTo(new[] { 1L }), "the overdue drive did not return its trickle tokens");
                Assert.That(grain.CoverageLagDriveDeferredSinceForTest, Is.Null, "a drive that ran kept its deferral age");
                Assert.That(grain.TakeReportedBoundCatchUp(), Is.False, "the overdue drive's catch-up stayed owed");
            });
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    [Test]
    [NonParallelizable]
    public async Task An_overdue_drive_the_replay_gate_refuses_keeps_its_deferral_age()
    {
        // C3's GC share still binds an overdue drive; a refusal there is contention, not
        // progress, so it must not restart the deferral the next opportunity is aged by.
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        var held = 0;
        SemaphoreSlim? gate = null;
        try
        {
            var (grain, shedding) = await SheddingCatchUpLeafAsync("shed-overdue-refused");
            Assert.That(grain.TakeReportedBoundCatchUp(), Is.True, "precondition: the bound is owed");
            await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.ReportedBoundCatchUpArm);

            shedding.Decision = EstateAdmissionDecision.Overdue;
            gate = BPlusLeafGrain.ReplayConcurrencyGateForTest!;
            held = HoldTimerShare(gate);
            Assert.That(grain.TakeReportedBoundCatchUp(), Is.True, "precondition: the deferred catch-up is owed again");
            await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.ReportedBoundCatchUpArm);

            Assert.Multiple(() =>
            {
                Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.LessThan(5L), "precondition: the replay gate refused the overdue drive");
                Assert.That(shedding.Released, Is.EqualTo(new[] { 1L }), "a refused overdue drive kept its trickle tokens");
                Assert.That(grain.CoverageLagDriveDeferredSinceForTest, Is.EqualTo(shedding.FirstDeferredAt),
                    "a drive the replay gate refused restarted its deferral age");
                Assert.That(grain.TakeReportedBoundCatchUp(), Is.True, "N1: the refused catch-up was not re-armed");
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
    public async Task A_deferral_whose_drive_other_progress_made_moot_is_not_carried_into_the_next_episode()
    {
        // A stale stamp is the oldest on its targets, so carried into a later episode it is
        // overdue at once and takes the trickle token ahead of work that genuinely is.
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        var held = 0;
        SemaphoreSlim? gate = null;
        try
        {
            var wal = new GrowingWal();
            wal.GrowTo(0);
            var (grain, _, _, _) = CreateLeafForCoverageRepair(
                persistedCheckpoint: 0,
                treeId: UniqueCoverageRepairTreeId("shed-stamp-moot"),
                maxConcurrentReplays: TimerAdmissionCeiling,
                replayCoordinator: wal.Coordinator);
            await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);
            using (LatticeApplyOffsetContext.BeginScope(0, 0))
            {
                await ((ILeafProjection)grain).SetCheckpointOffsetAsync(0, CancellationToken.None);
            }

            wal.GrowTo(20);
            await grain.IsCheckpointStalledBehindLiveDataAsync(1, CancellationToken.None);
            var shedding = new SheddingGate();
            grain.UseEstateLoadSheddingForTest(shedding);

            await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.StalledDriveArm);
            shedding.Decision = EstateAdmissionDecision.Admit;
            gate = BPlusLeafGrain.ReplayConcurrencyGateForTest!;
            held = HoldTimerShare(gate);
            await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.StalledDriveArm);
            var stampAfterRefusal = grain.CoverageLagDriveDeferredSinceForTest;
            ReleaseTimerShare(gate, held);
            held = 0;

            // Another replay, not this drive, reads the leaf to the head: the stall is gone.
            using (LatticeApplyOffsetContext.BeginScope(0, 20))
            {
                await ((ILeafProjection)grain).SetCheckpointOffsetAsync(20, CancellationToken.None);
            }

            var stalled = await grain.IsCheckpointStalledBehindLiveDataAsync(1, CancellationToken.None);
            var stampAfterProgress = grain.CoverageLagDriveDeferredSinceForTest;

            // A later episode, past the refusal's backoff: the first deferral is stamped afresh.
            shedding.Decision = EstateAdmissionDecision.Defer;
            var asked = shedding.Asks.Count;
            for (var opportunity = 0; opportunity < 8 && shedding.Asks.Count == asked; opportunity++)
            {
                await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.StalledDriveArm);
            }

            Assert.Multiple(() =>
            {
                Assert.That(stampAfterRefusal, Is.EqualTo(shedding.FirstDeferredAt), "precondition: the drive the replay gate refused kept its deferral");
                Assert.That(stalled, Is.False, "precondition: the stall check saw the checkpoint moved by a replay");
                Assert.That(stampAfterProgress, Is.Null, "the deferral outlived the drive it stamped");
                Assert.That(shedding.Asks, Has.Count.GreaterThan(asked), "precondition: a later opportunity asked the gate");
                Assert.That(shedding.Asks[^1].DeferredSince, Is.Null,
                    "the next episode's first deferral presented the stale stamp, so it would be overdue at once");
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
    public async Task Progress_keeps_a_deferral_while_its_catch_up_read_is_still_owed()
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var (grain, shedding) = await SheddingCatchUpLeafAsync("shed-stamp-owed");
            await grain.IsCheckpointStalledBehindLiveDataAsync(1, CancellationToken.None);
            Assert.That(grain.TakeReportedBoundCatchUp(), Is.True, "precondition: the bound is owed");
            await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.ReportedBoundCatchUpArm);

            using (LatticeApplyOffsetContext.BeginScope(0, 3))
            {
                await ((ILeafProjection)grain).SetCheckpointOffsetAsync(3, CancellationToken.None);
            }

            await grain.IsCheckpointStalledBehindLiveDataAsync(1, CancellationToken.None);
            var belowTheBound = grain.CoverageLagDriveDeferredSinceForTest;

            using (LatticeApplyOffsetContext.BeginScope(0, 5))
            {
                await ((ILeafProjection)grain).SetCheckpointOffsetAsync(5, CancellationToken.None);
            }

            await grain.IsCheckpointStalledBehindLiveDataAsync(1, CancellationToken.None);

            Assert.Multiple(() =>
            {
                Assert.That(belowTheBound, Is.EqualTo(shedding.FirstDeferredAt),
                    "progress short of the catch-up bound forgot the deferral of a drive still owed");
                Assert.That(grain.CoverageLagDriveDeferredSinceForTest, Is.Null,
                    "progress past the catch-up bound left the deferral of a drive no longer owed");
            });
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    [Test]
    public async Task Deactivation_captures_persists_and_publishes_its_pin_while_coverage_lag_drives_shed()
    {
        var wal = new GrowingWal();
        wal.GrowTo(3);
        var leaf = CreateFinalAdvanceLeaf(wal.Coordinator, digestCoalescingWindowMs: 0);
        await ActivateAsync(leaf.Grain);
        var shedding = new SheddingGate();
        leaf.Grain.UseEstateLoadSheddingForTest(shedding);

        await leaf.Grain.OnCoverageLagTimerTickAsync(CancellationToken.None);
        var coveredWhileShedding = leaf.Grain.DurableSnapshotCoverageForPartition(0);
        await leaf.Grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.StalledDriveArm, cutFirst: true);
        Assert.That(leaf.State.State.ProjectionCheckpointOffset, Is.Zero, "precondition: the advance to 3 is still pending");

        leaf.Published.Clear();
        await DeactivateFinalAdvanceLeafAsync(leaf, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(coveredWhileShedding, Is.EqualTo(3L), "the tick's bank step did not capture coverage while shedding");
            Assert.That(shedding.Asks, Has.Count.EqualTo(1), "only the timer drive may ask the gate; the tick's bank step or the deactivation asked it");
            Assert.That(leaf.State.State.ProjectionCheckpointOffset, Is.EqualTo(3L), "the deactivation did not persist the final advance while shedding");
            Assert.That(leaf.Batched.Select(p => p.PublishedOffset), Does.Contain(3L), "the deactivation did not publish the final advance's pin while shedding");
        });
    }

    [Test]
    public async Task A_coverage_lag_drive_resolves_its_gate_and_targets_from_the_activation_services()
    {
        var shedding = new SheddingGate();
        var factory = Substitute.For<IGrainFactory>();
        var optionsResolver = TestOptionsResolver.Create(factory: factory);
        var services = new ServiceCollection()
            .AddSingleton<IEstateLoadGate>(shedding)
            .AddSingleton(sp => new StorageTargetResolver(optionsResolver, sp))
            .BuildServiceProvider();
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("leaf", Guid.NewGuid().ToString("N")));
        context.ActivationServices.Returns(services);
        var state = new FakePersistentState<LeafNodeState>();
        state.State.TreeId = UniqueCoverageRepairTreeId("shed-services");
        var grain = new BPlusLeafGrain(
            context, state, factory, optionsResolver, TestMutationObservers.NoObservers(), TestOriginClusterIdResolver.Default());

        await grain.DispatchTimerDriveAsync(1, BPlusLeafGrain.StalledDriveArm, cutFirst: true);

        Assert.Multiple(() =>
        {
            Assert.That(shedding.Asks, Has.Count.EqualTo(1), "the drive did not find the gate registered in its activation services");
            Assert.That(shedding.Asks[0].Targets, Is.EqualTo(new[] { StorageTargetKey.ForGrainStorage(LatticeOptions.StorageProviderName) }),
                "with no placement pin read on this silo a drive names only the grain-state account");
        });
    }

    [Test]
    public async Task Admitting_a_coverage_lag_drive_allocates_nothing_while_its_targets_are_normal()
    {
        var treeId = UniqueCoverageRepairTreeId("shed-allocation");
        var (grain, _, _, _) = CreateLeafForCoverageRepair(persistedCheckpoint: 0, walPartitions: 4, treeId: treeId);
        var targets = await PlacedStorageTargetsAsync(treeId, (0, "alloc-a"), (1, "alloc-b"), (2, "alloc-a"), (3, "alloc-b"));
        using var idle = new EstateLoadGovernor(new LatticeOptions(), NullLogger<EstateLoadGovernor>.Instance, TimeProvider.System);
        using var busy = new EstateLoadGovernor(new LatticeOptions(), NullLogger<EstateLoadGovernor>.Instance, TimeProvider.System);
        busy.ReportTrip(StorageTargetKey.ForWalProvider("alloc-elsewhere"), EstateLoadCause.Throttle, null);

        long Growth(IEstateLoadGate gate)
        {
            grain.UseEstateLoadSheddingForTest(gate, targets);
            return AllocationProbe.Growth(
                _ => grain,
                (leaf, size) =>
                {
                    for (var i = 0; i < size; i++)
                    {
                        AllocationProbe.ScalarSink += leaf.TryAdmitCoverageLagDrive(4, BPlusLeafGrain.StalledDriveArm, out var admission) ? 1 : 0;
                        admission.Dispose();
                    }
                },
                smallSize: 100,
                largeSize: 10_000);
        }

        Assert.Multiple(() =>
        {
            Assert.That(Growth(idle), Is.Zero, "nothing shedding: the timer path's admission must allocate nothing");
            Assert.That(Growth(busy), Is.Zero, "another account shedding: still no allocation on an admitted drive");
        });
    }

    /// <summary>A leaf owing a catch-up read to offset 5 on a 20-entry WAL, behind a deferring gate.</summary>
    private async Task<(BPlusLeafGrain Grain, SheddingGate Shedding)> SheddingCatchUpLeafAsync(string name)
    {
        var wal = new GrowingWal();
        wal.GrowTo(0);
        var (grain, _, _, _) = CreateLeafForCoverageRepair(
            persistedCheckpoint: 0,
            treeId: UniqueCoverageRepairTreeId(name),
            maxConcurrentReplays: TimerAdmissionCeiling,
            replayCoordinator: wal.Coordinator);
        await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);
        wal.GrowTo(20);
        var shedding = new SheddingGate();
        grain.UseEstateLoadSheddingForTest(shedding);
        grain.NoteReportedBoundCatchUp(0, 1, 5);
        return (grain, shedding);
    }

    /// <summary>
    /// A storage target resolver that has read <paramref name="placement"/> for
    /// <paramref name="treeId"/>. No provider is registered for any key, so each partition
    /// resolves to its catalog key's <c>wal:</c> target.
    /// </summary>
    private static async Task<StorageTargetResolver> PlacedStorageTargetsAsync(string treeId, params (int Partition, string Key)[] placement)
    {
        var registry = Substitute.For<ILatticeRegistry>();
        registry.GetWalPlacementAsync(treeId)
            .Returns(Task.FromResult(WalPlacementPin.Create().WithPartitions(placement.Select(p => (p.Partition, p.Key)), newVersion: 1)));
        var factory = Substitute.For<IGrainFactory>();
        factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);
        var monitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        monitor.Get(Arg.Any<string>()).Returns(new LatticeOptions());
        var options = new LatticeOptionsResolver(
            factory, monitor, logger: null, walProviderCatalog: Substitute.For<IWalStorageProviderCatalog>());
        await options.GetWalPlacementSnapshotAsync(treeId);
        return new StorageTargetResolver(options, new ServiceCollection().BuildServiceProvider());
    }

    /// <summary>
    /// A fake <see cref="IEstateLoadGate"/> that answers every admission with
    /// <see cref="Decision"/>, records each ask, and records the tickets an overdue
    /// admission returns. Hand-written because a span parameter cannot be substituted.
    /// </summary>
    private sealed class SheddingGate : IEstateLoadGate
    {
        private long _lastTicket;

        /// <summary>The decision every admission gets; <see cref="EstateAdmissionDecision.Defer"/> to begin with.</summary>
        public EstateAdmissionDecision Decision { get; set; } = EstateAdmissionDecision.Defer;

        /// <summary>The stamp the first deferral of an unstamped item is given.</summary>
        public DateTimeOffset FirstDeferredAt { get; } = new(2026, 12, 21, 12, 0, 0, TimeSpan.Zero);

        /// <summary>Every admission asked for, in order.</summary>
        public List<(EstateWorkKind Kind, StorageTargetKey[] Targets, DateTimeOffset? DeferredSince)> Asks { get; } = [];

        /// <summary>Every ticket returned through <see cref="ReleaseTrickleTokens"/>, in order.</summary>
        public List<long> Released { get; } = [];

        public bool IsEnabled { get; set; } = true;

        public bool IsAnyTargetShedding => Decision != EstateAdmissionDecision.Admit;

        public EstateLoadState GetState(StorageTargetKey target) =>
            IsAnyTargetShedding ? EstateLoadState.Shedding : EstateLoadState.Normal;

        public EstateAdmission TryAdmit(EstateWorkKind kind, StorageTargetKey target, DateTimeOffset? deferredSince) =>
            TryAdmit(kind, new ReadOnlySpan<StorageTargetKey>(in target), deferredSince);

        public EstateAdmission TryAdmit(EstateWorkKind kind, ReadOnlySpan<StorageTargetKey> targets, DateTimeOffset? deferredSince)
        {
            Asks.Add((kind, targets.ToArray(), deferredSince));
            return Decision switch
            {
                EstateAdmissionDecision.Defer => EstateAdmission.Defer(deferredSince ?? FirstDeferredAt),
                EstateAdmissionDecision.Overdue => EstateAdmission.Overdue(deferredSince ?? FirstDeferredAt, this, ++_lastTicket),
                _ => EstateAdmission.Admit(deferredSince),
            };
        }

        public void ReleaseTrickleTokens(long ticket) => Released.Add(ticket);
    }
}
