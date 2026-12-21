using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6914 (epic #6907): a leaf publishes its silo's estate load gate when it
/// resolves the replay gate, so its starvation drives and the WAL GC scheduler's
/// fan-out are held to the one-slot GC share while a storage target sheds.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    [NonParallelizable]
    public async Task DriveStarvedCheckpointAsync_while_shedding_is_admitted_only_into_an_empty_gc_share()
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        var wal = new GrowingWal();
        var (grain, state, _, _) = CreateGrainWithMaterialiser(
            wal.Coordinator,
            treeId: UniqueStarvationDriveTree(),
            persistedCheckpoint: -1,
            starvationDriveBudget: TimeSpan.FromSeconds(10),
            maxConcurrentReplays: 6);
        UseEstateLoadGate(grain, SheddingEstateLoadGate());
        try
        {
            await ActivateAsync(grain);
            wal.GrowTo(3);
            var gate = BPlusLeafGrain.ReplayConcurrencyGateForTest!;
            Assert.That(BPlusLeafGrain.SweepStarvationShare, Is.EqualTo(1),
                "the activation published the silo's shedding gate, so the scheduler's fan-out is one touch");

            Assert.That(BPlusLeafGrain.TryAcquireStarvationReplayPermit(gate, BPlusLeafGrain.StarvationDriveOrigin.WalGcSweep), Is.True,
                "precondition: another sweep drive holds the one slot");
            try
            {
                var verdict = await grain.DriveStarvedCheckpointAsync();
                Assert.Multiple(() =>
                {
                    Assert.That(verdict, Is.EqualTo(LeafStarvationDriveOutcome.AdmissionRefused),
                        "while shedding the share is one slot, and it is held");
                    Assert.That(gate.CurrentCount, Is.EqualTo(5), "five permits were free: the refusal is the cap, not a full gate");
                    Assert.That(state.State.ProjectionCheckpointOffset, Is.EqualTo(-1));
                });
            }
            finally
            {
                BPlusLeafGrain.ReleaseStarvationReplayPermit(gate);
            }

            await grain.DriveStarvedCheckpointAsync();
            Assert.Multiple(() =>
            {
                Assert.That(state.State.ProjectionCheckpointOffset, Is.EqualTo(3), "an empty share admits the drive");
                Assert.That(gate.CurrentCount, Is.EqualTo(6), "every permit must come back");
            });
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    [Test]
    [NonParallelizable]
    public async Task CutAdvance_a_timer_cut_drive_is_held_to_the_one_slot_share_while_shedding()
    {
        // A six-permit gate gives the timer two slots of its three-slot share; while a
        // target sheds the share is one slot, so one cut drive in flight fills it.
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        BPlusLeafGrain.SeedReplayAdmissionStateForTest(ceiling: 6, queued: 0);
        var estate = SheddingEstateLoadGate();
        estate.IsAnyTargetShedding.Returns(false);
        BPlusLeafGrain.SeedEstateLoadGateForTest(estate);
        var (grain, rig) = await IdleCutLeafAsync(new WalSplitCut(Head: 40, ForeignHigh: -1, UnstampedWatermark: -1));
        var held = 0;
        try
        {
            BPlusLeafGrain.AdjustTimerCutDrivesForTest(held = 1);
            await grain.DispatchTimerDriveAsync(1, "arm=test", cutFirst: true);
            Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(39L),
                "precondition: outside shedding the timer's two slots admit a cut drive beside the one held");

            estate.IsAnyTargetShedding.Returns(true);
            rig.Shard.ClearReceivedCalls();
            rig.Shard.GetSplitCutAsync(Arg.Any<WalAppendStamp>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>())
                .Returns(Task.FromResult(new WalSplitCut(Head: 80, ForeignHigh: -1, UnstampedWatermark: -1)));
            await grain.DispatchTimerDriveAsync(1, "arm=test", cutFirst: true);

            Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(39L), "a cut drive refused the one-slot share advanced");
            await rig.Shard.DidNotReceive().GetSplitCutAsync(Arg.Any<WalAppendStamp>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>());
        }
        finally
        {
            BPlusLeafGrain.AdjustTimerCutDrivesForTest(-held);
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    private static IEstateLoadGate SheddingEstateLoadGate()
    {
        var gate = Substitute.For<IEstateLoadGate>();
        gate.IsEnabled.Returns(true);
        gate.IsAnyTargetShedding.Returns(true);
        return gate;
    }

    /// <summary>Adds <paramref name="estate"/> to the leaf's activation services, as AddLattice registers the silo's governor.</summary>
    private static void UseEstateLoadGate(BPlusLeafGrain grain, IEstateLoadGate estate)
    {
        var context = ((IGrainBase)grain).GrainContext;
        var inner = context.ActivationServices;
        context.ActivationServices.Returns(new EstateLoadGateServices(inner, estate));
    }

    private sealed class EstateLoadGateServices(IServiceProvider inner, IEstateLoadGate estate) : IKeyedServiceProvider
    {
        public object? GetService(Type serviceType)
            => serviceType == typeof(IEstateLoadGate) ? estate : inner.GetService(serviceType);

        public object? GetKeyedService(Type serviceType, object? serviceKey)
            => (inner as IKeyedServiceProvider)?.GetKeyedService(serviceType, serviceKey);

        public object GetRequiredKeyedService(Type serviceType, object? serviceKey)
            => ((IKeyedServiceProvider)inner).GetRequiredKeyedService(serviceType, serviceKey);
    }
}
