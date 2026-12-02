using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6166: a warm activation's cut reads every partition's readable head, so its sweep
/// is ordered from the cut and probes nothing of its own. On the 10M rig the probes were a
/// third of each first-touch activation after the seed: two calls to every WAL shard for the
/// value the cut's one call returns.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private async Task<(BPlusLeafGrain Grain, FakePersistentState<LeafNodeState> State)> CutFirstLeafAsync(int partitions, long head)
    {
        var rig = new LiveAdvanceRig(partitions);
        rig.FenceGate.IsPreArmOpen = true;
        rig.Shard.GetSplitCutAsync(Arg.Any<WalAppendStamp>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(new WalSplitCut(Head: head, ForeignHigh: -1, UnstampedWatermark: -1)));
        var state = new FakePersistentState<LeafNodeState>();
        var grain = CreateGrain(
            state,
            liveAdvance: rig,
            configureGrainFactory: f => f.GetGrain<IWalShardGrain>(Arg.Any<string>(), Arg.Any<string?>()).Returns(rig.Shard));
        await InitialiseOwnMarkerAsync(rig);
        await SetStampedAsync(grain, "a", "1");
        for (var p = 0; p < partitions; p++)
        {
            using (LatticeApplyOffsetContext.BeginScope(p, CutAdvanceCheckpoint))
            {
                await ((ILeafProjection)grain).SetCheckpointOffsetAsync(CutAdvanceCheckpoint, CancellationToken.None);
            }
        }

        return (grain, state);
    }

    [Test]
    public async Task A_warm_activations_cut_orders_its_sweep_from_the_cut_heads_and_stamps_past_a_seed_gap()
    {
        const int partitions = 4;
        const int sliceBudget = 16;
        var head = CutAdvanceCheckpoint + 1 + (sliceBudget * (partitions + 2) * 2);
        var (grain, _) = await CutFirstLeafAsync(partitions, head);

        var taken = await grain.TryTakeActivationCutFirstForTestAsync(partitions, sliceBudget);

        Assert.That(taken, Is.Not.Null, "a cut that was read supplies the sweep");
        Assert.Multiple(() =>
        {
            Assert.That(taken!.Value.Advanced, Is.True, "the cut stamped past the seed gap");
            Assert.That(taken.Value.Sweep.Select(s => s.Partition).OrderBy(p => p), Is.EqualTo(Enumerable.Range(0, partitions)));
            Assert.That(taken.Value.Sweep.Select(s => s.ProbedHead), Is.All.EqualTo(head), "each partition's head is the cut's");
            for (var p = 0; p < partitions; p++)
            {
                Assert.That(grain.GetCurrentCheckpointForPartition(p), Is.EqualTo(head - 1));
            }
        });
    }

    [Test]
    public async Task A_warm_activations_cut_under_the_backlog_gate_supplies_its_heads_and_stamps_nothing()
    {
        // The gate the probes used to judge is judged on the cut's heads instead, before the
        // view: a backlog a few slices read is not worth the view's calls.
        const int partitions = 4;
        const int sliceBudget = 16;
        var head = CutAdvanceCheckpoint + 3;
        var (grain, _) = await CutFirstLeafAsync(partitions, head);

        var taken = await grain.TryTakeActivationCutFirstForTestAsync(partitions, sliceBudget);

        Assert.That(taken, Is.Not.Null);
        Assert.Multiple(() =>
        {
            Assert.That(taken!.Value.Advanced, Is.False);
            Assert.That(taken.Value.Sweep.Select(s => s.ProbedHead), Is.All.EqualTo(head));
            for (var p = 0; p < partitions; p++)
            {
                Assert.That(grain.GetCurrentCheckpointForPartition(p), Is.EqualTo(CutAdvanceCheckpoint), "an under-gate backlog is left to the replay");
            }
        });
    }
}
