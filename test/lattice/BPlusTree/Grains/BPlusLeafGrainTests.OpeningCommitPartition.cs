using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// #7005: an opening leaf passes the partition its commits are in only where it passes every
/// other partition, because no bound of the cut names a commit and its prepares may be unread.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const int CommitPartition = 1;
    private const long OpeningHead = 400;

    [Test]
    public async Task Opening_leaf_holds_its_commit_partition_until_a_held_partition_is_read()
    {
        const int held = 3;
        const long unread = 12;
        var grain = await LeafOfShardFiveAsync(p => p == held ? unread : -1);

        // Asked twice, as when the first attempt is cut short: the answer starts afresh.
        for (var attempt = 0; attempt < 2; attempt++)
        {
            var outcome = await grain.TryAdvanceCheckpointFromCutAsync(4, atActivation: true);
            Assert.Multiple(() =>
            {
                Assert.That(outcome, Is.EqualTo(BPlusLeafGrain.CutAdvanceOutcome.CatchUp));
                Assert.That(Checkpoints(grain), Is.EqualTo(new[] { OpeningHead - 1, CutAdvanceCheckpoint, OpeningHead - 1, CutAdvanceCheckpoint }));
                Assert.That(grain.CutCatchUpBoundsForReplay![CommitPartition], Is.EqualTo(BPlusLeafGrain.ReplayOutOfScope), "the bounded read takes in the partition");
                Assert.That(grain.CutCatchUpBoundsForReplay[held], Is.EqualTo(unread));
            });
        }

        await SetCheckpointAsync(grain, held, unread);
        var after = await grain.TryAdvanceCheckpointFromCutAsync(4, atActivation: true);

        Assert.Multiple(() =>
        {
            Assert.That(after, Is.EqualTo(BPlusLeafGrain.CutAdvanceOutcome.Reached));
            Assert.That(Checkpoints(grain), Is.All.EqualTo(OpeningHead - 1), "with nothing unread left it passes both");
        });
    }

    [Test]
    public async Task Open_leaf_passes_its_commit_partition_while_another_is_held()
    {
        // An open leaf knows its prepares, and none is pending. Held back, the partition
        // would pin the log for as long as another author keeps writing elsewhere.
        var grain = await LeafOfShardFiveAsync(p => p == 3 ? 12 : -1);

        await grain.TryAdvanceCheckpointFromCutAsync(4);

        Assert.That(grain.GetCurrentCheckpointForPartition(CommitPartition), Is.EqualTo(OpeningHead - 1));
    }

    private static long[] Checkpoints(BPlusLeafGrain grain) =>
        [.. Enumerable.Range(0, 4).Select(grain.GetCurrentCheckpointForPartition)];

    private static async Task SetCheckpointAsync(BPlusLeafGrain grain, int partition, long offset)
    {
        using (LatticeApplyOffsetContext.BeginScope(partition, offset))
        {
            await ((ILeafProjection)grain).SetCheckpointOffsetAsync(offset, CancellationToken.None);
        }
    }

    private static async Task<BPlusLeafGrain> LeafOfShardFiveAsync(Func<int, long> foreignHigh)
    {
        const int partitions = 4;
        var rig = new LiveAdvanceRig(partitions);
        rig.FenceGate.IsPreArmOpen = true;

        // One rig shard stands for all four; the leaf asks them in order.
        var asked = 0;
        rig.Shard.GetSplitCutAsync(Arg.Any<WalAppendStamp>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromResult(new WalSplitCut(OpeningHead, foreignHigh(asked++ % partitions), UnstampedWatermark: -1)));
        var state = new FakePersistentState<LeafNodeState>();
        state.State.ShardIndex = 5;
        var grain = CreateGrain(state, liveAdvance: rig);
        await InitialiseOwnMarkerAsync(rig);
        await SetStampedAsync(grain, "a", "1");
        for (var p = 0; p < partitions; p++)
        {
            await SetCheckpointAsync(grain, p, CutAdvanceCheckpoint);
        }

        return grain;
    }
}
