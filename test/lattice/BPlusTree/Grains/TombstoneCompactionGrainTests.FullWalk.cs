using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>Every shard is walked in full now and then, although some of its leaves are marked (issue #7144).</summary>
public partial class TombstoneCompactionGrainTests
{
    /// <summary>A shard with two leaves, of which the first one is always marked. Returns the other one.</summary>
    private static IBPlusLeafGrain SetupShardWithAMarkedLeaf(IGrainFactory grainFactory, int shardIndex)
    {
        var (marked, other) = (GrainId.Create("leaf", Guid.NewGuid().ToString()), GrainId.Create("leaf", Guid.NewGuid().ToString()));
        SetupShardWithLeaves(grainFactory, shardIndex, marked, other);
        grainFactory.GetGrain<IShardRootGrain>($"{TreeId}/{shardIndex}").GetDirtyLeavesSinceLastCompactionAsync()
            .Returns(new DirtyLeavesSnapshot { DirtyLeaves = [marked], ObservedAdvance = HybridLogicalClock.Tick(default) });
        return grainFactory.GetGrain<IBPlusLeafGrain>(other);
    }

    [Test]
    public async Task Every_shard_is_walked_in_full_once_in_eight_passes([Values] bool restarts, [Values(0, -4, int.MaxValue - 3)] int passesBefore)
    {
        const int shards = 10;
        var state = new FakePersistentState<TombstoneCompactionState> { State = { Passes = passesBefore } };
        var visits = new int[shards];

        TombstoneCompactionGrain Open()
        {
            var (grain, _, _, grainFactory, _) = CreateGrain(existingState: state);
            StubRegistryEntry(grainFactory, null, ShardMap.CreateDefault(shards, shards));
            for (var i = 0; i < shards; i++)
            {
                var shard = i;
                SetupShardWithAMarkedLeaf(grainFactory, i).CompactTombstonesAsync(Arg.Any<TimeSpan>())
                    .Returns(LeafCompactionResult.Complete(0)).AndDoes(_ => visits[shard]++);
            }

            return grain;
        }

        var grain = Open();
        for (var pass = 0; pass < TombstoneCompactionGrain.PassesPerFullWalk; pass++)
        {
            await grain.BeginCompactionStateAsync(startFromShard: 0);
            for (var step = 0; state.State.InProgress; step++)
            {
                Assert.That(step, Is.LessThan(100), "the pass ends");
                if (restarts && step == 3)
                {
                    grain = Open();
                    await grain.BeginCompactionStateAsync(state.State.NextShardIndex);
                }

                await grain.ProcessNextShardAsync();
            }
        }

        Assert.That(visits, Is.All.EqualTo(1));
        Assert.That(state.State.Passes, Is.EqualTo(unchecked(passesBefore + TombstoneCompactionGrain.PassesPerFullWalk)));
    }

    [Test]
    public async Task A_pass_over_one_shard_does_not_count_and_visits_only_marked_leaves()
    {
        var state = new FakePersistentState<TombstoneCompactionState> { State = { Passes = 8 } };
        var (grain, _, _, grainFactory, _) = CreateGrain(existingState: state);
        var other = SetupShardWithAMarkedLeaf(grainFactory, 0);

        Assert.That(await grain.TryBeginRequestedCompactionAsync(0, TombstoneCompactionGrain.TriggerRatio), Is.True);
        await grain.ProcessNextShardAsync();

        await other.DidNotReceive().CompactTombstonesAsync(Arg.Any<TimeSpan>());
        Assert.That(state.State.Passes, Is.EqualTo(8));
    }
}
