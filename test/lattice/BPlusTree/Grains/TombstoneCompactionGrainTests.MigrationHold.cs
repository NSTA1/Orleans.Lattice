using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6974: compaction leaves a shard alone while another one migrates slots to it.
/// </summary>
public partial class TombstoneCompactionGrainTests
{
    [Test]
    public async Task A_shard_that_receives_a_migration_is_skipped_until_its_source_migrates_elsewhere_or_not_at_all(
        [Values(null, 7)] int? afterwards)
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        var (held, other) = TwoShardsWithOneLeafEach(grainFactory);
        var source = grainFactory.GetGrain<IShardRootGrain>($"{TreeId}/5");
        source.GetMigrationTargetShardIndexAsync().Returns(Task.FromResult<int?>(0));
        await grain.HoldReceivingShardAsync(TreeId, 0, 5);
        await grain.HoldReceivingShardAsync(TreeId, 0, 5);
        Assert.That(state.WriteCount, Is.EqualTo(1), "the second call finds the hold");

        await grain.RunCompactionPassAsync();

        await held.DidNotReceive().CompactTombstonesAsync(Arg.Any<TimeSpan>());
        await other.Received(1).CompactTombstonesAsync(Arg.Any<TimeSpan>());

        source.GetMigrationTargetShardIndexAsync().Returns(Task.FromResult(afterwards));
        await grain.RunCompactionPassAsync();

        await held.Received(1).CompactTombstonesAsync(Arg.Any<TimeSpan>());
        Assert.That(state.State.ReceivingShards, Is.Empty);
    }

    [Test]
    public async Task A_shard_stays_held_while_its_source_cannot_be_asked()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        var (held, _) = TwoShardsWithOneLeafEach(grainFactory);
        grainFactory.GetGrain<IShardRootGrain>($"{TreeId}/5").GetMigrationTargetShardIndexAsync()
            .ThrowsAsync(new TimeoutException());
        await grain.HoldReceivingShardAsync(TreeId, 0, 5);

        await grain.RunCompactionPassAsync();

        await held.DidNotReceive().CompactTombstonesAsync(Arg.Any<TimeSpan>());
        Assert.That(state.State.ReceivingShards, Has.Count.EqualTo(1));
    }

    [Test]
    public async Task A_shard_with_two_sources_stays_held_until_neither_migrates_to_it()
    {
        var (grain, _, _, grainFactory, _) = CreateGrain();
        var (held, _) = TwoShardsWithOneLeafEach(grainFactory);
        var second = grainFactory.GetGrain<IShardRootGrain>($"{TreeId}/6");
        grainFactory.GetGrain<IShardRootGrain>($"{TreeId}/5").GetMigrationTargetShardIndexAsync().Returns(Task.FromResult<int?>(null));
        second.GetMigrationTargetShardIndexAsync().Returns(Task.FromResult<int?>(0));
        await grain.HoldReceivingShardAsync(TreeId, 0, 5);
        await grain.HoldReceivingShardAsync(TreeId, 0, 6);

        await grain.RunCompactionPassAsync();
        await held.DidNotReceive().CompactTombstonesAsync(Arg.Any<TimeSpan>());

        second.GetMigrationTargetShardIndexAsync().Returns(Task.FromResult<int?>(null));
        await grain.RunCompactionPassAsync();
        await held.Received(1).CompactTombstonesAsync(Arg.Any<TimeSpan>());
    }

    private static (IBPlusLeafGrain First, IBPlusLeafGrain Second) TwoShardsWithOneLeafEach(IGrainFactory grainFactory)
    {
        var ids = new[] { GrainId.Create("leaf", "hold-0"), GrainId.Create("leaf", "hold-1") };
        for (var shard = 0; shard < ids.Length; shard++)
        {
            SetupShardWithLeaves(grainFactory, shard, ids[shard]);
        }

        return (grainFactory.GetGrain<IBPlusLeafGrain>(ids[0]), grainFactory.GetGrain<IBPlusLeafGrain>(ids[1]));
    }
}
