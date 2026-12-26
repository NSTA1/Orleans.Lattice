using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>A split holds back while a snapshot of the tree runs, wherever it holds back for a resize (issue #6995).</summary>
public partial class TreeShardSplitGrainTests
{
    [Test]
    public async Task SplitAsync_refuses_while_a_snapshot_of_the_tree_runs()
    {
        var (grain, state, grainFactory, registry, source, _) = CreateGrain();
        grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId).IsIdleAsync().Returns(false);

        var ex = Assert.ThrowsAsync<InvalidOperationException>(() => grain.SplitAsync(0));

        Assert.That(ex!.Message, Does.Contain("snapshot of the tree is running"));
        await registry.DidNotReceiveWithAnyArgs().AllocateNextShardIndexAsync(default!, default);
        await source.DidNotReceiveWithAnyArgs().BeginSplitAsync(default, default!, default);
        Assert.That(state.State.InProgress, Is.False);
    }

    [Test]
    public async Task SplitAsync_refuses_when_the_snapshot_coordinator_does_not_answer()
    {
        var (grain, state, grainFactory, _, _, _) = CreateGrain();
        grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId).IsIdleAsync().Returns(Task.FromException<bool>(new TimeoutException()));

        Assert.ThrowsAsync<InvalidOperationException>(() => grain.SplitAsync(0));
        Assert.That(state.State.InProgress, Is.False);
        await Task.CompletedTask;
    }

    [Test]
    public async Task InitiateSplit_backs_out_when_a_snapshot_runs_once_the_source_record_is_open()
    {
        var (grain, state, grainFactory, _, source, _) = CreateGrain();
        grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId).IsIdleAsync().Returns(false);

        Assert.ThrowsAsync<InvalidOperationException>(() => grain.InitiateSplitStateAsync(0));

        Received.InOrder(() =>
        {
            source.BeginSplitAsync(Arg.Any<int>(), Arg.Any<int[]>(), Arg.Any<int>());
            source.AbortSplitAsync();
        });
        Assert.That(state.State.InProgress, Is.False);
        await source.DidNotReceive().GetLeftmostLeafIdAsync();
    }

    [Test]
    public async Task A_split_resumed_before_its_drain_abandons_when_a_snapshot_runs()
    {
        var (grain, state, grainFactory, _, source, _) = CreateGrain(
            existingState: new FakePersistentState<TreeShardSplitState>
            {
                State = new TreeShardSplitState
                {
                    InProgress = true,
                    Phase = ShardSplitPhase.BeginShadowWrite,
                    OperationId = "resumed",
                    SourceShardIndex = 0,
                    TargetShardIndex = 2,
                    MovedSlots = [8, 10, 12, 14],
                    OriginalShardMap = ShardMap.CreateDefault(16, 2),
                    PhysicalTreeId = TreeId,
                },
            });
        grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId).IsIdleAsync().Returns(false);

        await grain.RunSplitPassAsync();

        await source.Received(1).AbortSplitAsync();
        Assert.That(state.State.InProgress, Is.False);
    }
}