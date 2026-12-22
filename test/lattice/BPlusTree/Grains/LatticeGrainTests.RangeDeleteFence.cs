using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A range delete's side of its fence (#6940): it reports the end of its walks and returns
/// without waiting for the fence, and asks the fence to close the intent only when the
/// fence runs a build that does not know the report.
/// </summary>
public partial class LatticeGrainTests
{
    private static (LatticeGrain Grain, ITreeRangeDeleteFenceGrain Fence) CreateFencedRangeDeleteGrain() =>
        CreateFencedRangeDeleteGrain(out _);

    private static (LatticeGrain Grain, ITreeRangeDeleteFenceGrain Fence) CreateFencedRangeDeleteGrain(out IShardRootGrain shard)
    {
        var gate = Substitute.For<IWalAppendFenceGate>();
        gate.IsOpen.Returns(true);
        var services = new ServiceCollection().AddSingleton(gate).BuildServiceProvider();
        var (grain, factory) = CreateGrain(shardCount: 1, activationServices: services);
        var fence = Substitute.For<ITreeRangeDeleteFenceGrain>();
        fence.OpenIntentAsync(Arg.Any<Guid>(), Arg.Any<string>(), Arg.Any<string>(), Arg.Any<long>(), Arg.Any<int[]>()).Returns(3);
        factory.GetGrain<ITreeRangeDeleteFenceGrain>("my-tree", null).Returns(fence);
        shard = SetupShardRoot(factory);
        shard.DeleteRangeBoundedStampedAsync("b", "d", null, Arg.Any<RangeDeleteFenceTicket>())
            .Returns(new ShardRangeDeletePage { Deleted = 2 });
        shard.DeleteRangeBoundedAsync("b", "d").Returns(new ShardRangeDeletePage { Deleted = 2 });
        return (grain, fence);
    }

    [Test]
    public async Task DeleteRangeAsync_returns_without_waiting_for_the_fence_to_take_its_report()
    {
        var (grain, fence) = CreateFencedRangeDeleteGrain();
        fence.EndWalksAsync(Arg.Any<Guid>()).Returns(new TaskCompletionSource().Task);

        var deleted = await grain.DeleteRangeAsync("b", "d").WaitAsync(TimeSpan.FromSeconds(30));

        Assert.That(deleted, Is.EqualTo(2));
        await fence.Received(1).EndWalksAsync(Arg.Any<Guid>());
        await fence.DidNotReceive().CloseIntentAsync(Arg.Any<Guid>());
    }

    [Test]
    public async Task DeleteRangeAsync_asks_an_older_fence_to_close_its_intent_without_waiting()
    {
        var (grain, fence) = CreateFencedRangeDeleteGrain();
        var intent = Guid.Empty;
        fence.EndWalksAsync(Arg.Do<Guid>(id => intent = id))
            .ThrowsAsync(new TypeLoadException($"{WalAppendFenceMethodProbe.UnresolvedAliasPrefix} \"[inv,x]\"."));
        fence.CloseIntentAsync(Arg.Any<Guid>()).Returns(new TaskCompletionSource().Task);

        var deleted = await grain.DeleteRangeAsync("b", "d").WaitAsync(TimeSpan.FromSeconds(30));

        Assert.That(deleted, Is.EqualTo(2));
        Assert.That(intent, Is.Not.EqualTo(Guid.Empty));
        await fence.Received(1).CloseIntentAsync(intent);
    }

    [Test]
    public async Task DeleteRangeAsync_leaves_an_intent_whose_report_failed_to_the_fences_reminder()
    {
        var (grain, fence) = CreateFencedRangeDeleteGrain();
        fence.EndWalksAsync(Arg.Any<Guid>()).ThrowsAsync(new TimeoutException());

        var deleted = await grain.DeleteRangeAsync("b", "d");

        Assert.That(deleted, Is.EqualTo(2), "a lost report never fails the delete");
        await fence.DidNotReceive().CloseIntentAsync(Arg.Any<Guid>());
    }

    [Test]
    public async Task DeleteRangeAsync_reports_an_intent_whose_open_failed_and_deletes_unfenced()
    {
        // For one, a fence that cannot finish an interrupted window close (#6941).
        var (grain, fence) = CreateFencedRangeDeleteGrain(out var shard);
        var intent = Guid.Empty;
        fence.OpenIntentAsync(Arg.Do<Guid>(id => intent = id), Arg.Any<string>(), Arg.Any<string>(), Arg.Any<long>(), Arg.Any<int[]>())
            .ThrowsAsync(new TimeoutException());
        fence.EndWalksAsync(Arg.Any<Guid>()).Returns(new TaskCompletionSource().Task);

        var deleted = await grain.DeleteRangeAsync("b", "d").WaitAsync(TimeSpan.FromSeconds(30));

        Assert.That(deleted, Is.EqualTo(2));
        await fence.Received(1).EndWalksAsync(intent);
        await shard.Received(1).DeleteRangeBoundedAsync("b", "d");
        await shard.DidNotReceive().DeleteRangeBoundedStampedAsync(
            Arg.Any<string>(), Arg.Any<string>(), Arg.Any<LatticePredicateNode?>(), Arg.Any<RangeDeleteFenceTicket>());
    }
}
