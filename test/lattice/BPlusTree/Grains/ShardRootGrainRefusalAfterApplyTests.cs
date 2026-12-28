using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7015: a leaf that is opening says that it applied nothing, and the router then sends the write again. The shard
/// root must take that back once it has done something itself, or an earlier try may have.
/// </summary>
public class ShardRootGrainRefusalAfterApplyTests
{
    private const string TreeId = "tree";

    private static readonly byte[] Value = [1];

    private static readonly Dictionary<string, Func<ShardRootGrain, Task>> Writes = new()
    {
        ["set"] = shard => shard.SetAsync("k", Value),
        ["set with expiry"] = shard => shard.SetAsync("k", Value, DateTimeOffset.UtcNow.AddHours(1).UtcTicks),
        ["get or set"] = shard => shard.GetOrSetAsync("k", Value),
        ["set if version"] = shard => shard.SetIfVersionAsync("k", Value, HybridLogicalClock.Zero),
        ["counter"] = shard => shard.ApplyCrdtDeltaAsync("k", LatticeMergeMode.GCounter, Value),
        ["delete"] = shard => shard.DeleteAsync("k"),
    };

    private static IEnumerable<string> WriteNames => Writes.Keys;

    private static LatticeSaturatedException AtTheDoor(Exception? inner = null) => inner is null
        ? new("nothing was applied", TreeId, LatticeSaturationSource.ReplayPermitAdmission) { NothingApplied = true }
        : new("nothing was applied", TreeId, LatticeSaturationSource.ReplayPermitAdmission, inner) { NothingApplied = true };

    [TestCaseSource(nameof(WriteNames))]
    public void Refusal_at_the_door_of_the_leaf_is_handed_on_as_it_is(string write)
    {
        var shard = Create([AtTheDoor()]);

        var refused = Assert.ThrowsAsync<LatticeSaturatedException>(() => Writes[write](shard))!;

        Assert.That(refused.NothingApplied, Is.True);
        Assert.That(refused.WriteOutcomeUnknown, Is.False);
    }

    [TestCaseSource(nameof(WriteNames))]
    public void Refusal_after_a_try_that_waited_at_the_door_in_vain_still_says_nothing_was_applied(string write)
    {
        var shard = Create([AtTheDoor(new TimeoutException()), AtTheDoor()]);

        Assert.That(Assert.ThrowsAsync<LatticeSaturatedException>(() => Writes[write](shard))!.NothingApplied, Is.True);
    }

    [TestCaseSource(nameof(WriteNames))]
    public void Refusal_after_a_try_that_may_have_been_applied_says_so(string write)
    {
        var shard = Create([new TimeoutException(), AtTheDoor()]);

        AssertMayBeApplied(Assert.ThrowsAsync<LatticeSaturatedException>(() => Writes[write](shard))!);
    }

    [TestCaseSource(nameof(WriteNames))]
    public void Refusal_of_the_shard_the_write_is_sent_on_to_says_that_it_may_be_applied(string write)
    {
        var shard = Create([], AtTheDoor());

        AssertMayBeApplied(Assert.ThrowsAsync<LatticeSaturatedException>(() => Writes[write](shard))!);
    }

    [Test]
    public void Prepare_of_a_saga_keeps_its_refusal_but_is_not_repeated()
    {
        var shard = Create([new TimeoutException(), AtTheDoor()]);
        using var prepare = LatticePreparedContext.BeginScope();

        var refused = Assert.ThrowsAsync<LatticeSaturatedException>(() => shard.SetAsync("k", Value))!;

        Assert.That(refused.NothingApplied, Is.False);
        Assert.That(refused.SaturationSource, Is.EqualTo(LatticeSaturationSource.ReplayPermitAdmission));
    }

    private static void AssertMayBeApplied(LatticeSaturatedException refused) => Assert.Multiple(() =>
    {
        Assert.That(refused.NothingApplied, Is.False);
        Assert.That(refused.WriteOutcomeUnknown, Is.True);
        Assert.That(refused.Message, Does.StartWith("The write may have been applied"));
    });

    /// <summary>A shard of one leaf, which is being copied to another tree. The leaf fails its first calls as given.</summary>
    private static ShardRootGrain Create(Exception[] leafFaults, Exception? whenSentOn = null)
    {
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("shard", $"{TreeId}/0"));
        var state = new FakePersistentState<ShardRootState>();
        state.State.RootNodeId = GrainId.Create("leaf", "test-leaf");
        state.State.RootIsLeaf = true;
        state.State.ShadowForward = new ShadowForwardState
        {
            DestinationPhysicalTreeId = $"{TreeId}/resized/op", Phase = ShadowForwardPhase.Draining, OperationId = "op",
        };

        var faults = new Queue<Exception>(leafFaults);
        Task<T> Leaf<T>(T applied) => faults.TryDequeue(out var fault) ? Task.FromException<T>(fault) : Task.FromResult(applied);
        var version = new HybridLogicalClock { WallClockTicks = 1_000, Counter = 1 };
        var leaf = Substitute.For<IBPlusLeafGrain>();
        leaf.SetAsync(default!, default!).ReturnsForAnyArgs(_ => Leaf<SplitResult?>(null));
        leaf.SetAsync(default!, default!, default).ReturnsForAnyArgs(_ => Leaf<SplitResult?>(null));
        leaf.GetOrSetAsync(default!, default!).ReturnsForAnyArgs(_ => Leaf(new GetOrSetResult()));
        leaf.SetIfVersionAsync(default!, default!, default).ReturnsForAnyArgs(_ => Leaf(new CasResult { Success = true, CurrentVersion = version }));
        leaf.ApplyCrdtDeltaAsync(default!, default, default!, default).ReturnsForAnyArgs(_ => Leaf(new CrdtApplyResult { Version = version }));
        leaf.DeleteTrackedAsync(default!).ReturnsForAnyArgs(_ => Leaf(new LeafDeleteResult { Deleted = true }));
        leaf.SetStampedAsync(default!, default!, default, default).ReturnsForAnyArgs(_ => Leaf<SplitResult?>(null));
        leaf.GetOrSetStampedAsync(default!, default!, default).ReturnsForAnyArgs(_ => Leaf(new GetOrSetResult()));
        leaf.SetIfVersionStampedAsync(default!, default!, default, default).ReturnsForAnyArgs(_ => Leaf(new CasResult { Success = true, CurrentVersion = version }));
        leaf.ApplyCrdtDeltaStampedAsync(default!, default, default!, default, default).ReturnsForAnyArgs(_ => Leaf(new CrdtApplyResult { Version = version }));
        leaf.DeleteTrackedStampedAsync(default!, default).ReturnsForAnyArgs(_ => Leaf(new LeafDeleteResult { Deleted = true }));
        leaf.GetRawEntryAsync(Arg.Any<string>()).Returns(call => Task.FromResult<LwwEntry?>(
            new LwwEntry { Key = (string)call[0], Value = Value, Timestamp = version }));

        var other = Substitute.For<IShardRootGrain>();
        if (whenSentOn is not null)
            other.MergeManyAsync(default!, default).ReturnsForAnyArgs(Task.FromException(whenSentOn));
        var factory = Substitute.For<IGrainFactory>();
        factory.GetGrain<IBPlusLeafGrain>(Arg.Any<GrainId>()).Returns(leaf);
        factory.GetGrain<ILeafCacheGrain>(Arg.Any<string>()).Returns(Substitute.For<ILeafCacheGrain>());
        factory.GetGrain<IShardRootGrain>(Arg.Any<string>()).Returns(other);
        return new ShardRootGrain(
            context, state, factory, TestOptionsResolver.Create(baseOptions: new LatticeOptions(), factory: factory),
            Microsoft.Extensions.Logging.Abstractions.NullLogger<ShardRootGrain>.Instance,
            TestMutationObservers.NoObservers());
    }
}