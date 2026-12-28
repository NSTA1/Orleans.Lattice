using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7015: a leaf passes a write on to the leaf that covers the key, and that one is opening. It says that nothing was
/// applied, and the router then sends the write again. The leaf in between may only hand that on if it is true of the whole write.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static readonly Dictionary<string, Func<BPlusLeafGrain, Task>> PassedOnWrites = new()
    {
        ["set"] = leaf => leaf.SetAsync("p", [1]),
        ["get or set"] = leaf => leaf.GetOrSetAsync("p", [1]),
        ["set if version"] = leaf => leaf.SetIfVersionAsync("p", [1], HybridLogicalClock.Zero),
        ["counter"] = leaf => leaf.ApplyCrdtDeltaAsync("p", LatticeMergeMode.GCounter, GCounterDeltaBytes("r1", 5)),
        ["delete"] = leaf => leaf.DeleteTrackedAsync("p"),
        ["delete, older caller"] = leaf => leaf.DeleteAsync("p"),
    };

    private static IEnumerable<string> PassedOnWriteNames => PassedOnWrites.Keys;

    private static LatticeSaturatedException RefusedAtTheDoor() =>
        new("nothing was applied", "tree", LatticeSaturationSource.ReplayPermitAdmission) { NothingApplied = true };

    /// <summary>A leaf for the keys below "m", whose neighbour answers every write with these faults, one after the other.</summary>
    private static (BPlusLeafGrain Grain, FakePersistentState<LeafNodeState> State) LeafBeside(ICommitLogWriter? writer, params Exception[] faults)
    {
        var left = new Queue<Exception>(faults);
        var neighbour = Substitute.For<IBPlusLeafGrain>();
        neighbour.SetAsync(default!, default!, default).ThrowsAsyncForAnyArgs(_ => left.Dequeue());
        neighbour.SetStampedAsync(default!, default!, default, default).ThrowsAsyncForAnyArgs(_ => left.Dequeue());
        neighbour.GetOrSetAsync(default!, default!).ThrowsAsyncForAnyArgs(_ => left.Dequeue());
        neighbour.GetOrSetStampedAsync(default!, default!, default).ThrowsAsyncForAnyArgs(_ => left.Dequeue());
        neighbour.SetIfVersionAsync(default!, default!, default).ThrowsAsyncForAnyArgs(_ => left.Dequeue());
        neighbour.SetIfVersionStampedAsync(default!, default!, default, default).ThrowsAsyncForAnyArgs(_ => left.Dequeue());
        neighbour.ApplyCrdtDeltaAsync(default!, default, default!, default).ThrowsAsyncForAnyArgs(_ => left.Dequeue());
        neighbour.ApplyCrdtDeltaStampedAsync(default!, default, default!, default, default).ThrowsAsyncForAnyArgs(_ => left.Dequeue());
        neighbour.DeleteTrackedAsync(default!).ThrowsAsyncForAnyArgs(_ => left.Dequeue());
        neighbour.DeleteTrackedStampedAsync(default!, default).ThrowsAsyncForAnyArgs(_ => left.Dequeue());
        neighbour.DeleteAsync(default!).ThrowsAsyncForAnyArgs(_ => left.Dequeue());
        neighbour.DeleteStampedAsync(default!, default).ThrowsAsyncForAnyArgs(_ => left.Dequeue());
        var state = new FakePersistentState<LeafNodeState>();
        state.State.TreeId = "tree";
        var grain = CreateGrain(state, siblingStub: neighbour, commitLog: writer);
        SeedSealedSpan(state, GrainId.Create("leaf", "successor"));
        return (grain, state);
    }

    [TestCaseSource(nameof(PassedOnWriteNames))]
    public void Refusal_at_the_door_of_the_next_leaf_is_passed_back_as_it_is(string write)
    {
        var (grain, _) = LeafBeside(null, RefusedAtTheDoor());

        var refused = Assert.ThrowsAsync<LatticeSaturatedException>(() => PassedOnWrites[write](grain))!;

        Assert.That(refused.NothingApplied, Is.True);
    }

    [TestCaseSource(nameof(PassedOnWriteNames))]
    public void Refusal_at_the_door_after_a_superseded_activation_says_that_the_write_may_be_applied(string write)
    {
        var (grain, _) = LeafBeside(null, LeafRetiredException.ForSupersededActivation(Guid.NewGuid(), 1), RefusedAtTheDoor());

        AssertMayBeApplied(Assert.ThrowsAsync<LatticeSaturatedException>(() => PassedOnWrites[write](grain))!);
    }

    [Test]
    public void Refusal_of_a_change_that_is_in_this_leafs_log_already_says_that_it_may_be_applied()
    {
        FakePersistentState<LeafNodeState>? state = null;
        var writer = Substitute.For<ICommitLogWriter>();
        writer.AppendAsync(default, default).ReturnsForAnyArgs(_ =>
        {
            state!.State.HighKeyExclusive = "m";
            return Task.FromResult(1L);
        });
        (var grain, state) = LeafBeside(writer, RefusedAtTheDoor());
        state.State.HighKeyExclusive = null;

        var refused = Assert.ThrowsAsync<LatticeSaturatedException>(() => PassedOnWrites["counter"](grain))!;

        Assert.That(state.State.HighKeyExclusive, Is.EqualTo("m"), "precondition: the key left while the change was logged");
        AssertMayBeApplied(refused);
    }

    private static void AssertMayBeApplied(LatticeSaturatedException refused) => Assert.Multiple(() =>
    {
        Assert.That(refused.NothingApplied, Is.False);
        Assert.That(refused.WriteOutcomeUnknown, Is.True);
    });
}