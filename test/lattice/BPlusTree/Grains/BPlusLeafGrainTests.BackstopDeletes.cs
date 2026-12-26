using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6990: a leaf that holds no prepare for a key that a committed saga deletes stores a
/// tombstone, not the empty placeholder among the terminal's values.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static readonly HybridLogicalClock DeleteStamp = new() { WallClockTicks = 638_000_000_000_000_000, Counter = 2 };

    [Test]
    public async Task A_delete_without_a_prepare_is_stored_and_logged_as_a_tombstone_at_its_stamp([Values] bool placeholder)
    {
        var log = new FakeCommitLogWriter();
        var grain = CreateGrain(commitLog: log);

        await CommitAsync(grain, placeholder ? new() { ["k"] = [] } : [], new() { ["k"] = placeholder });

        Assert.That(grain.EntriesForTest["k"].IsTombstone, Is.True);
        Assert.That(grain.EntriesForTest["k"].Timestamp, Is.EqualTo(DeleteStamp));
        var logged = log.Appended[^1];
        Assert.That((logged.Op, logged.IsTombstone, logged.Value, logged.IsBackstop, logged.Timestamp),
            Is.EqualTo((MutationKind.Delete, true, (byte[]?)null, true, DeleteStamp)));
    }

    /// <summary>A batch can write an empty value. An older build's saga marks nothing either.</summary>
    [Test]
    public async Task An_empty_value_that_is_not_marked_stays_a_value()
    {
        var grain = CreateGrain();

        await CommitAsync(grain, new() { ["k"] = [] }, deletes: null);

        Assert.That(await grain.GetAsync("k"), Is.Empty);
    }

    /// <summary>The shard root of an older build passes the whole shard's deletes to each leaf.</summary>
    [Test]
    public async Task A_placeholder_that_went_to_another_leaf_is_ignored()
    {
        var grain = CreateGrain();
        await CommitAsync(grain, new() { ["k"] = [] }, new() { ["k"] = true, ["other"] = true });

        Assert.That(grain.EntriesForTest.Keys, Is.EqualTo(new[] { "k" }));
    }

    [Test]
    public async Task A_delete_replaces_the_placeholder_an_older_build_stored_and_spares_a_later_write()
    {
        var grain = CreateGrain();
        await CommitAsync(grain, new() { ["k"] = [] }, deletes: null);
        Assert.That(await grain.GetAsync("k"), Is.Empty, "precondition: the placeholder was stored");
        await grain.SetAsync("later", [1]);

        await CommitAsync(grain, new() { ["k"] = [], ["later"] = [] }, new() { ["k"] = true, ["later"] = true });

        Assert.That(await grain.GetAsync("k"), Is.Null);
        Assert.That(await grain.GetAsync("later"), Is.EqualTo(new byte[] { 1 }));
    }

    /// <summary>A leaf of an older build would store a placeholder as a live row.</summary>
    [Test]
    public async Task A_prepared_delete_is_passed_to_the_leaf_that_owns_its_key_now_without_a_placeholder([Values] bool named)
    {
        var siblingId = GrainId.Create("leaf", "delete-sibling");
        var sibling = Substitute.For<IBPlusLeafGrain>();
        string[]? values = null;
        Dictionary<string, bool>? deletes = null;
        sibling.ApplyTxTerminalAsync(Arg.Any<Guid>(), true, Arg.Any<IReadOnlyDictionary<string, byte[]>?>()).Returns(call =>
        {
            values = [.. call.ArgAt<IReadOnlyDictionary<string, byte[]>?>(2)?.Keys ?? []];
            deletes = LatticeTerminalDeleteContext.Current;
            return Task.CompletedTask;
        });
        var state = new FakePersistentState<LeafNodeState>();
        var grain = CreateGrain(state, leafStubs: new Dictionary<GrainId, IBPlusLeafGrain> { [siblingId] = sibling });
        var saga = Guid.NewGuid();
        LatticeTransactionContext.Set(saga);
        using (LatticePreparedContext.BeginScope())
        {
            await grain.DeleteAsync("q");
        }

        LatticeTransactionContext.Set(Guid.Empty);
        state.State.HighKeyExclusive = "m";
        state.State.NextSibling = siblingId;

        // Named by the terminal of a saga that marks nothing, or not named at all.
        await grain.ApplyTxTerminalAsync(saga, committed: true, named ? new Dictionary<string, byte[]> { ["q"] = [] } : null);

        Assert.That(values, Is.Empty);
        Assert.That(deletes, Is.EqualTo(new Dictionary<string, bool> { ["q"] = false }));
        Assert.That(grain.EntriesForTest.ContainsKey("q"), Is.False);
        Assert.That(LatticeTerminalDeleteContext.Current, Is.Null, "the mark does not leak past the call");
    }

    private static async Task CommitAsync(
        Orleans.Lattice.BPlusTree.Grains.BPlusLeafGrain grain, Dictionary<string, byte[]> values, Dictionary<string, bool>? deletes)
    {
        var stamps = values.Keys.Concat(deletes?.Keys ?? Enumerable.Empty<string>()).Distinct().ToDictionary(key => key, _ => DeleteStamp);
        using (LatticeOriginalPrepareStampContext.With(stamps))
        using (LatticeTerminalDeleteContext.With(deletes))
        {
            await grain.ApplyTxTerminalAsync(Guid.NewGuid(), committed: true, values);
        }
    }
}
