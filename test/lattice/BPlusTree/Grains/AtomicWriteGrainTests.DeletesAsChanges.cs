using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A leaf can stage a change in the place of a batch's delete (issue #7192). The coordinator has to know it before it decides: a batch's end can reach a leaf that never had the prepare.
/// </summary>
public partial class AtomicWriteGrainTests
{
    private const string TakenKey = "a";
    private const string DeletedKey = "b";
    private const string ValueKey = "c";
    private static readonly string[] WithChange = ["a: 7, OrSet 8", "b: delete", "c: 3"];
    private static readonly string[] WithDelete = ["a: delete", "b: delete", "c: 3"];

    private static PendingMutationSnapshot StagedOn(Guid batch, bool asChange) => asChange
        ? new() { TransactionId = batch, Key = TakenKey, Value = [7], Delta = [8], Mode = LatticeMergeMode.OrSet }
        : new() { TransactionId = batch, Key = TakenKey, IsTombstone = true };

    /// <summary>A batch that deletes two keys and writes a third. The leaf reports a stamp for the second delete, as v10.6.0 does for all: that one is a delete.</summary>
    private static (AtomicWriteGrain Grain, FakePersistentState<AtomicWriteState> State, IBPlusLeafGrain Leaf, IShardRootGrain Shard, List<bool> Asked, SortedSet<string> Ended)
        CreateDeleting(string operationId = OperationId, Action<ILattice, IGrainFactory>? configure = null)
    {
        var leafId = GrainId.Create("leaf", "one");
        var leaf = Substitute.For<IBPlusLeafGrain>();
        IGrainFactory? grains = null;
        var (grain, state, _, lattice, shard) = CreateGrain(configureFactory: factory => (grains = factory).GetGrain<IBPlusLeafGrain>(leafId).Returns(leaf), operationId: operationId, preparedDispatch: true);
        shard.GetLeafIdForKeyAsync(Arg.Any<string>()).Returns(leafId);
        leaf.GetPendingMutationsForSlotsAsync(default!, default).ReturnsForAnyArgs(_ => Task.FromResult<List<PendingMutationSnapshot>>([StagedOn(Guid.NewGuid(), asChange: false), StagedOn(state.State.TransactionId, asChange: true)]));

        List<bool> asked = [];
        var stamps = new Dictionary<string, HybridLogicalClock?> { [TakenKey] = null, [DeletedKey] = StampP, [ValueKey] = StampP };
        StubReadBack(shard, stamps);
        ReportStamps(lattice, TreeId, stamps).When(static one => one.SetManyPreparedAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>())).Do(_ => asked.Add(LatticeDeletesAsChangesContext.IsAsked));
        lattice.When(static one => one.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<CancellationToken>())).Do(_ => asked.Add(LatticeDeletesAsChangesContext.IsAsked));

        SortedSet<string> ended = new(StringComparer.Ordinal);
        shard.AppendTxTerminalAsync(Arg.Any<Guid>(), true, Arg.Is<IReadOnlyDictionary<string, byte[]>?>(static values => values != null), Arg.Any<CancellationToken>(), Arg.Any<bool>())
            .Returns(call =>
            {
                lock (ended)
                {
                    foreach (var (key, value) in (IReadOnlyDictionary<string, byte[]>)call[2])
                    {
                        var change = LatticeTerminalChangeContext.Current?.GetValueOrDefault(key) is { } delta ? $", {LatticeTerminalChangeContext.KindOf(key)} {string.Join(',', delta)}" : "";
                        ended.Add($"{key}: {(LatticeTerminalDeleteContext.Current?.ContainsKey(key) == true ? "delete" : string.Join(',', value))}{change}");
                    }
                }

                return Task.FromResult<WalRecord?>(null);
            });
        configure?.Invoke(lattice, grains!);
        return (grain, state, leaf, shard, asked, ended);
    }

    /// <summary>As the coordinator of a write over several trees does it.</summary>
    private static async Task DeleteTwoAsync(AtomicWriteGrain grain)
    {
        var vote = await grain.PrepareForCoordinatorAsync(TreeId, MakeEntries((TakenKey, []), (DeletedKey, []), (ValueKey, [3])), null, "coordinator", [], entryDeletes: [true, true, false]);
        Assert.That(vote, Is.EqualTo(CrossTreePrepareVote.Prepared));
        await grain.FinalizeAsync(commit: true);
    }

    [Test]
    public async Task Batch_ends_with_the_change_that_a_leaf_has_made_of_its_delete()
    {
        var (grain, state, leaf, shard, asked, ended) = CreateDeleting();
        AtomicWriteState? decided = null;
        state.OnWriteState = saved => decided ??= saved.NextIndex == 3 ? new() { Entries = saved.Entries, EntryDeltas = saved.EntryDeltas, EntryDeletes = saved.EntryDeletes, ChangeKinds = saved.ChangeKinds } : null;

        await DeleteTwoAsync(grain);

        Assert.That(asked, Is.EqualTo(new[] { true }));
        Assert.That(decided, Is.Not.Null, "PRECONDITION: the batch was stored as prepared");
        Assert.That(decided!.Entries.Select(static entry => entry.Value), Is.EqualTo(new byte[][] { [7], [], [3] }));
        Assert.That(decided.EntryDeltas, Is.EqualTo(new byte[]?[] { [8], null, null }));
        Assert.That(decided.EntryDeletes, Is.EqualTo(new[] { false, true, false }), "the other one stays a delete");
        Assert.That(decided.ChangeKinds, Is.EqualTo(new Dictionary<string, LatticeMergeMode> { [TakenKey] = LatticeMergeMode.OrSet }));
        Assert.That(ended, Is.EqualTo(WithChange));

        await shard.Received(1).GetLeafIdForKeyAsync(TakenKey);
        await shard.DidNotReceive().GetLeafIdForKeyAsync(DeletedKey);
        await leaf.ReceivedWithAnyArgs(1).GetPendingMutationsForSlotsAsync(default!, default);
    }

    /// <summary>A caller names his operation as he likes, also as an action names its steps.</summary>
    [Test]
    public async Task Batch_with_the_name_of_an_actions_step_ends_with_the_change_too()
    {
        var (grain, _, _, _, asked, ended) = CreateDeleting("op::aa::0");

        await DeleteTwoAsync(grain);

        Assert.That(asked, Is.EqualTo(new[] { true }));
        Assert.That(ended, Is.EqualTo(WithChange));
    }

    [Test]
    public async Task Batch_ends_with_its_delete_where_the_leaf_has_kept_it()
    {
        var (grain, state, leaf, _, _, ended) = CreateDeleting();
        leaf.GetPendingMutationsForSlotsAsync(default!, default).ReturnsForAnyArgs(_ => Task.FromResult<List<PendingMutationSnapshot>>([StagedOn(state.State.TransactionId, asChange: false)]));

        await DeleteTwoAsync(grain);

        Assert.That(ended, Is.EqualTo(WithDelete));
    }

    [Test]
    public async Task Batch_is_staged_again_if_the_key_has_gone_to_another_leaf_meanwhile()
    {
        var (grain, state, leaf, _, asked, ended) = CreateDeleting();
        leaf.GetPendingMutationsForSlotsAsync(default!, default).ReturnsForAnyArgs(
            _ => Task.FromResult<List<PendingMutationSnapshot>>([]),
            _ => Task.FromResult<List<PendingMutationSnapshot>>([StagedOn(state.State.TransactionId, asChange: true)]));

        await DeleteTwoAsync(grain);

        Assert.That(asked, Is.EqualTo(new[] { true, true }));
        Assert.That(ended, Is.EqualTo(WithChange));
    }

    /// <summary>
    /// The key's slot goes to another shard after the batch is staged. The worker that gave the old map keeps it; only one that is told to read it anew names the shard that holds the prepare now.
    /// </summary>
    [Test]
    public async Task Batch_asks_the_shard_that_the_key_has_moved_to_since_it_was_staged()
    {
        var before = ShardMap.CreateDefault(LatticeConstants.DefaultVirtualShardCount, LatticeConstants.DefaultShardCount);
        var (from, to) = (before.Resolve(TakenKey), (before.Resolve(TakenKey) + 1) % LatticeConstants.DefaultShardCount);
        var after = new ShardMap { Slots = [.. before.Slots], Version = before.Version + 1 };
        after.Slots[ShardMap.GetVirtualSlot(TakenKey, after.VirtualShardCount)] = to;
        var moved = false;
        var (leafThere, leafIdThere) = (Substitute.For<IBPlusLeafGrain>(), GrainId.Create("leaf", "there"));
        var (grain, state, leaf, _, asked, ended) = CreateDeleting(configure: (lattice, grains) =>
        {
            ((ILatticePreparedDispatchGrain)lattice).WhenForAnyArgs(static one => one.SetManyPreparedAsync(default!)).Do(_ => moved = true);
            lattice.GetRoutingAsync(Arg.Any<bool>(), Arg.Any<CancellationToken>()).Returns(call => new RoutingInfo(TreeId, call.Arg<bool>() && moved ? after : before));
            var there = Substitute.For<IShardRootGrain>();
            there.GetLeafIdForKeyAsync(TakenKey).Returns(leafIdThere);
            grains.GetGrain<IShardRootGrain>($"{TreeId}/{to}").Returns(there);
            grains.GetGrain<IBPlusLeafGrain>(leafIdThere).Returns(leafThere);
        });
        leaf.GetPendingMutationsForSlotsAsync(default!, default).ReturnsForAnyArgs(static _ => Task.FromResult<List<PendingMutationSnapshot>>([]));
        leafThere.GetPendingMutationsForSlotsAsync(default!, default).ReturnsForAnyArgs(_ => Task.FromResult<List<PendingMutationSnapshot>>([StagedOn(state.State.TransactionId, asChange: true)]));

        await DeleteTwoAsync(grain);

        Assert.That(from, Is.Not.EqualTo(to), "PRECONDITION: the slot moves");
        Assert.That(asked, Is.EqualTo(new[] { true, true }), "staged once, and once more under the new map before the decision");
        Assert.That(ended, Is.EqualTo(WithChange));
        await leaf.DidNotReceiveWithAnyArgs().GetPendingMutationsForSlotsAsync(default!, default);
    }

    /// <summary>What it had asked for was nowhere stored. The batch goes on as if it had not asked.</summary>
    [Test]
    public async Task Batch_whose_state_is_not_written_forgets_what_the_leaf_said()
    {
        var (grain, state, leaf, _, _, ended) = CreateDeleting();
        leaf.WhenForAnyArgs(static one => one.GetPendingMutationsForSlotsAsync(default!, default)).Do(_ => state.ThrowOnWrite = new TimeoutException("not written"));

        var vote = await grain.PrepareForCoordinatorAsync(TreeId, MakeEntries((TakenKey, []), (DeletedKey, []), (ValueKey, [3])), null, "coordinator", [], entryDeletes: [true, true, false]);

        Assert.That(vote, Is.EqualTo(CrossTreePrepareVote.Failed));
        Assert.That((state.State.EntryDeletes, state.State.EntryDeltas, state.State.NextIndex), Is.EqualTo((new List<bool> { true, true, false }, (List<byte[]?>?)null, 0)));
        Assert.That(ended, Is.Empty);
    }

    // An undo writes the old value back, and that cannot undo a change that takes away.
    [Test]
    public async Task Step_of_an_atomic_action_keeps_its_delete()
    {
        var (grain, _, leaf, _, asked, ended) = CreateDeleting("op::aa::0");

        await grain.ExecuteAsync(TreeId, MakeEntries((TakenKey, []), (DeletedKey, []), (ValueKey, [3])), [true, true, false]);

        Assert.That(asked, Is.EqualTo(new[] { false }));
        await leaf.DidNotReceiveWithAnyArgs().GetPendingMutationsForSlotsAsync(default!, default);
        Assert.That(ended, Is.EqualTo(WithDelete));
    }
}
