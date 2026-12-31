using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A shard has given its slot away while a batch was open there. It ends the batch on its old row all the same, and logs the row that is left
/// (<see cref="WalRecord.IsRowLeftByCommit"/>). The new owner reads that when it opens (issue #7131).
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// It says nothing over a row that is newer, or that this shard has written, changed or deleted itself. With "a value" it is this: a batch prepares a value on the first owner, which
    /// adds to the key then and gives the slot away. The second one writes 16 and gives it on, and the batch ends. The key was lost here after an opening.
    /// </summary>
    [Test]
    public Task What_a_batchs_end_has_left_in_a_former_owners_row_does_not_change_a_newer_row_here(
        [Values("a value", "a delete", "an increase", "its own value", "its own delete", "its own increase")] string here, [Values] bool opensFromASnapshot, [Values] bool says) => OneTurnAtATimeAsync(async () =>
    {
        var (it, batch, at) = await LeafThatWasGivenASlotAsync();
        var isOwn = here.StartsWith("its own", StringComparison.Ordinal);
        await CopyHereAsync(it, isOwn ? "an increase" : here, isOwn ? at : Later(at, 5), says);
        if (here == "its own value")
            await it.Leaf.Grain.SetAsync(it.Key, HeldAs(it, 16));
        else if (here == "its own delete")
            await it.Leaf.Grain.DeleteAsync(it.Key);
        else if (here == "its own increase")
            await it.WriteAsync(it.Key, 64);
        if (opensFromASnapshot)
        {
            await StoreSnapshotAsync(it);
            await OpenOnceMoreAsync(it);
        }

        LogWhatTheEndLeft(it, batch, Later(at, 2));
        it.Decide(batch);
        Log(it.Leaf, 0, BuildTerminal(batch, committed: true) with { ShardIndex = 1 });

        await ShowsInEveryWayAsync(it, here switch { "a value" or "its own value" => 16, "a delete" or "its own delete" => null, "its own increase" => 96, _ => 32 });
    });

    /// <summary>
    /// Over the copy of the very row that it was left in it counts, since it is newer: the value has replaced what the row held before, and what was added since is on top.
    /// </summary>
    [Test]
    public Task What_a_batchs_end_has_left_counts_over_the_copy_of_the_row_it_was_left_in([Values] bool isDelete, [Values] bool says) => OneTurnAtATimeAsync(async () =>
    {
        var (it, batch, at) = await LeafThatWasGivenASlotAsync();
        await CopyHereAsync(it, "an increase", Later(at, 1), says);
        if (isDelete)
            Log(it.Leaf, 1, BuildDelete(it.Key, treeId: MaterialiserTreeId) with { Timestamp = Later(at, 2), ShardIndex = 1, KnowsDeletes = true, DeleteScope = DeleteScope.NoneOpen });
        else
            LogWhatTheEndLeft(it, batch, Later(at, 2));
        await it.PadAsync();

        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(isDelete ? null : 36), "a backup");
        await OpenOnceMoreAsync(it);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(isDelete ? null : 36), "after an opening");
    });

    /// <summary>
    /// What the end left there has more than the copy here, and the end itself has not come here yet. The leaf reads the former owner's prepare and learns that the batch is
    /// decided: it shows what the batch wrote, and not the old value.
    /// </summary>
    [Test]
    public Task A_batch_that_has_ended_on_the_former_owner_only_is_shown_here_after_an_opening([Values] bool says) => OneTurnAtATimeAsync(async () =>
    {
        var (it, batch, at) = await LeafThatWasGivenASlotAsync();
        await it.Leaf.Grain.MarkSagaShadowAsync(batch, [it.Key]);
        await CopyHereAsync(it, "a value", Later(at, -5), says);
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, HeldAs(it, 4)) with { Timestamp = Later(at, 2), ShardIndex = 1, TransactionId = batch, KnowsDeletes = true, DeleteScope = DeleteScope.NoneOpen });
        it.Decide(batch);
        await StoreSnapshotAsync(it);
        await OpenOnceMoreAsync(it);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(4), "decided, and the end has not come here yet");

        it.LogCommit(batch);
        using (LatticeOriginalPrepareStampContext.With(new() { [it.Key] = at }))
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [it.Key] = HeldAs(it, 4) });
        await ShowsInEveryWayAsync(it, 4);
    });

    /// <summary>On the old row, 32, the batch's 4 has replaced what was older, and the increase stays on top.</summary>
    private static void LogWhatTheEndLeft(DeletedBatchLeaf it, Guid batch, HybridLogicalClock at)
    {
        var left = BuildCommittedSet(it.Key, HeldAs(it, 4)) with { Timestamp = at, ShardIndex = 1, TransactionId = batch, KnowsDeletes = true, DeleteScope = DeleteScope.NoneOpen };
        var shape = CrdtShape.ForGCounter();
        var sum = shape.DeserializeState(HeldAs(it, 4));
        shape.MergeDelta(sum, shape.DeserializeDelta(GCounterDeltaBytes("r32", 32)));
        Log(it.Leaf, 1, left);
        Log(it.Leaf, 1, left with
        {
            Value = shape.SerializeState(sum), Timestamp = at with { Counter = at.Counter + 1 }, JoinedAs = LatticeMergeMode.GCounter, BuildsOnDelete = at, DeleteScope = null,
        });
    }
}
