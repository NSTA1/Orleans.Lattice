using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A move comes while two batches are open, and the end of the later one is told to the other shard first. All shards share the log, so a leaf that opens reads what that end brought there
/// ahead of the ends of its own shard, and must still come to what the open leaf shows (issue #7131).
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// 8, a batch that writes 4 or deletes the key, 32 more, and a batch that adds 2. The end of the second brings the 2 to the other shard before the first ends here. Added at once,
    /// they lifted the row above the first batch, whose end then took nothing away.
    /// </summary>
    [Test]
    public Task A_change_that_another_shard_tells_first_does_not_keep_what_an_older_batch_replaces([Values] bool deletes, [Values] bool isTheNewOwner) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = true };
        await it.OpenAsync();
        var (replaces, changes) = (Guid.NewGuid(), Guid.NewGuid());
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        // The first shard of the two, and the one that is told of the change.
        var (first, second) = isTheNewOwner ? (1, 0) : (0, 1);
        Log(it.Leaf, 1, ChangeOf(8) with { Timestamp = at, ShardIndex = first });
        Log(it.Leaf, 1, (deletes ? BuildPreparedDelete(replaces, it.Key) : BuildPreparedSet(replaces, it.Key, HeldAs(it, 4))) with { Timestamp = Later(at, 1), ShardIndex = first, PrepareStampOriginal = true });
        Log(it.Leaf, 1, ChangeOf(32) with { Timestamp = Later(at, 2), ShardIndex = first });
        Log(it.Leaf, 1, BuildPreparedSet(changes, it.Key, HeldAs(it, 2)) with
        {
            Timestamp = Later(at, 3), ShardIndex = first, PrepareStampOriginal = true, Delta = GCounterDeltaBytes("r2", 2), Mode = LatticeMergeMode.GCounter, BuildsOnDelete = HybridLogicalClock.Zero,
        });
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, HeldAs(it, 2)) with
        {
            Timestamp = Above(3), ShardIndex = second, TransactionId = changes, IsBackstop = true, IsMigrated = true, JoinedAs = LatticeMergeMode.GCounter,
        });
        var expected = deletes ? 34 : 38;
        if (isTheNewOwner)
        {
            // What the ends leave in the first shard, and the page that brings it here.
            var left = deletes ? HeldAs(it, 32) : Sum(4, 32);
            Log(it.Leaf, 1, BuildCommittedSet(it.Key, left) with { Timestamp = Above(2), ShardIndex = first, TransactionId = replaces, JoinedAs = LatticeMergeMode.GCounter, KnowsDeletes = true, BuildsOnDelete = Above(2) });
            Log(it.Leaf, 1, BuildCommittedSet(it.Key, deletes ? Sum(32, 2) : Sum(4, 32, 2)) with
            {
                Timestamp = Above(3), ShardIndex = first, TransactionId = changes, JoinedAs = LatticeMergeMode.GCounter, KnowsDeletes = true, BuildsOnDelete = Above(2),
            });
            Log(it.Leaf, 1, BuildCommittedSet(it.Key, deletes ? Sum(32, 2) : Sum(4, 32, 2)) with
            {
                Timestamp = Above(4), ShardIndex = second, IsMerge = true, IsMigrated = true, JoinedAs = LatticeMergeMode.GCounter, KnowsDeletes = true, BuildsOnDelete = Above(2), DeleteScope = DeleteScope.NoneOpen,
            });
        }

        foreach (var batch in new[] { replaces, changes })
        {
            Log(it.Leaf, 0, BuildTerminal(batch, committed: true) with { ShardIndex = first });
            it.Decide(batch);
        }

        await it.PadAsync();
        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(expected), "a backup");
        for (var i = 1; i <= 2; i++)
        {
            await OpenOnceMoreAsync(it);
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), $"after opening {i}");
        }

        HybridLogicalClock Above(int seconds) => TreeShardConsolidationGrain.JustAbove(Later(at, seconds));
        LatticeMutation ChangeOf(int amount) => BuildCommittedSet(it.Key, HeldAs(it, amount)) with { Value = null, Delta = GCounterDeltaBytes($"r{amount}", amount), Mode = LatticeMergeMode.GCounter };
        static byte[] Sum(params int[] parts) => GCounterState([.. parts.Select(static part => ($"r{part}", part))]);
    });

    /// <summary>
    /// The older batch's delete was replaced by a direct one before the change was made, so it takes nothing away and the change need not wait for its own end. The slot comes back with it, and it is still there after an opening.
    /// </summary>
    [Test]
    public Task A_change_that_another_shard_tells_first_stays_beside_a_batch_that_was_replaced_before_it() => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = true };
        await it.OpenAsync();
        var (deletes, changes) = (Guid.NewGuid(), Guid.NewGuid());
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        var (deleted, told) = (Later(at, 2), TreeShardConsolidationGrain.JustAbove(Later(at, 3)));
        Log(it.Leaf, 1, BuildPreparedDelete(deletes, it.Key) with { Timestamp = Later(at, 1), PrepareStampOriginal = true });
        Log(it.Leaf, 1, BuildDelete(it.Key, treeId: MaterialiserTreeId) with { Timestamp = deleted, DeleteScope = new() { OpenBatches = [deletes] } });
        Log(it.Leaf, 1, BuildPreparedSet(changes, it.Key, HeldAs(it, 2)) with
        {
            Timestamp = Later(at, 3), PrepareStampOriginal = true, Delta = GCounterDeltaBytes("r2", 2), Mode = LatticeMergeMode.GCounter, BuildsOnDelete = deleted,
        });
        var row = BuildCommittedSet(it.Key, HeldAs(it, 2)) with { Timestamp = told, JoinedAs = LatticeMergeMode.GCounter, BuildsOnDelete = deleted };
        Log(it.Leaf, 1, row with { ShardIndex = 1, TransactionId = changes, IsBackstop = true, IsMigrated = true });
        Log(it.Leaf, 1, row with { IsMerge = true, KnowsDeletes = true, DeleteScope = new() { OpenBatches = [deletes] } });
        foreach (var batch in new[] { changes, deletes })
        {
            Log(it.Leaf, 0, BuildTerminal(batch, committed: true));
            it.Decide(batch);
        }

        await it.PadAsync();
        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(2), "a backup");
        for (var i = 1; i <= 2; i++)
        {
            await OpenOnceMoreAsync(it);
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(2), $"after opening {i}");
        }
    });

    /// <summary>
    /// The slot went to another shard with a batch's delete, or value (4), open. The batch ended there, a later one's 2 was added, and the slot is back. This shard has logged only the prepare. The other's row stands after the batch:
    /// the end does not take the row away, as a write of this shard would. The row says so by what it stands on, or because the batch has left it itself, also in a tree that declares a counter.
    /// </summary>
    [Test]
    public async Task A_batchs_end_leaves_the_row_that_came_after_it_in_another_shard(
        [Values("the delete is under it", "the value is under it", "the value left it", "the value left it, declared")] string row, [Values("opens from the log", "is folded")] string how)
    {
        var isDeclared = row.EndsWith("declared");
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = !isDeclared };
        await it.OpenAsync();
        var (replaces, changes) = (Guid.NewGuid(), Guid.NewGuid());
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        var deletes = row.StartsWith("the delete");
        Log(it.Leaf, 1, (deletes ? BuildPreparedDelete(replaces, it.Key) : BuildPreparedSet(replaces, it.Key, HeldAs(it, 4))) with { Timestamp = at, PrepareStampOriginal = true });
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, deletes ? HeldAs(it, 2) : GCounterState(("r4", 4), ("r2", 2))) with
        {
            Timestamp = Later(at, 5), ShardIndex = 1, TransactionId = row.Contains("left") ? replaces : changes, IsBackstop = true, IsMigrated = true, JoinedAs = LatticeMergeMode.GCounter,
            BuildsOnDelete = row.Contains("under") ? at : null,
        });
        Log(it.Leaf, 0, BuildTerminal(replaces, committed: true));
        it.Decide(replaces);

        Assert.That(how == "is folded" ? await FoldFromStartAsync(it) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(deletes ? 2 : 6));
    }
    /// <summary>
    /// A batch deletes the key, a later one increases it by 2, and both are passed on to this shard with the slot. The old owner hears of the later one's end first and logs what that leaves. Then this shard logs both ends. The
    /// increase was prepared here, so the row is this shard's own. The tree declares a counter: the older delete goes by its stamp and leaves the row alone.
    /// </summary>
    [Test]
    public async Task A_change_whose_end_another_shard_told_first_is_not_taken_away_by_an_older_delete(
        [Values] bool isDeleteEndedFirst, [Values("opens from the log", "opens from a snapshot", "is folded")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0);
        await it.OpenAsync();
        var (deletes, changes) = (Guid.NewGuid(), Guid.NewGuid());
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        foreach (var shard in new[] { 1, 0 })
        {
            Log(it.Leaf, 1, BuildPreparedDelete(deletes, it.Key) with { Timestamp = at, ShardIndex = shard, PrepareStampOriginal = true });
            Log(it.Leaf, 1, BuildPreparedSet(changes, it.Key, HeldAs(it, 2)) with
            {
                Timestamp = Later(at, 3), ShardIndex = shard, PrepareStampOriginal = true, Delta = GCounterDeltaBytes("r2", 2), Mode = LatticeMergeMode.GCounter, BuildsOnDelete = HybridLogicalClock.Zero,
            });
        }

        Log(it.Leaf, 1, BuildCommittedSet(it.Key, HeldAs(it, 2)) with { Timestamp = Later(at, 9), ShardIndex = 1, TransactionId = changes, IsBackstop = true, JoinedAs = LatticeMergeMode.GCounter });
        foreach (var batch in isDeleteEndedFirst ? new[] { deletes, changes } : [changes, deletes])
        {
            Log(it.Leaf, 0, BuildTerminal(batch, committed: true));
            it.Decide(batch);
        }

        await it.PadAsync();
        Assert.That(how == "is folded" ? await FoldFromStartAsync(it) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(2));
    }
    /// <summary>
    /// The batch's change was passed on to this shard, its end has added it to the row, and then the key was deleted. The leaf has opened during the move, so the end's record says nothing of deletes, and the delete does not
    /// know the prepare. The change is in the row that the delete removed all the same, and a backup that reads the end later must not add it once more.
    /// </summary>
    [Test]
    public Task A_change_that_was_deleted_after_its_end_does_not_come_back_with_a_backup([Values] bool knowsDeletes) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = true };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        await it.PadAsync();
        var changed = BuildCommittedSet(it.Key, HeldAs(it, 4)) with { Timestamp = TreeShardConsolidationGrain.JustAbove(at), TransactionId = batch, IsBackstop = true, IsMigrated = true, JoinedAs = LatticeMergeMode.GCounter, KnowsDeletes = knowsDeletes };
        Log(it.Leaf, 1, BuildPreparedSet(batch, it.Key, HeldAs(it, 4)) with { Timestamp = at, IsMigrated = true, PrepareStampOriginal = true, Delta = GCounterDeltaBytes("r4", 4), Mode = LatticeMergeMode.GCounter });
        Log(it.Leaf, 1, changed);
        Log(it.Leaf, 1, BuildDelete(it.Key, treeId: MaterialiserTreeId) with { Timestamp = Later(at, 5), DeleteScope = new() { CarriedPreparesUpTo = [0, 0] } });
        Log(it.Leaf, 0, BuildTerminal(batch, committed: true));
        it.Decide(batch);

        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null), Is.Null);
    });

    /// <summary>
    /// A resize brings the row twice, first while a batch is open on it. The other shard's end of the batch lies in the partition that is read last, and is applied before this shard's own, which waits in the ledger. A snapshot
    /// between the two claimed the own end, but still named the batch: no opening read the end again, and the key was refused for good.
    /// </summary>
    [Test]
    public Task A_batch_named_by_a_copied_row_is_over_after_its_own_end_also_with_a_snapshot_between_the_ends() => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = true };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        var page = BuildCommittedSet(it.Key, HeldAs(it, 10)) with { Timestamp = at, IsMerge = true, IsMigrated = true, JoinedAs = LatticeMergeMode.GCounter, KnowsDeletes = true };
        Log(it.Leaf, 1, page with { DeleteScope = new() { OpenBatches = [batch] } });
        Log(it.Leaf, 1, BuildTerminal(batch, committed: true) with { ShardIndex = 1 });
        Log(it.Leaf, 1, page with { DeleteScope = DeleteScope.NoneOpen });
        Log(it.Leaf, 0, BuildTerminal(batch, committed: true) with { EndsAllKeys = true });
        it.Decide(batch);
        // The leaf reads the partition with the most records last.
        for (var i = 30; i < 60; i++)
            await it.WriteAsync(DeferredWorkKey(1, i), 1);
        for (var i = 1; i <= 3; i++)
        {
            await OpenOnceMoreAsync(it);
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(10), $"after opening {i}");
        }
    });

    /// <summary>
    /// A key has moved twice, and a batch was open only during the first move. The leaf that has it now also reads what the shard between was sent, with the batch named as open. That is not so here, and no end comes to this
    /// shard, so the key was refused for good.
    /// </summary>
    [Test]
    public Task A_batch_that_was_open_on_another_shard_when_it_took_the_key_is_not_open_here() => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = true };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        var page = BuildCommittedSet(it.Key, HeldAs(it, 4)) with { Timestamp = at, IsMerge = true, IsMigrated = true, JoinedAs = LatticeMergeMode.LwwRegister, KnowsDeletes = true };
        Log(it.Leaf, 1, page with { ShardIndex = 1, DeleteScope = new() { OpenBatches = [batch] } });
        Log(it.Leaf, 1, BuildTerminal(batch, committed: true) with { ShardIndex = 1 });
        Log(it.Leaf, 1, page with { Timestamp = Later(at, 1), Value = HeldAs(it, 10), JoinedAs = LatticeMergeMode.GCounter });
        it.Decide(batch);
        await it.PadAsync();
        for (var i = 1; i <= 2; i++)
        {
            await OpenOnceMoreAsync(it);
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(10), $"after opening {i}");
        }
    });

    /// <summary>
    /// A resize sends the key's row to the new tree while a batch is decided and its end is still on its way. The row has the change then, and does not name the batch: as open the new tree would refuse every read of the key
    /// until the end comes. Any other reader gets the row as it is, and nothing is applied.
    /// </summary>
    [Test]
    public Task A_row_that_a_resize_sends_on_has_the_change_of_a_decided_batch([Values] bool isMirrored) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 4);
        var batch = Guid.NewGuid();
        await StageOnAsync(it.Leaf.Grain, batch, 2, it.Key);
        it.Decide(batch);
        using var scope = isMirrored ? LatticeMirroredRowContext.BeginScope() : null;

        var row = await it.Leaf.Grain.GetRawEntryAsync(it.Key);

        Assert.That(row, Is.Not.Null);
        Assert.That((it.Decode(row!.Value.Value!), row.Value.OpenChanges!.Length), Is.EqualTo(isMirrored ? (6, 0) : (4, 1)));
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(6));
    });
}
