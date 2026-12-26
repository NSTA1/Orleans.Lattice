using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A range delete removes the keys it finds on a leaf, and nothing else. What it did not find stays, also
/// when it arrives later with an older stamp: the open leaf shows it, and so does the leaf after an opening.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>The key has no row when the range delete comes. Its value arrives afterwards, with a stamp from before (issue #7057).</summary>
    [Test]
    public async Task What_arrives_after_a_range_delete_with_an_older_stamp_is_there_after_an_opening_too(
        [Values("a copied row", "a copied counter", "a late replicated write", "a batch of another cluster")] string what,
        [ValueSource(nameof(WaysToReadTheLog))] string how, [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast)
    {
        var counter = what == "a copied counter";
        var it = new DeletedBatchLeaf(counter ? LatticeMergeMode.GCounter : LatticeMergeMode.LwwRegister, range: true, rangeIn, readLast) { Undeclared = counter };
        await it.OpenAsync();
        var row = counter
            ? await RowOfAnotherShardAsync(it, 3)
            : LwwValue<byte[]>.Create([3], HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()));
        await it.DeleteAsync();
        Assert.That(await it.ReadAsync(it.Neighbour), Is.Null, "precondition: the delete found the other key");
        switch (what)
        {
            case "a late replicated write":
                row = LwwValue<byte[]>.Create([3], new() { WallClockTicks = DateTime.UtcNow.AddMinutes(-10).Ticks }) with { OriginClusterId = "cluster-a" };
                await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row });
                break;
            case "a batch of another cluster":
                var batch = Guid.NewGuid();
                await PrepareReplicatedAsync(it, batch, row.Timestamp, passedOn: false);
                await it.CommitAsync(batch);
                break;
            default:
                await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row }, isCrossShardMigration: true);
                break;
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(3), "precondition: the open leaf");
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(3));
    }

    /// <summary>
    /// A write that brings its stamp along arrives just after the range delete, and a snapshot was stored
    /// between the two (issue #7046). Whatever the open leaf shows, it shows after an opening.
    /// </summary>
    [Test]
    public async Task A_write_with_a_stamp_from_before_a_range_delete_reads_the_same_after_an_opening(
        [Values] bool snapshotBetween, [Values(0, 1)] int rangeIn)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, rangeIn, 1);
        await it.OpenAsync();
        var stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        await it.DeleteAsync();
        if (snapshotBetween)
        {
            await StoreSnapshotAsync(it);
            it.Leaf.Stored!.SnapshotOffsetsByPartition = [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset)];
            it.Leaf.Stored.SnapshotOffset = it.Leaf.Stored.SnapshotOffsetsByPartition[0];
        }

        using (LatticeHlcOverrideContext.With(stamp))
            await it.WriteAsync(it.Key, 3);
        var shown = await it.ReadAsync(it.Key);
        it.Leaf.Crash();

        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(shown));
    }

    /// <summary>
    /// A counter was increased on shard 1 with a stamp below a range delete of shard 2, which had nothing of
    /// it. A split of shard 1 then copied it here. Shard 2's delete says nothing about it (issue #7054).
    /// </summary>
    [Test]
    public async Task A_copied_counter_keeps_its_amount_under_a_third_shards_range_delete(
        [Values] bool undeclared, [ValueSource(nameof(WaysToReadTheLog))] string how, [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, rangeIn, readLast) { Undeclared = undeclared };
        await it.OpenAsync();
        var row = await RowOfAnotherShardAsync(it, 3);
        // As a batch that overlaps the split does, so that the leaf knows it holds a counter.
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row }, isCrossShardMigration: true);
        var stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()) with { Counter = 100 };
        Log(it.Leaf, rangeIn, BuildDeleteRange(it.RangeStart, it.Neighbour + "\0", stamp.WallClockTicks, treeId: MaterialiserTreeId) with
        {
            Timestamp = stamp, ShardIndex = 2, DeleteScope = DeleteScope.NoneOpen, MatchedKeys = [it.RangeStart],
        });
        await it.PadAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(3), "precondition: the open leaf");

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(3));
    }

    /// <summary>A range delete finds neither a deleted nor an expired row, so an opening leaves both as they were (issue #7063).</summary>
    [Test]
    public async Task A_row_that_was_deleted_or_expired_before_a_range_delete_is_the_same_after_an_opening(
        [Values] bool expired, [Values("opens from the log", "opens from a snapshot that claims less")] string how, [Values(0, 1)] int rangeIn)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, rangeIn, 1);
        await it.OpenAsync();
        if (expired)
        {
            await it.Leaf.Grain.SetAsync(it.Key, [3], DateTimeOffset.UtcNow.AddMilliseconds(20).UtcTicks);
            await Task.Delay(50);
        }
        else
        {
            await it.WriteAsync(it.Key, 3);
            await it.Leaf.Grain.DeleteAsync(it.Key);
        }

        await it.DeleteAsync();
        await it.PadAsync();
        var held = it.Leaf.Grain.EntriesForTest[it.Key];

        await ReadAfterAsync(it, how, it.Key);

        var opened = it.Leaf.Grain.EntriesForTest[it.Key];
        Assert.That((opened.IsTombstone, opened.Timestamp), Is.EqualTo((held.IsTombstone, held.Timestamp)));
    }

    /// <summary>
    /// A batch is committed, and its end has not reached the leaf yet. A read shows its value already,
    /// so a delete that comes then removes it (issue #7136).
    /// </summary>
    [Test]
    public async Task A_delete_removes_what_a_batch_had_committed_before_its_end_arrived(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode, [Values] bool range, [Values] bool written,
        [Values] bool readBefore, [Values(0, 1, 2)] int endsWithValues)
    {
        var it = new DeletedBatchLeaf(mode, range, 0, 1);
        await it.OpenAsync();
        if (written)
            await it.WriteAsync(it.Key, 1);
        var batch = Guid.NewGuid();
        await it.PrepareAsync(batch, 3);
        var stamp = await it.Leaf.Grain.GetClockAsync();
        it.LogCommit(batch);
        if (readBefore)
            Assert.That(await it.Leaf.Grain.GetAsync(it.Key), Is.Not.Null, "precondition: a read shows it");

        await it.DeleteAsync();
        if (endsWithValues == 0)
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
        for (var i = 0; i < endsWithValues; i++)
        {
            // What the batch's end brings: the value with the stamp of its prepare, or a counter as it was staged.
            var value = it.IsPlain ? [3] : written ? GCounterState(("r1", 1), ("r3", 3)) : GCounterState(("r3", 3));
            using (it.IsPlain ? LatticeOriginalPrepareStampContext.With(new() { [it.Key] = stamp }) : null)
                await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [it.Key] = value });
        }

        Assert.That(await it.ReadAsync(it.Key), Is.Null, "the open leaf");
        it.Leaf.Crash();

        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.Null, "the leaf after an opening");
    }

    private static async Task<List<LatticeMutation>> LoggedAsync(DeferredWorkLeaf leaf)
    {
        var records = new List<LatticeMutation>();
        foreach (var wal in leaf.Wal)
        {
            wal.MaxRecordsPerSlice = 10_000;
            records.AddRange((await wal.Coordinator.ReadSliceAsync(-1, wal.NewestOffset, 10_000)).Select(static entry => entry.Mutation));
        }

        return records;
    }

    /// <summary>
    /// The store of the log takes no more than 64 KiB for one record, so a long list is spread over several.
    /// They are one range delete all the same, and an opening that finds no rows still leaves every key deleted.
    /// </summary>
    [Test]
    public async Task A_range_delete_with_long_keys_is_logged_in_records_that_can_be_stored()
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, 0, 1);
        await it.OpenAsync();
        string[] keys = [.. Enumerable.Range(0, 30).Select(static i => $"long-{i:D2}-{new string('x', 3000)}")];
        foreach (var key in keys)
            await it.WriteAsync(key, 1);

        var result = await it.Leaf.Grain.DeleteRangeAsync("long-", "long.");

        var records = (await LoggedAsync(it.Leaf)).Where(static record => record.Kind == MutationKind.DeleteRange).ToList();
        Assert.Multiple(() =>
        {
            Assert.That(result.Deleted, Is.EqualTo(30));
            Assert.That(records.SelectMany(static record => record.MatchedKeys!), Is.EquivalentTo(keys));
            Assert.That(records.Select(static record => record.MatchedKeys!.Sum(static key => key.Length)), Has.All.LessThanOrEqualTo(WalRecordBuilder.MaxListedKeyBytes));
            Assert.That(records.Select(static record => record.Timestamp).Distinct(), Has.Exactly(1).Items);
        });
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That(await it.Leaf.Grain.CountAsync("long-", "long."), Is.Zero);
    }

    [Test]
    public void A_list_of_keys_is_cut_only_where_it_gets_too_long()
    {
        List<string> few = ["a", "b"];
        string[] many = [new('x', 20_000), new('y', 20_000), new('\u00e4', 40_000), "z", new('z', 32_767)];

        Assert.That(WalRecordBuilder.ListsForDeleteRange(few).Single(), Is.SameAs(few));
        Assert.That(
            WalRecordBuilder.ListsForDeleteRange([.. many]).Select(static keys => keys.Count),
            Is.EqualTo(new[] { 1, 1, 1, 2 }), "a key that is too long by itself is alone");
    }

    /// <summary>
    /// A leaf that opens holds range deletes back in its own row until it has read everything. Of the keys they
    /// list it keeps its own, or a few large deletes would make the row too large to be stored.
    /// </summary>
    [Test]
    public async Task A_leaf_that_opens_keeps_only_its_own_keys_of_a_range_delete_it_holds_back([Values] bool namesOwnKey)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, 0, 1);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 3);
        await it.PadAsync();
        it.Leaf.EditRow(static row => row.HighKeyExclusive = "zz");
        it.Leaf.Crash();
        List<string> others = [.. Enumerable.Range(0, 5000).Select(static i => $"zz-of-another-leaf-{i:D5}")];
        Log(it.Leaf, 0, BuildDeleteRange(it.RangeStart, "zzz", DateTimeOffset.UtcNow.UtcTicks, treeId: MaterialiserTreeId) with
        {
            MatchedKeys = namesOwnKey ? [it.Key, .. others] : others, DeleteScope = DeleteScope.NoneOpen,
        });
        var held = new List<int>();
        it.Leaf.OnRowWrite = () => held.AddRange((it.Leaf.State.State.UnresolvedReplayWork ?? [])
            .Where(static entry => entry.Mutation.Kind == MutationKind.DeleteRange).Select(static entry => entry.Mutation.MatchedKeys!.Count));

        await it.Leaf.ActivateAsync();

        Assert.That(held, namesOwnKey ? Is.Not.Empty.And.All.EqualTo(1) : Is.Empty);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(namesOwnKey ? null : 3));
        Assert.That(it.Leaf.Grain.EntriesForTest.Keys, Has.None.StartsWith("zz-of-another-leaf-"));
    }

    /// <summary>
    /// What a peer's range delete removes arrives as tombstones with one stamp. The leaf logs them as the range
    /// delete they are, and a write from before it that arrives afterwards stays deleted (issue #7055).
    /// </summary>
    [Test]
    public async Task Tombstones_of_one_range_delete_are_logged_as_one_record([Values] bool oneStamp)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, 0, 1);
        await it.OpenAsync();
        var stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        LwwValue<byte[]> Tombstone(int step) => LwwValue<byte[]>.Tombstone(stamp with { Counter = stamp.Counter + (oneStamp ? 0 : step) }) with { OriginClusterId = "cluster-a" };
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Neighbour] = Tombstone(1), [it.Key] = Tombstone(2) });

        var records = (await LoggedAsync(it.Leaf)).Where(static record => record.IsTombstone).ToList();
        Assert.That(records.Select(static record => record.Kind), oneStamp ? Is.EqualTo(new[] { MutationKind.DeleteRange }) : Is.EqualTo(new[] { MutationKind.Delete, MutationKind.Delete }));
        Assert.That(records.Select(static record => (record.IsMerge, record.OriginClusterId)), Has.All.EqualTo((true, "cluster-a")));
        if (oneStamp)
            Assert.That(records[0].MatchedKeys, Is.EqualTo(new[] { it.Key, it.Neighbour }.Order(StringComparer.Ordinal)));
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = LwwValue<byte[]>.Create([9], stamp with { WallClockTicks = stamp.WallClockTicks - 1 }) with { OriginClusterId = "cluster-a" } });
        it.Leaf.Crash();

        await it.Leaf.ActivateAsync();

        Assert.That((await it.ReadAsync(it.Key), await it.ReadAsync(it.Neighbour)), Is.EqualTo(((int?)null, (int?)null)));
    }

    /// <summary>
    /// A peer's range delete removes a counter, which is increased here afterwards. An opening applies the
    /// delete after the increase, and what a batch had staged before the delete and committed after it counts too.
    /// </summary>
    [Test]
    public async Task A_counter_that_a_peers_range_delete_removed_holds_what_came_after_it(
        [Values] bool undeclared, [Values] bool batchOpen, [ValueSource(nameof(WaysToReadTheLog))] string how, [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast)
    {
        if (undeclared && batchOpen)
            Assert.Ignore("a tree without a declared kind takes no batch of counter changes, #7094");
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, rangeIn, readLast) { Undeclared = undeclared };
        await it.OpenAsync();
        await it.WriteAsync(it.RangeStart, 1);
        await it.WriteAsync(it.Key, 5);
        var batch = Guid.NewGuid();
        if (batchOpen)
            await it.PrepareAsync(batch, 2);
        var tombstone = LwwValue<byte[]>.Tombstone(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync())) with { OriginClusterId = "cluster-a" };
        await it.Leaf.Grain.MergeManyAsync(new() { [it.RangeStart] = tombstone, [it.Key] = tombstone });
        await it.WriteAsync(it.Key, 3);
        if (batchOpen)
            await it.CommitAsync(batch);
        var expected = batchOpen ? 5 : 3;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "precondition: the open leaf");
        Assert.That((await LoggedAsync(it.Leaf)).Count(static record => record.Kind == MutationKind.DeleteRange), Is.EqualTo(1), "precondition: one record");
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected));
    }

    /// <summary>The leaf had nothing in the range, and its clock is behind the delete's stamp. What is written next comes after it.</summary>
    [Test]
    public async Task A_range_delete_that_finds_nothing_still_moves_the_leafs_clock()
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, 0, 1);
        await it.OpenAsync();
        var clock = await it.Leaf.Grain.GetClockAsync();
        var issued = clock with { WallClockTicks = clock.WallClockTicks + TimeSpan.TicksPerHour };

        using (LatticeHlcOverrideContext.With(issued))
            Assert.That((await it.Leaf.Grain.DeleteRangeAsync("zz", "zzz")).Deleted, Is.Zero);
        await it.WriteAsync(it.Key, 3);

        Assert.That(it.Leaf.Grain.EntriesForTest[it.Key].Timestamp, Is.GreaterThan(issued));
        Assert.That((await LoggedAsync(it.Leaf)).Where(static record => record.Kind == MutationKind.DeleteRange), Is.Empty);
    }
}
