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
            Timestamp = stamp, ShardIndex = 2, DeleteScope = DeleteScope.NoneOpen,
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
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode, [Values] bool range, [Values] bool written, [Values] bool readBefore)
    {
        var it = new DeletedBatchLeaf(mode, range, 0, 1);
        await it.OpenAsync();
        if (written)
            await it.WriteAsync(it.Key, 1);
        var batch = Guid.NewGuid();
        await it.PrepareAsync(batch, 3);
        it.LogCommit(batch);
        if (readBefore)
            Assert.That(await it.Leaf.Grain.GetAsync(it.Key), Is.Not.Null, "precondition: a read shows it");

        await it.DeleteAsync();
        await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
        Assert.That(await it.ReadAsync(it.Key), Is.Null, "the open leaf");
        it.Leaf.Crash();

        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.Null, "the leaf after an opening");
    }
}
