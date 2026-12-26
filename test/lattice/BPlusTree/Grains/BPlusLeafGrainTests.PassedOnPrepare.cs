using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A batch of another cluster is prepared at the source's stamp and is never marked, so a split passes
/// it on to the new shard (this leaf) unmarked. Both shards keep its value at the source's stamp, and
/// until the shard map changes only the old shard takes writes: its rows have to win here (issue #7065).
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>The batch of another cluster, as the old shard passes it on or as it is routed to this shard.</summary>
    private static async Task PrepareReplicatedAsync(DeletedBatchLeaf it, Guid batch, HybridLogicalClock at, bool passedOn, bool delete = false)
    {
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        if (!passedOn)
            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
        using var stamp = LatticeHlcOverrideContext.With(at);
        using var origin = LatticeOriginContext.With("cluster-a");
        if (!delete)
        {
            await PrepareAsync(it.Leaf.Grain, batch, [3], it.Key);
            return;
        }

        LatticeTransactionContext.Set(batch);
        try
        {
            using var prepared = LatticePreparedContext.BeginScope();
            await it.Leaf.Grain.DeleteAsync(it.Key);
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }
    }

    private static Task CopyFromOldShardAsync(DeletedBatchLeaf it, HybridLogicalClock at, byte? value) =>
        it.Leaf.Grain.MergeManyAsync(
            new() { [it.Key] = value is { } v ? LwwValue<byte[]>.Create([v], at) : LwwValue<byte[]>.Tombstone(at) }, isCrossShardMigration: true);

    private static void LogRangeDeleteOfOldShard(DeletedBatchLeaf it, int partition, HybridLogicalClock at, bool scoped) =>
        Log(it.Leaf, partition, BuildDeleteRange(it.RangeStart, it.Neighbour + "\0", at.WallClockTicks, treeId: MaterialiserTreeId) with
        {
            Timestamp = at, ShardIndex = 1, DeleteScope = scoped ? DeleteScope.NoneOpen : null, MatchedKeys = scoped ? [it.Key, it.Neighbour] : null,
        });

    [Test]
    public async Task What_the_old_shard_deletes_or_writes_after_a_batch_it_passed_on_counts_here(
        [Values("range delete", "write")] string later, [Values] bool copiedRowUnder, [Values(0, 1)] int rangeIn, [Values] bool scoped,
        [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        if (later == "write" && (rangeIn == 1 || scoped))
            Assert.Ignore("no range delete");
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, rangeIn, 1) { Undeclared = true };
        await it.OpenAsync();
        if (copiedRowUnder)
            await CopyFromOldShardAsync(it, HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), 2);
        var batch = Guid.NewGuid();
        await PrepareReplicatedAsync(it, batch, HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), passedOn: true);
        await it.CommitAsync(batch);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(3), "precondition: the batch is there");

        var at = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()) with { Counter = 100 };
        if (later == "range delete")
            LogRangeDeleteOfOldShard(it, rangeIn, at, scoped);
        await CopyFromOldShardAsync(it, at, later == "write" ? (byte)7 : null);

        int? expected = later == "write" ? 7 : null;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected));
    }

    /// <summary>The value of the batch wins over what is older on the old shard, in either order of arrival.</summary>
    [Test]
    public async Task A_batch_that_was_passed_on_and_the_old_shards_rows_are_ordered_by_their_stamps(
        [Values] bool copyFirst, [Values] bool copyIsNewer, [Values] bool copyIsDelete, [Values] bool batchDeletes, [Values] bool reopen)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: false, 0, 1) { Undeclared = true };
        await it.OpenAsync();
        var stamp = await NextStampAsync(it, lagging: false);
        var batch = Guid.NewGuid();
        await PrepareReplicatedAsync(it, batch, Steps(stamp, 2), passedOn: true, batchDeletes);
        Task CopyAsync() => CopyFromOldShardAsync(it, Steps(stamp, copyIsNewer ? 3 : 1), copyIsDelete ? null : (byte)7);
        if (copyFirst)
            await CopyAsync();
        await it.CommitAsync(batch);
        if (!copyFirst)
            await CopyAsync();
        if (reopen)
        {
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }

        int? expected = copyIsNewer ? (copyIsDelete ? null : 7) : batchDeletes ? null : 3;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected));
    }

    /// <summary>A batch that was routed to this shard, and a write it took itself, are not the old shard's to delete.</summary>
    [Test]
    public async Task What_was_routed_to_this_shard_stays_under_the_old_shards_delete(
        [Values] bool writtenHereAfterwards, [Values(0, 1)] int rangeIn, [Values] bool scoped, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, rangeIn, 1) { Undeclared = true };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        await PrepareReplicatedAsync(it, batch, HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), passedOn: writtenHereAfterwards);
        await it.CommitAsync(batch);
        if (writtenHereAfterwards)
            await it.WriteAsync(it.Key, 5);
        var at = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()) with { Counter = 100 };
        LogRangeDeleteOfOldShard(it, rangeIn, at, scoped);
        await CopyFromOldShardAsync(it, at, value: null);
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(writtenHereAfterwards ? 5 : 3));
    }

    /// <summary>
    /// The old shard also leaves a marker here that blocks a copied row until the batch has ended. It can
    /// arrive after the end, and must not block the key then.
    /// </summary>
    [Test]
    public async Task A_batch_that_was_passed_on_is_readable_once_it_has_ended(
        [Values("before the end", "after the end", "after another opening")] string marker, [Values] bool copiedRowUnder, [Values] bool reopen)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: false, 0, 1) { Undeclared = true };
        await it.OpenAsync();
        if (copiedRowUnder)
            await CopyFromOldShardAsync(it, HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), 2);
        var batch = Guid.NewGuid();
        await PrepareReplicatedAsync(it, batch, HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), passedOn: true);
        if (marker == "before the end")
            await it.Leaf.Grain.MarkSagaShadowAsync(batch, [it.Key]);
        await it.CommitAsync(batch);
        if (marker == "after another opening")
        {
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }

        if (marker != "before the end")
            await it.Leaf.Grain.MarkSagaShadowAsync(batch, [it.Key]);
        if (reopen)
        {
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(3));
    }
}
