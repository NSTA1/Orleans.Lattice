using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Another cluster's batch changes a counter and is open when its key moves to a new shard (this leaf). The old shard passes the prepare on, and then the
/// rows that it writes until the shard map changes. What it writes or deletes once the batch has ended replaces the batch's change here too, whichever
/// clock is ahead, and an opening that reads the batch's end last finds the same.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static async Task PassOnChangeOfPeerAsync(DeletedBatchLeaf it, Guid batch, HybridLogicalClock at, int amount, bool isRoutedHere = false)
    {
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        if (isRoutedHere)
            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
        using var origin = LatticeOriginContext.With("peer");
        using var stamp = LatticeHlcOverrideContext.With(at);
        using var delta = LatticeDeltaContext.With(GCounterDeltaBytes($"r{amount}", amount));
        using var kind = LatticeStagedKindContext.With(it.Key, LatticeMergeMode.GCounter);
        await PrepareAsync(it.Leaf.Grain, batch, "staged"u8.ToArray(), it.Key);
    }

    private static async Task EndOfPeersBatchAsync(DeletedBatchLeaf it, Guid batch)
    {
        using var origin = LatticeOriginContext.With("peer");
        await it.CommitAsync(batch);
    }

    /// <summary>The leaf, and what the old shard's clock shows while this leaf's is <paramref name="aheadBy"/> seconds ahead of it.</summary>
    private static async Task<(DeletedBatchLeaf It, HybridLogicalClock OldShard)> LeafOfANewShardAsync(bool undeclared, int aheadBy)
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared);
        await it.OpenAsync();
        var clock = await it.Leaf.Grain.GetClockAsync();
        if (aheadBy > 0)
        {
            using var ahead = LatticeHlcOverrideContext.With(clock with { WallClockTicks = clock.WallClockTicks + TimeSpan.FromSeconds(aheadBy).Ticks });
            await it.WriteAsync(it.Neighbour, 2);
        }

        return (it, HybridLogicalClock.Tick(clock with { WallClockTicks = clock.WallClockTicks + TimeSpan.FromSeconds(Math.Max(0, -aheadBy)).Ticks }));
    }

    private static HybridLogicalClock Later(HybridLogicalClock stamp, int seconds) => stamp with { WallClockTicks = stamp.WallClockTicks + TimeSpan.FromSeconds(seconds).Ticks };

    private static Task CopyFromOldShardAsync(DeletedBatchLeaf it, LwwValue<byte[]> row, HybridLogicalClock? deletedUpTo, params Guid[] open) =>
        CopyBatch.SendAsync(new LwwEntry(it.Key, row) { DeletedUpTo = deletedUpTo, OpenChanges = open }, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));

    [Test]
    public async Task A_delete_on_the_old_shard_removes_a_change_that_has_ended_and_only_that(
        [Values] bool isDeletedAfterTheEnd, [Values(-10, 0, 10)] int aheadBy, [Values] bool undeclared, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (it, at) = await LeafOfANewShardAsync(undeclared, aheadBy);
        var batch = Guid.NewGuid();
        await PassOnChangeOfPeerAsync(it, batch, at, 8);
        if (isDeletedAfterTheEnd)
            await EndOfPeersBatchAsync(it, batch);
        await CopyFromOldShardAsync(it, LwwValue<byte[]>.Tombstone(Later(at, 1)), deletedUpTo: null, isDeletedAfterTheEnd ? [] : [batch]);
        if (!isDeletedAfterTheEnd)
            await EndOfPeersBatchAsync(it, batch);

        int? expected = isDeletedAfterTheEnd ? null : 8;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected));
    }

    [Test]
    public async Task A_plain_value_on_the_old_shard_replaces_a_change_that_has_ended(
        [Values(-10, 0, 10)] int aheadBy, [Values] bool isCopiedAgain, [Values] bool isCounterCopiedBefore, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (it, at) = await LeafOfANewShardAsync(undeclared: true, aheadBy);
        if (isCounterCopiedBefore)
        {
            var counter = new LwwEntry(it.Key, LwwValue<byte[]>.Create(await PlainAsync(LatticeMergeMode.GCounter, 16), at), LatticeMergeMode.GCounter) { DeletedUpTo = default(HybridLogicalClock) };
            await CopyBatch.SendAsync(counter, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
            at = HybridLogicalClock.Tick(at);
        }

        var batch = Guid.NewGuid();
        await PassOnChangeOfPeerAsync(it, batch, at, 8);
        await EndOfPeersBatchAsync(it, batch);
        // The bytes are those of a counter, or an opening could not add the change to them.
        var row = LwwValue<byte[]>.Create(await PlainAsync(LatticeMergeMode.GCounter, 7), Later(at, 1));
        for (var copy = 0; copy < (isCopiedAgain ? 2 : 1); copy++)
            await CopyFromOldShardAsync(it, row, deletedUpTo: row.Timestamp);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(7), "the open leaf");
        await it.PadAsync();
        Assert.That(it.Decode(FoldOf(it.Leaf.Wal, it.Key, clusterId: null)!), Is.EqualTo(7), "a backup of the whole log");
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(7));
    }

    /// <summary>The same for a batch of this cluster, whose change the old shard passes on with the stamp it gave.</summary>
    [Test]
    public async Task What_the_old_shard_deletes_or_writes_replaces_a_change_of_its_own_that_has_ended(
        [Values] bool isDelete, [Values] bool isAfterTheEnd, [Values(-10, 0, 10)] int aheadBy, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (it, at) = await LeafOfANewShardAsync(undeclared: true, aheadBy);
        var batch = Guid.NewGuid();
        using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
        using (LatticeOriginalPrepareStampContext.With(new() { [it.Key] = at }))
        using (LatticeDeltaContext.With(GCounterDeltaBytes("r8", 8)))
        using (LatticeStagedKindContext.With(it.Key, LatticeMergeMode.GCounter))
            await PrepareAsync(it.Leaf.Grain, batch, GCounterState(("r8", 8)), it.Key);
        if (isAfterTheEnd)
            await it.CommitAsync(batch);
        var row = isDelete ? LwwValue<byte[]>.Tombstone(Later(at, 1)) : LwwValue<byte[]>.Create(await PlainAsync(LatticeMergeMode.GCounter, 7), Later(at, 1));
        await CopyFromOldShardAsync(it, row, isDelete ? null : row.Timestamp, isAfterTheEnd ? [] : [batch]);
        if (!isAfterTheEnd)
            await it.CommitAsync(batch);

        var sum = (isDelete ? 0 : 7) + (isAfterTheEnd ? 0 : 8);
        int? expected = sum == 0 ? null : sum;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected));
    }

    /// <summary>The batch ends while a copied row of the old shard is being logged. An opening finds what the open leaf had.</summary>
    [Test]
    public Task A_change_that_ends_while_a_copy_is_logged_is_the_same_after_an_opening(
        [Values] bool isDelete, [Values] bool hasLanded, [Values(-10, 0, 10)] int aheadBy, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var (it, at) = await LeafOfANewShardAsync(undeclared: true, aheadBy);
        var batch = Guid.NewGuid();
        await PassOnChangeOfPeerAsync(it, batch, at, 8);
        var row = isDelete ? LwwValue<byte[]>.Tombstone(Later(at, 1)) : LwwValue<byte[]>.Create(await PlainAsync(LatticeMergeMode.GCounter, 7), Later(at, 1));
        TaskCompletionSource held = new(TaskCreationOptions.RunContinuationsAsynchronously);
        (it.Leaf.Writer!.HoldReplies, it.Leaf.Writer.HoldAppends) = (hasLanded ? held : null, hasLanded ? null : held);
        var copy = CopyFromOldShardAsync(it, row, isDelete ? null : row.Timestamp, batch);
        (it.Leaf.Writer.HoldReplies, it.Leaf.Writer.HoldAppends) = (null, null);
        Assert.That(copy.IsCompleted, Is.False, "precondition: the copy is being logged");
        var end = EndOfPeersBatchAsync(it, batch);
        await Task.WhenAny(end, Task.Delay(200));
        held.SetResult();
        await copy;
        await end;

        var open = await it.ReadAsync(it.Key);
        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(open));
        Assert.That(open, Is.EqualTo(isDelete ? 8 : 15));
    });

    /// <summary>The old shard's last copies can arrive after the shard map has changed. What was written here since is not theirs to remove.</summary>
    [Test]
    public async Task What_is_written_on_the_new_shard_stays_under_a_late_copied_delete(
        [Values("a change", "a plain value", "a batch routed here")] string written, [Values(-10, 0, 10)] int aheadBy, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (it, at) = await LeafOfANewShardAsync(undeclared: true, aheadBy);
        var batch = Guid.NewGuid();
        await PassOnChangeOfPeerAsync(it, batch, at, 8);
        await EndOfPeersBatchAsync(it, batch);
        if (written == "a change")
        {
            await it.WriteAsync(it.Key, 5);
        }
        else if (written == "a plain value")
        {
            await it.Leaf.Grain.SetAsync(it.Key, [7]);
        }
        else
        {
            var next = Guid.NewGuid();
            await PassOnChangeOfPeerAsync(it, next, Later(at, 1), 5, isRoutedHere: true);
            await EndOfPeersBatchAsync(it, next);
        }

        await CopyFromOldShardAsync(it, LwwValue<byte[]>.Tombstone(Later(at, 2)), deletedUpTo: null);
        await AssertThereAsync(await it.Leaf.Grain.GetAsync(it.Key), "the open leaf");
        await it.PadAsync();
        await AssertThereAsync(await ReadBytesAfterAsync(it, how, it.Key), how);

        Task AssertThereAsync(byte[]? value, string when)
        {
            Assert.That(value, Is.Not.Null, when);
            if (written == "a plain value")
                Assert.That(value, Is.EqualTo(new byte[] { 7 }), when);
            else
                Assert.That(((GCounter)CrdtShape.ForGCounter().DeserializeState(value!)).Increments.GetValueOrDefault("r5"), Is.EqualTo(5), when);
            return Task.CompletedTask;
        }
    }
}
