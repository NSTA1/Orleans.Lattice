using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A resize or a split copies a tree while batches write to it. The leaf that gets the copy (this one) has a batch's plain value or delete already when
/// an older copy of the same key arrives, a counter. The value replaced all that is older, so the copy is not added to it.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task An_older_copy_is_not_added_to_what_a_batch_has_written(
        [Values] bool isDelete, [Values("passed on", "passed on by a peer", "only its end")] string batchComes, [Values("nothing", "a batch's change", "an older copy")] string isHereFirst, [Values] bool isResize, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var at = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        if (isHereFirst == "a batch's change")
            await EndAsync(it, Guid.NewGuid(), (await PlainAsync(LatticeMergeMode.GCounter, 3), GCounterDeltaBytes("r2", 2)), stamp: at);
        else if (isHereFirst == "an older copy")
            await CopyAsync(1, at);

        var batch = Guid.NewGuid();
        var value = await PlainAsync(LatticeMergeMode.GCounter, 8);
        var isPeers = batchComes == "passed on by a peer";
        using (LatticeOriginContext.With(isPeers ? "peer" : null))
        {
            if (batchComes != "only its end")
            {
                using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
                using var ownStamp = isPeers ? null : LatticeOriginalPrepareStampContext.With(new() { [it.Key] = Later(at, 2) });
                using var peersStamp = isPeers ? LatticeHlcOverrideContext.With(Later(at, 2)) : null;
                if (isDelete)
                    await PrepareDeleteAsync(it, batch);
                else
                    await PrepareAsync(it.Leaf.Grain, batch, value, it.Key);
                await it.CommitAsync(batch);
            }
            else if (isDelete)
            {
                Assert.Ignore("a delete says itself that it is one");
            }
            else
            {
                await EndAsync(it, batch, (value, []), saysChange: false, stamp: Later(at, 2));
            }
        }

        await CopyAsync(3, Later(at, 1));

        int? expected = isDelete ? null : 8;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected));

        async Task CopyAsync(int amount, HybridLogicalClock stamp)
        {
            var row = new LwwEntry(it.Key, LwwValue<byte[]>.Create(await PlainAsync(LatticeMergeMode.GCounter, amount), stamp), LatticeMergeMode.GCounter) { DeletedUpTo = default(HybridLogicalClock) };
            using (isResize ? LatticeCrdtJoinMergeContext.BeginScope() : null)
                await CopyBatch.SendAsync(row, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: !isResize));
        }
    }

    /// <summary>
    /// The old shard has logged a change and its end, and this leaf reads both when it opens. A plain value that was copied or passed on replaced the
    /// change, whichever of the two comes, and whatever is read last.
    /// </summary>
    [Test]
    public async Task A_plain_value_that_came_replaces_what_the_old_shard_had_logged_before(
        [Values("copied", "changed, copied", "its end, changed, copied", "passed on, copied", "passed on", "passed on by a peer", "passed on by a peer, changed")] string comes, [Values] bool isEndLoggedLast, [Values(0, 1)] int readLast, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        var at = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var older = Guid.NewGuid();
        it.Decide(older);
        Log(it.Leaf, 1, BuildPreparedSet(older, it.Key, await PlainAsync(LatticeMergeMode.GCounter, 3)) with
        {
            Timestamp = at, ShardIndex = 1, Delta = GCounterDeltaBytes("p3", 3), StagedAs = LatticeMergeMode.GCounter, PrepareStampOriginal = true, BuildsOnDelete = HybridLogicalClock.Zero,
        });
        // The copy says itself that the change had ended, whatever the clock showed that the end was stamped by.
        var end = BuildTerminal(older, committed: true) with { Timestamp = Later(at, comes.EndsWith("copied") ? 9 : 1), ShardIndex = 1 };
        if (!isEndLoggedLast)
            Log(it.Leaf, 0, end);

        var row = LwwValue<byte[]>.Create(await PlainAsync(LatticeMergeMode.GCounter, 8), Later(at, 2));
        var expected = 8;
        if (comes.StartsWith("passed on"))
        {
            var isPeers = comes.Contains("peer");
            if (!comes.EndsWith("copied"))
            {
                // A split copies every row, so the counter came before the batch ended if its value was not copied after that.
                var counter = new LwwEntry(it.Key, LwwValue<byte[]>.Create(await PlainAsync(LatticeMergeMode.GCounter, 3), Later(at, 1)), LatticeMergeMode.GCounter) { DeletedUpTo = default(HybridLogicalClock) };
                await CopyBatch.SendAsync(counter, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
            }

            var batch = Guid.NewGuid();
            using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
            using var origin = LatticeOriginContext.With(isPeers ? "peer" : null);
            using (isPeers ? null : LatticeOriginalPrepareStampContext.With(new() { [it.Key] = row.Timestamp }))
            using (isPeers ? LatticeHlcOverrideContext.With(row.Timestamp) : null)
                await PrepareAsync(it.Leaf.Grain, batch, row.Value!, it.Key);
            await it.CommitAsync(batch);
        }

        if (comes.StartsWith("its end"))
            await EndAsync(it, older, (await PlainAsync(LatticeMergeMode.GCounter, 3), GCounterDeltaBytes("p3", 3)), stamp: at);
        if (comes.EndsWith("changed, copied"))
        {
            // The old shard has added a change to the value since.
            var changed = LwwValue<byte[]>.Create(GCounterState(("p8", 8), ("a", 16)), Later(at, 3));
            await CopyBatch.SendAsync(new LwwEntry(it.Key, changed, LatticeMergeMode.GCounter) { DeletedUpTo = row.Timestamp, OpenChanges = [] },
                rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
            expected += 16;
        }
        else if (comes.EndsWith("copied"))
        {
            await CopyFromOldShardAsync(it, row, deletedUpTo: row.Timestamp);
        }

        if (isEndLoggedLast)
            Log(it.Leaf, 0, end);
        if (comes.EndsWith("changed"))
        {
            await it.WriteAsync(it.Key, 16);
            expected += 16;
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        await it.PadAsync();
        // A backup cannot compare the end that is logged last with the peer's value, whose stamp is of another clock.
        if (comes != "passed on by a peer" || !isEndLoggedLast)
            Assert.That(it.Decode(FoldOf(it.Leaf.Wal, it.Key, clusterId: null)!), Is.EqualTo(expected), "a backup of the whole log");
        if (how != "reads on")
            Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected));
        if (how == "online snapshot")
            return;

        // An open leaf knows by their place in the log what stands below the copy.
        foreach (var partition in new[] { 1, 0 })
        {
            var records = await LogOfAsync(it, partition);
            for (var offset = 0; offset < records.Count; offset++)
            {
                using var place = LatticeApplyOffsetContext.BeginScope(partition, offset);
                if (records[offset].ShardIndex != 0)
                    ((ILeafProjection)it.Leaf.Grain).Apply(records[offset]);
            }
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the leaf reads on");
    }

    private static async Task PrepareDeleteAsync(DeletedBatchLeaf it, Guid batch)
    {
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
}