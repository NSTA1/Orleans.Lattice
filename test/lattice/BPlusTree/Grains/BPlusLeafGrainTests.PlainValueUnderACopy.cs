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
    /// A tree declares a kind, and a batch of a silo of v10.6.0 has written a plain value. That was passed on, and then the leaf of v10.6.0 sends its row: the very same, and without a word but
    /// its kind. The value is still there however the leaf reads its log, and also if another batch has changed the key.
    /// </summary>
    [Test]
    public async Task A_batchs_plain_value_stays_where_a_kind_is_declared_although_the_same_row_comes_without_a_word(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool isResize, [Values] bool isRowSent, [Values] bool isPeers, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        var preparedAt = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), 2);
        var value = await PlainAsync(mode, 4);
        var batch = Guid.NewGuid();
        using (LatticeOriginContext.With(isPeers ? "peer" : null))
        using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
        using (isPeers ? null : LatticeOriginalPrepareStampContext.With(new() { [it.Key] = preparedAt }))
        using (isPeers ? LatticeHlcOverrideContext.With(preparedAt) : null)
        {
            await PrepareAsync(it.Leaf.Grain, batch, value, it.Key);
            await it.CommitAsync(batch);
        }

        if (isRowSent)
        {
            var row = LwwValue<byte[]>.Create(value, preparedAt) with { OriginClusterId = isPeers ? "peer" : null };
            using (isResize ? LatticeCrdtJoinMergeContext.BeginScope() : null)
                await CopyBatch.SendAsync(new LwwEntry(it.Key, row, mode) { OpenChangesPreparedAt = null }, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: !isResize));
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(4), "the open leaf");
        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(4));
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(4), "it opens once more");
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

    /// <summary>
    /// A key of a tree that declares a counter began as a plain value of 8, and a resize copies its row more than once, always with the same stamp. An increase then
    /// names that stamp. It is no delete, so a backup of the whole log keeps the 8, as the leaf does.
    /// </summary>
    [Test]
    public async Task A_backup_keeps_a_plain_value_whose_row_was_copied_more_than_once([Values(1, 2, 3)] int copies, [Values] bool opensBetween, [Values] bool opensAfter)
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: false);
        await it.OpenAsync();
        var row = LwwValue<byte[]>.Create(await PlainAsync(LatticeMergeMode.GCounter, 8), Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), 1));
        for (var i = 0; i < copies; i++)
        {
            if (i > 0 && opensBetween)
                await OpenAgainAsync();
            using (LatticeCrdtJoinMergeContext.BeginScope())
                await CopyBatch.SendAsync(new LwwEntry(it.Key, row) { DeletedUpTo = default(HybridLogicalClock), OpenChanges = [] }, rows => it.Leaf.Grain.MergeManyAsync(rows));
        }

        if (opensAfter)
            await OpenAgainAsync();
        await it.WriteAsync(it.Key, 64);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(72), "the open leaf");
        Assert.That(it.Decode(FoldOf(it.Leaf.Wal, it.Key, "here", declared: LatticeMergeMode.GCounter)!), Is.EqualTo(72), "a backup of the whole log");
        await OpenAgainAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(72), "it opens once more");

        async Task OpenAgainAsync()
        {
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }
    }

    /// <summary>The same after a split: both shards share the log, so a backup of the new one reads the old one's own record first, and then the copies.</summary>
    [Test]
    public void A_backup_keeps_a_plain_value_that_a_split_has_copied([Values(1, 3)] int copies)
    {
        var written = BuildSet("k", GCounterState(("r1", 8)), originClusterId: "here", treeId: MaterialiserTreeId) with { ShardIndex = 0, Mode = LatticeMergeMode.GCounter };
        var copy = written with { ShardIndex = 1, IsMerge = true, IsMigrated = true, JoinedAs = LatticeMergeMode.GCounter, KnowsDeletes = true };
        var increase = written with { ShardIndex = 1, Value = null, Delta = GCounterDeltaBytes("w", 64), Timestamp = Later(written.Timestamp, 1), KnowsDeletes = true, BuildsOnDelete = written.Timestamp };
        var folder = new SnapshotProjectionFolder(MaterialiserTreeId, new(), localOriginClusterId: "here") { Shard = 1, ReplicatesToOthers = true, DeclaredKind = LatticeMergeMode.GCounter };
        foreach (var record in new[] { written }.Concat(Enumerable.Repeat(copy, copies)).Append(increase))
            folder.Apply(record);

        Assert.That(((GCounter)CrdtShape.ForGCounter().DeserializeState(folder.Entries["k"].Value!)).Value, Is.EqualTo(72));
    }

    /// <summary>
    /// A copy arrives with the very stamp of the row here, and does not hold all that the row has: each shard raises a row just above its own stamp. The leaf logs the row as it is after the copy, and not what
    /// was sent, and a backup has all of it.
    /// </summary>
    [Test]
    public async Task A_backup_keeps_what_a_copy_with_the_same_stamp_does_not_have([Values] bool isDeclared, [Values] bool bringsSomething, [Values] bool isAMove)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = !isDeclared };
        await it.OpenAsync();
        await it.Leaf.Grain.ApplyCrdtDeltaAsync(it.Key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r1", 8));
        await it.Leaf.Grain.ApplyCrdtDeltaAsync(it.Key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r2", 2));
        var at = (await it.Leaf.Grain.GetWithVersionAsync(it.Key)).Version;
        var copy = LwwValue<byte[]>.Create(bringsSomething ? GCounterState(("r1", 8), ("r3", 1)) : GCounterState(("r1", 8)), at);
        using (isAMove ? null : LatticeCrdtJoinMergeContext.BeginScope())
            await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = copy }, isCrossShardMigration: isAMove);
        var expected = bringsSomething ? 11 : 10;

        Assert.That(await ReadCounterAsync(it.Leaf.Grain, it.Key), Is.EqualTo(expected), "the leaf");
        Assert.That(FoldOf(it.Leaf.Wal, it.Key, null, declared: isDeclared ? LatticeMergeMode.GCounter : null) is { } folded ? ((GCounter)CrdtShape.ForGCounter().DeserializeState(folded)).Value : 0, Is.EqualTo(expected), "a backup");
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That(await ReadCounterAsync(it.Leaf.Grain, it.Key), Is.EqualTo(expected), "the leaf after an opening");
    }

    /// <summary>
    /// The same while the page is being logged: a change is added here, or a batch ends, and its row is raised from the same stamp as the page's. Both rows then stand in the log with one stamp, and neither has the
    /// other's part.
    /// </summary>
    [Test]
    public async Task A_backup_keeps_what_was_added_while_a_copy_was_being_logged([Values] bool isDeclared, [Values("a batch", "a caller")] string adds, [Values] bool isMove, [Values] bool isInTheLogAlready)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = !isDeclared };
        await it.OpenAsync();
        await it.Leaf.Grain.ApplyCrdtDeltaAsync(it.Key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r1", 8));
        var at = (await it.Leaf.Grain.GetWithVersionAsync(it.Key)).Version;
        var batch = Guid.NewGuid();
        if (adds == "a batch")
            await StageOnAsync(it.Leaf.Grain, batch, 64, it.Key);

        var logged = new TaskCompletionSource();
        var writer = it.Leaf.Writer!;
        (writer.HoldReplies, writer.HoldAppends) = isInTheLogAlready ? (logged, null) : ((TaskCompletionSource?)null, logged);
        Task page;
        using (isMove ? null : LatticeCrdtJoinMergeContext.BeginScope())
            page = it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = LwwValue<byte[]>.Create(GCounterState(("r1", 8), ("r2", 2)), at) }, isCrossShardMigration: isMove);
        Assert.That(page.IsCompleted, Is.False, "precondition: it is being logged");
        (writer.HoldReplies, writer.HoldAppends) = (null, null);
        if (adds == "a batch")
        {
            it.Decide(batch);
            Log(it.Leaf, 0, BuildTerminal(batch, committed: true));
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
        }
        else
        {
            await it.Leaf.Grain.ApplyCrdtDeltaAsync(it.Key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r64", 64));
        }

        logged.SetResult();
        await page;

        Assert.That(await ReadCounterAsync(it.Leaf.Grain, it.Key), Is.EqualTo(74), "the leaf");
        Assert.That(FoldOf(it.Leaf.Wal, it.Key, null, declared: isDeclared ? LatticeMergeMode.GCounter : null) is { } folded ? ((GCounter)CrdtShape.ForGCounter().DeserializeState(folded)).Value : 0, Is.EqualTo(74), "a backup");
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That(await ReadCounterAsync(it.Leaf.Grain, it.Key), Is.EqualTo(74), "the leaf after an opening");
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