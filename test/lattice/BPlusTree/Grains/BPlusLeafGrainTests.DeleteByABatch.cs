using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>A batch deletes a key that another batch changes. The order of the two does not depend on when their ends arrive (issue #7162).</summary>
public partial class BPlusLeafGrainTests
{
    private static async Task StageDeleteAsync(DeletedBatchLeaf it, Guid batch, string? key = null)
    {
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
        LatticeTransactionContext.Set(batch);
        using (LatticePreparedContext.BeginScope())
            await it.Leaf.Grain.DeleteAsync(key ?? it.Key);
        LatticeTransactionContext.Set(Guid.Empty);
    }

    /// <summary>The leaf drops its rows and its snapshot, and opens from the whole log.</summary>
    private static async Task RebuildAsync(DeletedBatchLeaf it)
    {
        await it.Leaf.Grain.RebuildProjectionFromWalAsync();
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
    }

    /// <summary>
    /// A batch changes the counter, a second one deletes it, and a plain value is written over both. The end of the delete is still being logged when the
    /// leaf opens, so the opening reads the plain value and the end of the change first. The change is gone with the delete all the same.
    /// </summary>
    [Test]
    public async Task A_change_that_a_batch_has_deleted_does_not_come_back_on_a_plain_value_if_the_deletes_end_is_logged_late(
        [Values("a write", "a batch prepared before the delete ends", "a batch prepared after it ended")] string over, [Values] bool changeEndsFirst, [Values] bool opensTwice,
        [Values("reads on", "opens from the log", "opens from a snapshot", "opens from a snapshot that claims less", "is rebuilt", "online snapshot", "is folded")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        var (change, deletes, value) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid());
        await StageOnAsync(it.Leaf.Grain, change, 2, it.Key);
        await StageDeleteAsync(it, deletes, it.Key);
        if (over == "a batch prepared before the delete ends")
            await StageWholeCounterAsync(it, value, PlainAmount);
        it.Decide(deletes);
        await it.Leaf.Grain.ApplyTxTerminalAsync(deletes, committed: true);
        var log = it.Leaf.Wal[0];
        var late = log.NewestOffset + 1;
        log.HoldOpen(late);
        log.GrowTo(late);
        if (changeEndsFirst)
            await it.CommitAsync(change);
        if (over == "a batch prepared after it ended")
            await StageWholeCounterAsync(it, value, PlainAmount);
        if (over == "a write")
            await it.Leaf.Grain.SetAsync(it.Key, GCounterState(($"r{PlainAmount}", PlainAmount)));
        else
            await it.CommitAsync(value);
        if (!changeEndsFirst)
            await it.CommitAsync(change);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(PlainAmount), "precondition: the running leaf");

        for (var i = 0; i < (opensTwice ? 2 : 1); i++)
        {
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(PlainAmount), "opened beside the late append");
        }

        log.Land(late, BuildTerminal(deletes, committed: true));
        await it.Leaf.Grain.ReadLogForADeleteForTestAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(PlainAmount), "the append has landed");
        if (how == "is rebuilt")
            await RebuildAsync(it);
        Assert.That(how switch { "is rebuilt" => await it.ReadAsync(it.Key), "is folded" => await FoldFromStartAsync(it), _ => await ReadAfterAsync(it, how, it.Key) }, Is.EqualTo(PlainAmount), how);
    }

    private static readonly string[] BatchDeleteStories =
    [
        "both ends arrive in order",
        "the change's end arrives last",
        "the change's end arrives after the delete is staged",
        "the change is decided last",
        "the change is aborted last",
        "a write follows",
        "a write follows before the delete's end has arrived",
        "a batch's change follows",
        "a batch's change follows before the delete's end has arrived",
        "a write follows, and the delete's end arrives again",
    ];

    /// <summary>Batch A changes the key, batch B deletes it, and in some stories a write or batch C comes after B was confirmed.</summary>
    [Test]
    public async Task A_batchs_delete_removes_what_came_before_it_and_nothing_else(
        [ValueSource(nameof(KindsOfABatch))] LatticeMergeMode mode, [ValueSource(nameof(BatchDeleteStories))] string story,
        [Values("in order", "the other way round", "only the delete's", "none")] string endsInLog,
        [Values("reads on", "opens from the log", "opens from a snapshot that claims less", "online snapshot")] string how)
    {
        if (how == "online snapshot" && !endsInLog.Contains("order") && !endsInLog.Contains("round"))
            Assert.Ignore("A fold of the log alone does not ask how a batch ended.");
        // Only a tree that declares no kind lets a caller delete a counter.
        var it = new DeletedBatchLeaf(mode, false, 1, readLast: story.Length % 2) { Undeclared = mode != LatticeMergeMode.LwwRegister };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (a, b, c) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid());
        await StageAsync(a, 2);
        if (!story.EndsWith("last") || story.Contains("arrives"))
            it.Decide(a);
        if (!story.StartsWith("the change"))
            await EndAsync(a);
        await StageDeleteAsync(it, b);
        if (story.EndsWith("is staged"))
            await EndAsync(a);
        it.Decide(b);
        var isLate = story.EndsWith("before the delete's end has arrived");
        if (!isLate)
            await EndAsync(b);
        if (story.EndsWith("last"))
        {
            if (story.Contains("decided"))
                it.Decide(a);
            await it.Leaf.Grain.ApplyTxTerminalAsync(a, committed: !story.Contains("aborted"));
        }

        int? expected = null;
        if (story.Contains("follow"))
        {
            expected = 4;
            if (story.StartsWith("a write"))
            {
                await it.WriteAsync(it.Key, 4);
            }
            else
            {
                await StageAsync(c, 4);
                it.Decide(c);
                await EndAsync(c);
            }

            if (isLate || story.EndsWith("again"))
                await EndAsync(b);
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        var inLog = endsInLog switch { "in order" => new[] { a, b, c }, "the other way round" => [c, b, a], "only the delete's" => [b], _ => [] };
        foreach (var batch in inLog)
            it.LogEnd(batch, committed: batch != a || !story.Contains("aborted"));
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected), how);
        await RebuildAsync(it);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "rebuilt");

        async Task StageAsync(Guid batch, int amount)
        {
            using var kind = LatticeStagedKindContext.With(it.Key, mode);
            await it.PrepareAsync(batch, amount);
        }

        Task EndAsync(Guid batch) => it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
    }

    /// <summary>
    /// The change ends over an ordinary delete that came after its prepare, while a batch's delete is open. The leaf logs the
    /// row then, and an opening has to see from that record that the batch's delete comes after the change. The ordinary
    /// delete can be newer than that one, so the row's stamp cannot say it.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_removes_a_change_that_ended_over_an_ordinary_delete(
        [Values("after", "before")] string isPrepared, [Values] bool endsAgain, [Values("log", "snapshot", "online snapshot")] string readsFrom)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        var staged = await StageAsync(it, 2);
        await PrepareAsync(it, a, staged);
        if (isPrepared == "before")
            await StageDeleteAsync(it, b);
        await it.Leaf.Grain.DeleteAsync(it.Key);
        it.Decide(a);
        if (isPrepared == "after")
            await StageDeleteAsync(it, b);
        await it.Leaf.Grain.ApplyTxTerminalAsync(a, committed: true);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(2), "the open leaf");

        if (readsFrom == "online snapshot")
        {
            it.Decide(b);
            await it.Leaf.Grain.ApplyTxTerminalAsync(b, committed: true);
            it.LogEnd(a, committed: true);
            it.LogEnd(b, committed: true);
            await it.PadAsync();
            Assert.That(await ReadAfterAsync(it, readsFrom, it.Key), Is.Null);
            return;
        }

        await OpenAgainAsync();
        if (readsFrom == "snapshot")
            await StoreSnapshotAsync(it);
        await OpenAgainAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(2), "opened again");

        it.Decide(b);
        if (endsAgain)
            await EndAsync(it, a, staged);
        await it.Leaf.Grain.ApplyTxTerminalAsync(b, committed: true);
        Assert.That(await it.ReadAsync(it.Key), Is.Null);

        async Task OpenAgainAsync()
        {
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }
    }

    /// <summary>
    /// An ordinary delete lies between the batch's delete and its decision, and a write follows. The row then says nothing of
    /// the batch's delete, so an opening that reads the older change's end first has to ask.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_removes_an_older_change_although_a_write_hides_it(
        [Values] bool opensBetween, [Values("in order", "the other way round", "none")] string endsInLog, [Values("opens from the log", "online snapshot", "is rebuilt")] string how)
    {
        if (how == "online snapshot" && endsInLog == "none")
            Assert.Ignore("A fold of the log alone does not ask how a batch ended.");
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        await PrepareAsync(it, a, await StageAsync(it, 2));
        await it.WriteAsync(it.Key, 1);
        await StageDeleteAsync(it, b);
        await it.Leaf.Grain.DeleteAsync(it.Key);
        it.Decide(b);
        if (opensBetween)
        {
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }

        await it.WriteAsync(it.Key, 4);
        it.Decide(a);
        await it.Leaf.Grain.ApplyTxTerminalAsync(a, committed: true);
        await it.Leaf.Grain.ApplyTxTerminalAsync(b, committed: true);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(4), "the open leaf");

        foreach (var batch in endsInLog switch { "in order" => new[] { a, b }, "the other way round" => [b, a], _ => [] })
            it.LogEnd(batch, committed: true);
        await it.PadAsync();
        if (how == "is rebuilt")
            await RebuildAsync(it);
        var read = how == "is rebuilt" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key);
        Assert.That(read, Is.EqualTo(4), how);
    }

    /// <summary>
    /// The older batch changes a second key too, which is changed again after the delete. Many batches later the opening applies its
    /// end before it has read the delete. The stamp that the first key gets then must not come from the second one.
    /// </summary>
    [Test]
    public async Task A_delete_removes_an_older_change_whose_batch_has_another_key_with_later_changes(
        [Values("one key", "batch", "range")] string delete, [Values(0, 70)] int batchesBetween, [Values] bool logsEnds, [Values] bool fromOtherCluster, [Values(0, 1)] int partition, [Values(0, 1)] int partitionOfOther,
        [Values("opens from the log", "opens from a snapshot that claims less", "is rebuilt")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        var (key, other) = (DeferredWorkKey(partition, 30), DeferredWorkKey(partitionOfOther, 31));
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        using (LatticeOriginContext.With(fromOtherCluster ? "west" : null))
        {
            foreach (var of in new[] { key, other })
            {
                using var kind = LatticeStagedKindContext.With(of, LatticeMergeMode.GCounter);
                await it.PrepareAsync(a, 2, of);
            }

            await EndAsync(a);
        }

        await it.GoOnAsync(batchesBetween);
        if (delete == "one key")
        {
            await it.Leaf.Grain.DeleteAsync(key);
        }
        else if (delete == "range")
        {
            await DeleteRangeAsTheTreeAsync(it.Leaf.Grain, key, key + "\0");
        }
        else
        {
            using var origin = LatticeOriginContext.With(fromOtherCluster ? "west" : null);
            await StageDeleteAsync(it, b, key);
            await EndAsync(b);
        }

        await it.WriteAsync(other, 4);
        await it.PadAsync();
        Assert.That((await it.ReadAsync(key), await it.ReadAsync(other)), Is.EqualTo(((int?)null, (int?)6)), "the open leaf");
        if (how == "is rebuilt")
            await RebuildAsync(it);
        else
            await ReadAfterAsync(it, how, key);
        Assert.That((await it.ReadAsync(key), await it.ReadAsync(other)), Is.EqualTo(((int?)null, (int?)6)));

        async Task EndAsync(Guid batch)
        {
            it.Decide(batch);
            if (logsEnds)
                it.LogEnd(batch, committed: true);
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
        }
    }

    /// <summary>
    /// The change or the delete comes from another cluster, whose clock may be ahead or behind (#7174). The delete is stamped above
    /// what it met, so an opening that applies both ends once more must not lift the change above it. What the other cluster adds
    /// after the delete stays, also with an older stamp.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_removes_an_older_change_although_one_of_the_two_comes_from_another_cluster(
        [Values(-30, 0, 30)] int clockOfOther, [Values] bool deleteIsTheirs, [Values] bool written, [Values("nothing", "theirs", "a write")] string addsLater, [Values(0, 70)] int batchesAfter, [Values(0, 1)] int readLast,
        [Values("opens from the log", "opens from the log, which has no ends", "opens from a snapshot that claims less", "is rebuilt", "is in a snapshot of the shard")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        if (written)
            await it.WriteAsync(it.Key, 8);
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        using (LatticeStagedKindContext.With(it.Key, LatticeMergeMode.GCounter))
            await FromAsync(!deleteIsTheirs, () => it.PrepareAsync(a, 2));
        LeafBaselineFreeze? frozen = null;
        if (how.EndsWith("shard"))
        {
            it.Leaf.Map = ShardMap.CreateDefault(1, 1);
            it.Leaf.Factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(Arg.Any<string>()).Returns(_ => Task.FromResult<ShardMap?>(it.Leaf.Map));
            frozen = await it.Leaf.Grain.FreezeProjectionAsync(CancellationToken.None);
        }

        await EndAsync(a);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(written ? 10 : 2), "precondition");
        await FromAsync(deleteIsTheirs, () => StageDeleteAsync(it, b, it.Key));
        await EndAsync(b);
        if (addsLater == "a write")
        {
            await it.WriteAsync(it.Key, 4);
        }
        else if (addsLater == "theirs")
        {
            var c = Guid.NewGuid();
            using (LatticeStagedKindContext.With(it.Key, LatticeMergeMode.GCounter))
                await FromAsync(true, () => it.PrepareAsync(c, 4));
            await EndAsync(c);
        }

        await it.GoOnAsync(batchesAfter);
        await it.PadAsync();
        var open = await it.ReadAsync(it.Key);
        if (!deleteIsTheirs || clockOfOther > 0)
            Assert.That(open, Is.EqualTo(addsLater == "nothing" ? null : 4), "the open leaf");
        if (frozen is not null)
        {
            var rows = await it.Leaf.Grain.FoldTailOntoFrozenAsync(frozen, [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset + 1)], CancellationToken.None);
            var row = rows.FirstOrDefault(row => row.Key == it.Key).Value;
            Assert.That(row is { IsTombstone: false, Value: { } value } ? it.Decode(value) : (int?)null, Is.EqualTo(open));
            return;
        }

        if (how == "is rebuilt")
            await RebuildAsync(it);
        Assert.That(how == "is rebuilt" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(open));

        async Task EndAsync(Guid batch)
        {
            it.Decide(batch);
            if (!how.EndsWith("no ends"))
                it.LogEnd(batch, committed: true);
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
        }

        async Task FromAsync(bool theirs, Func<Task> prepare)
        {
            using var origin = LatticeOriginContext.With(theirs ? "west" : null);
            using var stamp = LatticeHlcOverrideContext.With(theirs && clockOfOther != 0 ? new() { WallClockTicks = DateTimeOffset.UtcNow.AddSeconds(clockOfOther).Ticks } : null);
            await prepare();
        }
    }

    /// <summary>
    /// A counter is changed and deleted, and then three batches add to it, one after the other. Their ends can stand in different logs, so an
    /// opening reads them in any order. One with many batches to read had noted the stamp from before the delete, and took the change of one
    /// for something the delete had removed when it came to the next.
    /// </summary>
    [Test]
    public async Task A_change_after_a_delete_stays_when_the_next_batch_ends(
        [Values("one key", "range", "batch")] string delete, [Values("012", "120", "210")] string endsAreRead, [Values] bool firstIsTheirs, [Values(0, 70)] int batchesBefore, [Values(0, 70)] int batchesAfter, [Values(0, 1)] int readLast,
        [Values("opens from the log", "opens from the log, which has no ends", "opens from a snapshot that claims less", "is rebuilt")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (before, removes) = (Guid.NewGuid(), Guid.NewGuid());
        Guid[] after = [Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid()];
        await StageOnAsync(it.Leaf.Grain, before, 2, it.Key);
        await EndAsync(before);
        LogEnd(before);
        await it.GoOnAsync(batchesBefore);
        if (delete == "batch")
        {
            await StageDeleteAsync(it, removes, it.Key);
            await EndAsync(removes);
            LogEnd(removes);
        }
        else if (delete == "range")
        {
            await DeleteRangeAsTheTreeAsync(it.Leaf.Grain, it.Key, it.Key + "\0");
        }
        else
        {
            await it.Leaf.Grain.DeleteAsync(it.Key);
        }

        Assert.That(await it.ReadAsync(it.Key), Is.Null, "precondition");
        for (var i = 0; i < after.Length; i++)
        {
            using (LatticeOriginContext.With(firstIsTheirs && i == 0 ? "west" : null))
                await StageOnAsync(it.Leaf.Grain, after[i], 1 << (2 * i), it.Key);
            await EndAsync(after[i]);
        }

        foreach (var read in endsAreRead)
            LogEnd(after[read - '0']);
        await it.GoOnAsync(batchesAfter);
        await it.PadAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(21), "the open leaf");
        if (how == "is rebuilt")
            await RebuildAsync(it);
        Assert.That(how == "is rebuilt" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(21));

        void LogEnd(Guid batch)
        {
            if (!how.EndsWith("no ends"))
                it.LogEnd(batch, committed: true);
        }

        async Task EndAsync(Guid batch)
        {
            it.Decide(batch);
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
        }
    }

    /// <summary>
    /// A log of v10.6.0: a batch's change that was prepared after a delete does not name it. The opening has applied it ahead of the delete, on
    /// top of an older change, when it reads a later change that does name the delete. It is not thrown away with the older one.
    /// </summary>
    [Test]
    public async Task A_change_of_v10_6_0_after_a_delete_stays_when_a_later_one_names_the_delete([Values] bool isRebuilt, [Values(0, 1)] int readLast)
    {
        var (it, other) = (new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true }, new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true });
        await it.OpenAsync();
        await other.OpenAsync();
        var (older, removes, unnamed, named) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid());
        await StageOnAsync(it.Leaf.Grain, older, 1, it.Key);
        await EndAsync(older);
        await StageDeleteAsync(it, removes, it.Key);
        await EndAsync(removes);
        await StageOnAsync(other.Leaf.Grain, unnamed, 2, it.Key);
        var prepare = other.Leaf.Wal[1].Records.Single(record => record.TransactionId == unnamed);
        it.Leaf.Wal[1].GrowTo(it.Leaf.Wal[1].NewestOffset + 1, _ => prepare with { BuildsOnDelete = null });
        it.Decide(unnamed);
        await StageOnAsync(it.Leaf.Grain, named, 4, it.Key);
        await EndAsync(named);
        foreach (var batch in new[] { older, unnamed, removes, named })
            it.LogEnd(batch, committed: true);
        await it.GoOnAsync(70);
        await it.PadAsync();
        if (isRebuilt)
            await RebuildAsync(it);
        Assert.That((isRebuilt ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, "opens from the log", it.Key)) & 6, Is.EqualTo(6), "both changes after the delete");

        async Task EndAsync(Guid batch)
        {
            it.Decide(batch);
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
        }
    }

    /// <summary>
    /// A batch has prepared an increase of a counter, and a plain value replaces the counter. Then another batch writes a plain value. It was prepared after
    /// the increase, so it replaces that too, whichever ends first. An opening with many batches to read lets the first batch's end wait, and must not add the increase
    /// to the second value.
    /// </summary>
    [Test]
    public async Task An_increase_stays_replaced_by_a_batchs_plain_value_although_its_end_has_to_wait(
        [Values] bool firstValueIsABatchs, [Values] bool increaseEndsLast, [Values(0, 70)] int batchesAfter, [Values(0, 1)] int readLast, [Values("opens from the log", "opens from a snapshot that claims less", "is rebuilt")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        var (a, first, second) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid());
        await StageOnAsync(it.Leaf.Grain, a, 1, it.Key);
        if (firstValueIsABatchs)
        {
            await StageValueAsync(first, 2);
            await it.CommitAsync(first);
        }
        else
        {
            await it.Leaf.Grain.SetAsync(it.Key, State(2));
        }

        if (!increaseEndsLast)
            await it.CommitAsync(a);
        await StageValueAsync(second, 8);
        await it.CommitAsync(second);
        if (increaseEndsLast)
            await it.CommitAsync(a);
        await it.GoOnAsync(batchesAfter);
        await it.PadAsync();
        const int expected = 8;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        if (how == "is rebuilt")
            await RebuildAsync(it);
        Assert.That(how == "is rebuilt" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected));

        async Task StageValueAsync(Guid batch, int amount)
        {
            using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
            await PrepareAsync(it.Leaf.Grain, batch, State(amount), it.Key);
        }

        static byte[] State(int amount)
        {
            var shape = CrdtShape.ForGCounter();
            var state = shape.CreateEmpty();
            shape.MergeDelta(state, shape.DeserializeDelta(GCounterDeltaBytes($"r{amount}", amount)));
            return shape.SerializeState(state);
        }
    }

    /// <summary>
    /// A batch deletes a counter while a change is prepared beside it, which ends after the delete. That leaves a row in the log that names the
    /// delete. The registry forgets batches in time, and may not answer. The leaf goes by the commits in its log then, and the older
    /// changes stay deleted, however often it opens.
    /// </summary>
    [Test]
    public async Task An_older_change_stays_deleted_when_the_registry_does_not_know_the_batches_any_more(
        [Values] bool olderIsABatchs, [Values("answers", "forgets", "does not answer", "answers late")] string registry, [Values(0, 70)] int batchesAfter, [Values(0, 1)] int readLast, [Values("opens", "is rebuilt")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 1);
        var (older, removes, beside) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid());
        if (olderIsABatchs)
        {
            await StageOnAsync(it.Leaf.Grain, older, 2, it.Key);
            await it.CommitAsync(older);
        }

        await StageDeleteAsync(it, removes, it.Key);
        await StageOnAsync(it.Leaf.Grain, beside, 4, it.Key);
        await it.CommitAsync(removes);
        await it.CommitAsync(beside);
        await it.GoOnAsync(batchesAfter);
        await it.PadAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(4), "the open leaf");
        if (registry != "answers")
            it.Leaf.Registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns<Task<TxStatus>>(_ => registry == "forgets" ? Task.FromResult(TxStatus.InFlight) : throw new TimeoutException("the registry does not answer"));
        for (var time = 1; time <= 3; time++)
        {
            if (how == "is rebuilt" && time > 1)
            {
                await RebuildAsync(it);
            }
            else
            {
                it.Leaf.Crash();
                await it.Leaf.ActivateAsync();
            }

            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(4), $"opening {time}");
            if (registry == "answers late")
                it.Leaf.Registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(Task.FromResult(TxStatus.Committed));
        }
    }

    /// <summary>
    /// Another cluster's change comes after our batch's delete and names it, but has an older stamp, because that cluster's clock is behind.
    /// An opening applies its commit before the delete's. The change stays.
    /// </summary>
    [Test]
    public async Task A_change_stays_above_the_delete_it_names_although_its_commit_is_read_first(
        [Values("nothing", "a value", "an older delete")] string under, [Values(0, 70)] int batchesAfter, [Values(0, 1)] int readLast, [Values("opens from the log", "is rebuilt", "is in a snapshot of the shard")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        LeafBaselineFreeze? frozen = null;
        if (how.EndsWith("shard"))
        {
            it.Leaf.Map = ShardMap.CreateDefault(1, 1);
            it.Leaf.Factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(Arg.Any<string>()).Returns(_ => Task.FromResult<ShardMap?>(it.Leaf.Map));
            frozen = await it.Leaf.Grain.FreezeProjectionAsync(CancellationToken.None);
        }

        if (under != "nothing")
            await it.WriteAsync(it.Key, 8);
        if (under == "an older delete")
            await it.Leaf.Grain.DeleteAsync(it.Key);
        var (removes, theirs) = (Guid.NewGuid(), Guid.NewGuid());
        await StageDeleteAsync(it, removes, it.Key);
        it.Decide(removes);
        await it.Leaf.Grain.ApplyTxTerminalAsync(removes, committed: true);
        using (LatticeOriginContext.With("west"))
        using (LatticeHlcOverrideContext.With(new() { WallClockTicks = DateTimeOffset.UtcNow.AddSeconds(-30).Ticks }))
            await StageOnAsync(it.Leaf.Grain, theirs, 2, it.Key);
        await it.CommitAsync(theirs);
        it.LogEnd(removes, committed: true);
        await it.GoOnAsync(batchesAfter);
        await it.PadAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(2), "the open leaf");
        if (frozen is not null)
        {
            var rows = await it.Leaf.Grain.FoldTailOntoFrozenAsync(frozen, [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset + 1)], CancellationToken.None);
            var row = rows.FirstOrDefault(row => row.Key == it.Key).Value;
            Assert.That(row is { IsTombstone: false, Value: { } value } ? it.Decode(value) : (int?)null, Is.EqualTo(2));
            return;
        }

        if (how == "is rebuilt")
            await RebuildAsync(it);
        Assert.That(how == "is rebuilt" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(2));
    }

    /// <summary>
    /// A batch adds to two keys. A later one adds to the first and writes the second as a plain value, and then the first is raised.
    /// The stamp that the older batch gives the second key when the leaf opens must not come from the first, or the plain value loses.
    /// </summary>
    [Test]
    public async Task A_plain_value_stays_over_an_older_change_whose_batch_has_another_key_with_later_changes([Values(0, 1)] int partition, [Values(0, 1)] int partitionOfOther, [Values(0, 70)] int batchesAfter, [Values] bool isRebuilt)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        var (key, other) = (DeferredWorkKey(partition, 30), DeferredWorkKey(partitionOfOther, 31));
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        foreach (var of in new[] { key, other })
            await AddAsync(a, 1, of);
        await it.CommitAsync(a);
        await AddAsync(b, 2, other);
        using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
        {
            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
            await PrepareAsync(it.Leaf.Grain, b, "whole"u8.ToArray(), key);
        }

        await it.CommitAsync(b);
        await it.WriteAsync(other, 4);
        await it.GoOnAsync(batchesAfter);
        await it.PadAsync();
        await CheckAsync("the open leaf");
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        if (isRebuilt)
            await RebuildAsync(it);
        await CheckAsync("opened");

        async Task AddAsync(Guid batch, int amount, string of)
        {
            using var kind = LatticeStagedKindContext.With(of, LatticeMergeMode.GCounter);
            await it.PrepareAsync(batch, amount, of);
        }

        async Task CheckAsync(string when)
        {
            Assert.That(await it.Leaf.Grain.GetAsync(key), Is.EqualTo("whole"u8.ToArray()), when);
            Assert.That(await it.ReadAsync(other), Is.EqualTo(7), when);
        }
    }

    /// <summary>
    /// A leaf has to know which batches are confirmed before it changes the key or opens. On a tree that was resized they are on
    /// record under the tree's own name, and the registry of the leaf's own tree id knows none of them (#7168).
    /// </summary>
    [Test]
    public Task A_batchs_delete_keeps_its_place_in_the_order_on_a_tree_that_was_resized(
        [Values] bool ofACopy, [Values("a change", "a batch's change", "an ordinary delete", "an opening")] string follows, [Values] bool deleteEndsFirst) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1), CopyOf = ofACopy ? "tree" : null };
        await shard.OpenRootAsync();
        await shard.Root.ApplyCrdtDeltaAsync("m", LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8));
        var (change, delete) = (Adds(2), new StoryBatch(2) { Values = { ["m"] = [] }, Deletes = { "m" } });
        foreach (var batch in new[] { change, delete })
            Assert.That(await shard.PrepareAsync(batch), Is.True);
        foreach (var batch in new[] { change, delete })
            await shard.DecideAsync(batch, committed: true);

        if (follows == "a change")
        {
            await shard.Root.ApplyCrdtDeltaAsync("m", LatticeMergeMode.GCounter, GCounterDeltaBytes("r4", 4));
        }
        else if (follows == "a batch's change")
        {
            var later = Adds(4);
            Assert.That(await shard.PrepareAsync(later), Is.True);
            await shard.DecideAsync(later, committed: true);
            await shard.EndAsync(later, logs: true);
        }
        else if (follows == "an ordinary delete")
        {
            await shard.Root.DeleteAsync("m");
        }
        else
        {
            await ReopenAsync();
        }

        var right = follows.EndsWith("change") ? "4" : null;
        foreach (var batch in deleteEndsFirst ? new[] { delete, change } : [change, delete])
            await shard.EndAsync(batch, logs: true);
        Assert.That(Held(await shard.Root.GetAsync("m"), "new counter"), Is.EqualTo(right), "all have ended");
        await ReopenAsync();
        Assert.That(Held(await shard.Root.GetAsync("m"), "new counter"), Is.EqualTo(right), "opened again");

        async Task ReopenAsync()
        {
            var leaf = shard.Leaves.Values.Single();
            leaf.Crash();
            await shard.ReopenAsync(leaf);
        }

        static StoryBatch Adds(int amount)
        {
            var (shape, delta) = (CrdtShape.ForGCounter(), GCounterDeltaBytes($"r{amount}", amount));
            var state = shape.CreateEmpty();
            shape.MergeDelta(state, shape.DeserializeDelta(delta));
            return new(amount) { Values = { ["m"] = shape.SerializeState(state) }, Changes = { ["m"] = (delta, LatticeMergeMode.GCounter) } };
        }
    });

    /// <summary>
    /// An opening holds the end of a batch back, and the next one finds it left over. The end of a batch that deletes the key
    /// stands behind it in the log and must not come first. For batches of one cluster the prepares would tell that.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_comes_after_an_end_that_an_earlier_opening_has_left(
        [Values("both ours", "the change is theirs", "the delete is theirs")] string from, [Values(1, 3)] int openings, [Values] bool keepsSnapshots)
    {
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        var leaf = pair.Donor;
        leaf.OnSave = keepsSnapshots ? null : static _ => LeafSnapshotSaveOutcome.Declined;
        await BatchAsync(1, from == "the change is theirs");
        await OpenAsync(openings);
        await BatchAsync(null, from == "the delete is theirs");
        await OpenAsync(openings);
        Assert.That(await ReadCounterAsync(leaf.Grain, KeyHandedOn), Is.Null);

        async Task BatchAsync(int? amount, bool isTheirs)
        {
            var batch = Guid.NewGuid();
            using (LatticeOriginContext.With(isTheirs ? "west" : null))
                await StageOnAsync(leaf.Grain, batch, amount, KeyHandedOn);
            decided.Add(batch);
            leaf.Wal[0].GrowTo(leaf.Wal[0].NewestOffset + 1, _ => BuildTerminal(batch, committed: true));
            await leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
        }

        async Task OpenAsync(int times)
        {
            for (var i = 0; i < times; i++)
            {
                leaf.Crash();
                await leaf.ActivateAsync();
            }
        }
    }

    /// <summary>
    /// Batches of two clusters run side by side: one changes the key, the other deletes it. Whether the change is deleted with the key
    /// goes by the stamps of the prepares, in any order of the ends. The open leaf and an opening say the same.
    /// </summary>
    [Test]
    public async Task Batches_of_two_clusters_that_run_side_by_side_leave_the_same_after_an_opening(
        [Values] bool deleteIsTheirs, [Values(-30, 0, 30)] int clockOfOther, [Values] bool changeEndsFirst, [Values] bool written, [Values(0, 1)] int readLast,
        [Values("opens from the log", "opens from a snapshot", "is rebuilt", "is in a snapshot of the shard")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        if (written)
            await it.WriteAsync(it.Key, 8);
        LeafBaselineFreeze? frozen = null;
        if (how.EndsWith("shard"))
        {
            it.Leaf.Map = ShardMap.CreateDefault(1, 1);
            it.Leaf.Factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(Arg.Any<string>()).Returns(_ => Task.FromResult<ShardMap?>(it.Leaf.Map));
            frozen = await it.Leaf.Grain.FreezeProjectionAsync(CancellationToken.None);
        }

        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        using (LatticeStagedKindContext.With(it.Key, LatticeMergeMode.GCounter))
            await FromAsync(!deleteIsTheirs, () => it.PrepareAsync(a, 2));
        await FromAsync(deleteIsTheirs, () => StageDeleteAsync(it, b, it.Key));
        foreach (var batch in changeEndsFirst ? new[] { a, b } : [b, a])
            await it.CommitAsync(batch);
        await it.PadAsync();
        var open = await it.ReadAsync(it.Key);
        Assert.That(open, Is.EqualTo(!deleteIsTheirs || clockOfOther >= 0 ? null : written ? 10 : 2), "the open leaf");

        if (frozen is not null)
        {
            var rows = await it.Leaf.Grain.FoldTailOntoFrozenAsync(frozen, [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset + 1)], CancellationToken.None);
            var row = rows.FirstOrDefault(row => row.Key == it.Key).Value;
            Assert.That(row is { IsTombstone: false, Value: { } value } ? it.Decode(value) : (int?)null, Is.EqualTo(open));
            return;
        }

        if (how == "is rebuilt")
            await RebuildAsync(it);
        Assert.That(how == "is rebuilt" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(open));

        async Task FromAsync(bool theirs, Func<Task> prepare)
        {
            using var origin = LatticeOriginContext.With(theirs ? "west" : null);
            using var stamp = LatticeHlcOverrideContext.With(theirs && clockOfOther != 0 ? new() { WallClockTicks = DateTimeOffset.UtcNow.AddSeconds(clockOfOther).Ticks } : null);
            await prepare();
        }
    }

    /// <summary>
    /// One cluster's batch changes a key and the other's deletes it, neither having seen the other. Each cluster gets the other's batch
    /// at some point beside its own (1 the change is prepared, 2 the delete, ( the change ends, ) the delete ends). Both keep the same.
    /// </summary>
    [Test]
    public async Task Two_clusters_end_the_same_when_one_deletes_what_the_other_changes([ValueSource(nameof(OrdersInTwoClusters))] (string Changes, string Deletes, int? Left) order, [Values] bool opens)
    {
        var (changes, deletes) = (new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true }, new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true });
        await changes.OpenAsync();
        await deletes.OpenAsync();
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        Dictionary<Guid, HybridLogicalClock> stamps = [];
        // The older one is prepared first.
        var changeIsOlder = order.Left is null;
        await StepAsync(changeIsOlder ? changes : deletes, changeIsOlder ? '1' : '2', isTheirs: false);
        var older = stamps.Values.Single().WallClockTicks;
        Assert.That(SpinWait.SpinUntil(() => DateTimeOffset.UtcNow.UtcTicks > older, TimeSpan.FromSeconds(5)), "the clock moves on");
        await StepAsync(changeIsOlder ? deletes : changes, changeIsOlder ? '2' : '1', isTheirs: false);
        await PlayAsync(changes, order.Changes, own: '1');
        await PlayAsync(deletes, order.Deletes, own: '2');
        foreach (var it in new[] { changes, deletes })
        {
            await it.PadAsync();
            Assert.That(opens ? await ReadAfterAsync(it, "opens from the log", it.Key) : await it.ReadAsync(it.Key), Is.EqualTo(order.Left), it == changes ? "where it is changed" : "where it is deleted");
        }

        async Task PlayAsync(DeletedBatchLeaf it, string steps, char own)
        {
            foreach (var step in steps.Where(step => step != own))
                await StepAsync(it, step, isTheirs: step is '1' or '2');
        }

        async Task StepAsync(DeletedBatchLeaf it, char step, bool isTheirs)
        {
            var batch = step is '1' or '(' ? a : b;
            if (step is '(' or ')')
            {
                await it.CommitAsync(batch);
                return;
            }

            using var origin = LatticeOriginContext.With(isTheirs ? "west" : null);
            using var stamp = LatticeHlcOverrideContext.With(isTheirs ? stamps[batch] : null);
            if (step == '1')
                await StageOnAsync(it.Leaf.Grain, batch, 1, it.Key);
            else
                await StageDeleteAsync(it, batch, it.Key);
            if (!isTheirs)
                stamps[batch] = (await it.Leaf.Grain.GetPendingMutationsForSlotsAsync([.. Enumerable.Range(0, 64)], 64)).Single(prepare => prepare.TransactionId == batch).Timestamp;
        }
    }

    /// <summary>
    /// A tree is replicated as plain values, and batches put counter changes into it (issue #7094). Another cluster removes the key, or writes it
    /// plain. What had ended here before is gone, also when the leaf opens. A batch that is still open then is not.
    /// </summary>
    [Test]
    public async Task What_another_cluster_removes_does_not_come_back_with_an_opening(
        [Values("a delete", "a range delete", "a plain write")] string by, [Values] bool changeIsTheirs, [Values("a batch had ended", "a batch is open", "both", "a batch had ended, and a change follows")] string story, [Values] bool isLate, [Values(0, 1)] int readLast,
        [Values("open", "opens from the log", "opens from a snapshot that claims less", "opens from a snapshot", "is rebuilt", "online snapshot", "is folded")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { UndeclaredIn = "west" };
        await it.OpenAsync();
        var (ended, open, later) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid());
        var stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        if (story != "a batch is open")
        {
            await StageAsync(ended, 1);
            await it.CommitAsync(ended);
        }

        if (story is "a batch is open" or "both")
            await StageAsync(open, 2);
        // A late one was made before the change had got its stamp here, and leaves the row alone.
        if (!isLate)
            stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var removal = by == "a plain write" ? LwwValue<byte[]>.Create(GCounterState(("r8", 8)), stamp) : LwwValue<byte[]>.Tombstone(stamp);
        Dictionary<string, LwwValue<byte[]>> rows = new() { [it.Key] = removal with { OriginClusterId = "east" } };
        if (by == "a range delete")
            rows[it.Neighbour] = rows[it.Key];
        await it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: false);
        if (story is "a batch is open" or "both")
            await it.CommitAsync(open);
        if (story.EndsWith("follows"))
        {
            await StageAsync(later, 4);
            await it.CommitAsync(later);
        }

        await it.PadAsync();
        var expected = (isLate && story != "a batch is open" ? 1 : by == "a plain write" ? 8 : 0) + (story is "a batch is open" or "both" ? 2 : 0) + (story.EndsWith("follows") ? 4 : 0);
        Assert.That(await it.ReadAsync(it.Key) ?? 0, Is.EqualTo(expected), "the open leaf");
        if (how == "is rebuilt")
            await RebuildAsync(it);
        var now = how switch
        {
            "open" or "is rebuilt" => await it.ReadAsync(it.Key),
            "is folded" => await FoldFromStartAsync(it),
            _ => await ReadAfterAsync(it, how, it.Key),
        };
        Assert.That(now ?? 0, Is.EqualTo(expected));

        async Task StageAsync(Guid batch, int amount)
        {
            using var origin = LatticeOriginContext.With(changeIsTheirs ? "east" : null);
            await StageOnAsync(it.Leaf.Grain, batch, amount, it.Key);
        }
    }

    /// <summary>A silo of an older build has logged the other cluster's removal, and does not say what had ended before. The change comes back then, as it did.</summary>
    [Test]
    public async Task What_another_cluster_removes_is_read_as_before_from_an_older_log([Values] bool isDelete)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { UndeclaredIn = "west" };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        await StageOnAsync(it.Leaf.Grain, batch, 1, it.Key);
        await it.CommitAsync(batch);
        var stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var removal = isDelete ? LwwValue<byte[]>.Tombstone(stamp) : LwwValue<byte[]>.Create(GCounterState(("r8", 8)), stamp);
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = removal with { OriginClusterId = "east" } }, isCrossShardMigration: false);
        Assert.That(it.Leaf.Wal[1].Records.Count(static record => record is { IsMerge: true, DeleteScope: not null }), Is.EqualTo(1), "precondition: the record says it now");
        it.Leaf.Wal[1].Rewrite(static record => record with { DeleteScope = null });
        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, "opens from the log", it.Key), Is.EqualTo(isDelete ? 1 : 9));
    }

    private static IEnumerable<(string, string, int?)> OrdersInTwoClusters()
    {
        // The change is older. Where it is made it comes first, and where the key is deleted it can come at any time before the delete has ended.
        foreach (var changes in new[] { "1(2)", "12()", "12)(" })
            foreach (var deletes in new[] { "21()", "21)(" })
                yield return (changes, deletes, null);
        // The delete is older.
        foreach (var changes in new[] { "12()", "12)(", "1(2)" })
            foreach (var deletes in new[] { "2)1(", "21()", "21)(" })
                yield return (changes, deletes, 1);
    }

    /// <summary>
    /// Another cluster's batch changes a key after our batch has deleted it, and that cluster's clock is behind. Prepared by v10.6.0, the change
    /// does not name the delete, and says nothing about that. The new version opens the leaf from that log and keeps the change.
    /// </summary>
    [Test]
    public async Task An_opening_keeps_a_change_that_v10_6_0_had_prepared_after_the_delete([Values(-30, 0, 30)] int clockOfOther, [Values] bool saysNothing, [Values(0, 70)] int batchesAfter, [Values] bool isRebuilt)
    {
        var (it, other) = (new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true }, new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true });
        await it.OpenAsync();
        await other.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        await StageDeleteAsync(it, b, it.Key);
        await it.CommitAsync(b);
        using (LatticeOriginContext.With("west"))
        using (LatticeHlcOverrideContext.With(new() { WallClockTicks = DateTimeOffset.UtcNow.AddSeconds(clockOfOther).Ticks }))
            await StageOnAsync(other.Leaf.Grain, a, 2, it.Key);
        var log = it.Leaf.Wal[1];
        var deletedAt = log.Records.Single(record => record.TransactionId == b).Timestamp;
        var prepare = other.Leaf.Wal[1].Records.Single(record => record.TransactionId == a);
        log.GrowTo(log.NewestOffset + 1, _ => prepare with { BuildsOnDelete = saysNothing ? null : deletedAt });
        it.LogCommit(a);
        await it.GoOnAsync(batchesAfter);
        await it.PadAsync();
        if (isRebuilt)
            await RebuildAsync(it);
        Assert.That(isRebuilt ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, "opens from the log", it.Key), Is.EqualTo(2));
    }

    /// <summary>
    /// A batch has prepared a change, and the leaf divides. A second batch deletes the key on the new leaf, which has only a note of the first
    /// one (issue #7179). The older change is gone with the key, in any order of the ends and from any cluster.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_finds_a_change_that_is_open_on_the_leaf_the_key_came_from([Values] bool changeIsTheirs, [Values] bool deleteIsTheirs, [Values] bool changeEndsFirst, [Values("stays open", "opens", "opens, and the registry has forgotten")] string then)
    {
        const string key = "m06x", neighbour = "m06y";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        using (LatticeOriginContext.With(changeIsTheirs ? "west" : null))
        {
            await StageOnAsync(pair.Donor.Grain, a, 1, key);
            await StageOnAsync(pair.Donor.Grain, a, 1, neighbour);
        }

        await pair.DivideAsync();
        using (LatticeOriginContext.With(deleteIsTheirs ? "west" : null))
            await StageOnAsync(pair.Born.Grain, b, null, key);
        foreach (var batch in changeEndsFirst ? new[] { a, b } : [b, a])
        {
            decided.Add(batch);
            pair.Born.Wal[0].GrowTo(Math.Max(1, pair.Born.Wal[0].NewestOffset + 1), _ => BuildTerminal(batch, committed: true));
            await (batch == a ? pair.Donor : pair.Born).Grain.ApplyTxTerminalAsync(batch, committed: true);
        }

        if (then.EndsWith("forgotten"))
            decided.Clear();
        if (then != "stays open")
        {
            pair.Born.Crash();
            await pair.Born.ActivateAsync();
        }

        Assert.That((await ReadCounterAsync(pair.Born.Grain, key), await ReadCounterAsync(pair.Born.Grain, neighbour)), Is.EqualTo(((int?)null, (int?)1)));
    }

    /// <summary>
    /// A counter is changed between the prepare and the commit of a batch that deletes it. That change stays and the older one, of a batch too,
    /// is gone. Where the cluster replicates, the delete leaves the key alone with all that is in it. An opening finds the same.
    /// </summary>
    [Test]
    public async Task What_a_batchs_delete_leaves_of_a_counter_that_is_changed_beside_it_is_there_after_an_opening(
        [Values] bool replicates, [Values("before the delete", "after the change")] string olderEnds, [Values] bool logsEnds, [Values(0, 1)] int readLast,
        [Values("opens from the log", "opens from a snapshot", "is rebuilt", "is in a snapshot of the shard")] string how)
    {
        var it = replicates ? new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { ClusterId = "east" }
            : new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        LeafBaselineFreeze? frozen = null;
        if (how.EndsWith("shard"))
        {
            it.Leaf.Map = ShardMap.CreateDefault(1, 1);
            it.Leaf.Factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(Arg.Any<string>()).Returns(_ => Task.FromResult<ShardMap?>(it.Leaf.Map));
            frozen = await it.Leaf.Grain.FreezeProjectionAsync(CancellationToken.None);
            logsEnds = true;
        }

        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        var left = replicates ? 9 : 8;
        using (LatticeStagedKindContext.With(it.Key, LatticeMergeMode.GCounter))
            await it.PrepareAsync(a, 1);
        if (olderEnds.StartsWith("before"))
            await EndAsync(a);
        await StageDeleteAsync(it, b, it.Key);
        await it.WriteAsync(it.Key, 8);
        if (olderEnds.StartsWith("after"))
            await EndAsync(a);
        await EndAsync(b);
        await it.PadAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(left), "the open leaf");

        if (frozen is not null)
        {
            var rows = await it.Leaf.Grain.FoldTailOntoFrozenAsync(frozen, [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset + 1)], CancellationToken.None);
            Assert.That(it.Decode(rows.Single(row => row.Key == it.Key).Value.Value!), Is.EqualTo(left));
            return;
        }

        if (how == "is rebuilt")
            await RebuildAsync(it);
        Assert.That(how == "is rebuilt" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(left));

        async Task EndAsync(Guid batch)
        {
            it.Decide(batch);
            if (logsEnds)
                it.LogEnd(batch, committed: true);
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
        }
    }

    /// <summary>
    /// The batch that deletes is confirmed, and before its end comes the older change ends over an ordinary delete and the leaf
    /// stops. Many batches have ended in between, so the opening applies the delete's end before it reads the row that the change left.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_that_is_applied_early_removes_the_row_that_an_older_change_left([Values(0, 70)] int batchesBetween, [Values(0, 1)] int partition, [Values] bool isRebuilt)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        var key = DeferredWorkKey(partition, 30);
        await it.WriteAsync(key, 8);
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        using (LatticeStagedKindContext.With(key, LatticeMergeMode.GCounter))
            await it.PrepareAsync(a, 2, key);
        await StageDeleteAsync(it, b, key);
        await it.Leaf.Grain.DeleteAsync(key);
        it.Decide(a);
        it.Decide(b);
        it.LogEnd(b, committed: true);
        await it.GoOnAsync(batchesBetween);
        await it.Leaf.Grain.ApplyTxTerminalAsync(a, committed: true);
        it.LogEnd(a, committed: true);
        await it.PadAsync();

        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        if (isRebuilt)
            await RebuildAsync(it);
        Assert.That(await it.ReadAsync(key), Is.Null);
    }

    /// <summary>
    /// The same in a random order of events. A batch is confirmed at some point, and its end reaches the leaf and the log
    /// later, or more than once, or never. The leaf always holds what was added since the last confirmed delete, and a batch
    /// that was prepared before a batch's delete adds nothing after it. Without the repair about one seed in eight was wrong.
    /// </summary>
    [Test]
    public async Task A_counter_holds_what_was_added_since_a_batch_deleted_it_in_any_order_of_events(
        [Range(1, 120)] int seed, [Values] bool rarely)
    {
        var random = new Random(seed * 7919);
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, seed % 2) { Undeclared = true, WritesRowRarely = rarely };
        await it.OpenAsync();
        var story = new List<string>();
        var holds = new HashSet<int>();
        var open = new List<BatchInAStory>();
        var decided = new List<BatchInAStory>();
        var next = 1;
        var hasBeenBusy = false;
        async Task CheckAsync(string when)
        {
            var sum = holds.Sum();
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(sum == 0 ? null : (int?)sum), $"{when}: {string.Join(", ", story)}");
        }

        for (var step = 0; step < 14; step++)
            await StepAsync(isMeanwhile: false);

        async Task StepAsync(bool isMeanwhile)
        {
            var isDeleteOpen = open.Exists(static batch => batch.Staged is null);
            switch (isMeanwhile ? random.Next(11) : random.Next(17))
            {
                // What begins beside an undecided delete has no place in the order that is certain.
                case <= 3 when isDeleteOpen:
                    break;
                case 0 or 1:
                    story.Add($"change {next}");
                    await it.WriteAsync(it.Key, next);
                    holds.Add(next);
                    next *= 2;
                    break;
                case 2 or 3:
                    story.Add($"prepare {next}");
                    open.Add(new(Guid.NewGuid(), next, await StageAsync(it, next)));
                    await PrepareAsync(it, open[^1].Id, open[^1].Staged!.Value);
                    next *= 2;
                    break;
                case 4 when open.Count > 0:
                    var one = open[random.Next(open.Count)];
                    Confirm(one);
                    break;
                case 5 or 6 when !isDeleteOpen:
                    story.Add("a batch prepares a delete");
                    var delete = new BatchInAStory(Guid.NewGuid(), 0, null);
                    await StageDeleteAsync(it, delete.Id);
                    open.Add(delete);
                    if (random.Next(2) == 0)
                        Confirm(delete);
                    break;
                case 7 or 8 when decided.Count > 0:
                    var ending = decided[random.Next(decided.Count)];
                    story.Add($"end of {ending.Amount}");
                    await EndAsync(ending);
                    break;
                case 9 when decided.Count > 0:
                    var logged = decided[random.Next(decided.Count)];
                    story.Add($"end of {logged.Amount} is logged");
                    it.LogEnd(logged.Id, committed: true);
                    break;
                case 10:
                    story.Add("delete");
                    await it.Leaf.Grain.DeleteAsync(it.Key);
                    holds.Clear();
                    break;
                case 11:
                    story.Add("snapshot");
                    await StoreSnapshotAsync(it);
                    break;
                case 12:
                    story.Add("opens");
                    it.Leaf.Crash();
                    await it.Leaf.ActivateAsync();
                    break;
                case 13:
                    var reads = random.Next(2) == 0;
                    story.Add(reads ? "reads on" : "is rebuilt");
                    await (reads ? it.Leaf.Grain.DriveStarvedCheckpointAsync() : RebuildAsync(it));
                    break;
                case 14:
                    // A leaf reads its log while it serves, and need not read as far as the log goes by now.
                    story.Add("reads on, and meanwhile (");
                    var (calls, before) = (random.Next(1, 4), random.Next(3));
                    foreach (var log in it.Leaf.Wal)
                    {
                        log.OnRead = async () =>
                        {
                            if (before-- > 0)
                                return;
                            while (calls-- > 0)
                                await StepAsync(isMeanwhile: true);
                        };
                    }

                    await it.Leaf.Grain.DriveStarvedCheckpointAsync();
                    foreach (var log in it.Leaf.Wal)
                        log.OnRead = null;
                    story.Add(")");
                    break;
                case 15:
                    story.Add("opens from a snapshot that claims less");
                    await ReadAfterAsync(it, "opens from a snapshot that claims less", it.Key);
                    break;
                case 16 when !hasBeenBusy:
                    // More than an opening leaf holds back until it has read all.
                    story.Add("70 batches end on another key");
                    hasBeenBusy = true;
                    await it.GoOnAsync(70);
                    break;
            }

            await CheckAsync("open leaf");
        }

        await it.PadAsync();
        foreach (var way in new[] { "reads on", "opens from the log", "opens from a snapshot", "is rebuilt" })
        {
            if (way == "is rebuilt")
                await RebuildAsync(it);
            else
                await ReadAfterAsync(it, way, it.Key);
            await CheckAsync(way);
            foreach (var batch in decided)
                await EndAsync(batch);
            await CheckAsync(way + ", all ends again");
        }

        void Confirm(BatchInAStory batch)
        {
            story.Add(batch.Staged is null ? "the delete is confirmed" : $"{batch.Amount} is confirmed");
            it.Decide(batch.Id);
            decided.Add(batch);
            open.Remove(batch);
            if (batch.Staged is null)
            {
                holds.Clear();
                open.ForEach(static earlier => earlier.IsDeleted = true);
            }
            else if (!batch.IsDeleted)
            {
                holds.Add(batch.Amount);
            }
        }

        async Task EndAsync(BatchInAStory batch)
        {
            if (batch.Staged is { } staged && random.Next(2) == 0)
                await BPlusLeafGrainTests.EndAsync(it, batch.Id, staged);
            else
                await it.Leaf.Grain.ApplyTxTerminalAsync(batch.Id, committed: true);
        }
    }

    /// <summary>A batch that adds an amount, or one that deletes the key if nothing is staged.</summary>
    private sealed record BatchInAStory(Guid Id, int Amount, (byte[] Value, byte[] Delta)? Staged)
    {
        /// <summary>A batch's delete that was prepared later has been confirmed.</summary>
        internal bool IsDeleted { get; set; }
    }

    /// <summary>
    /// The key has 8 from a batch, a batch deletes it, and another batch adds 2 in between and ends first. In a tree that declares its kind the delete finds a
    /// newer row and removes nothing, as in v10.6.0 (issue #7192). An opening says the same: else a cluster whose silo has stopped would differ from the
    /// other one for good. In a tree that declares nothing the delete removes the 8.
    /// </summary>
    // g and b prepare the changes, v the delete, i adds 4 at once; a capital is the batch's end.
    [TestCase("gGvbBV", 10, 2)]
    [TestCase("gvGbBV", 10, 2)]
    [TestCase("gvbGBV", 10, 2)]
    [TestCase("igGvbBV", 14, 2)]
    [TestCase("giGvbBV", 14, 2)]
    [TestCase("gGvV", null, null)]
    [TestCase("gvVG", null, null)]
    public async Task What_a_batchs_delete_leaves_is_the_same_after_every_opening(string order, int? declared, int? undeclared)
    {
        foreach (var isDeclared in new[] { true, false })
        {
            foreach (var how in new[] { "stays open", "opens from the log", "opens from a snapshot", "online snapshot", "a backup of the whole log" })
            {
                var it = isDeclared ? new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { ClusterId = "here" }
                    : new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
                await it.OpenAsync();
                var batches = "gbv".ToDictionary(static name => name, static _ => Guid.NewGuid());
                foreach (var step in order)
                {
                    switch (step)
                    {
                        case 'i': await it.WriteAsync(it.Key, 4); break;
                        case 'g': await StageOnAsync(it.Leaf.Grain, batches[step], 8, it.Key); break;
                        case 'b': await StageOnAsync(it.Leaf.Grain, batches[step], 2, it.Key); break;
                        case 'v': await StageOnAsync(it.Leaf.Grain, batches[step], null, it.Key); break;
                        default: await it.CommitAsync(batches[char.ToLowerInvariant(step)]); break;
                    }
                }

                var shown = how switch
                {
                    "stays open" => await it.ReadAsync(it.Key),
                    "a backup of the whole log" => FoldOf(it.Leaf.Wal, it.Key, isDeclared ? "here" : null, declared: isDeclared ? LatticeMergeMode.GCounter : null) is { } value ? it.Decode(value) : null,
                    _ => await ReadAfterAsync(it, how, it.Key),
                };
                Assert.That(shown, Is.EqualTo(isDeclared ? declared : undeclared), $"declared: {isDeclared}, {how}");
            }
        }
    }

    /// <summary>
    /// A backup folds a log that v10.6.0 has written. Its records name neither the delete a change was made on nor the batches a delete had found open. The
    /// batch's end in the log says that its change was over before the delete, which another cluster's batch or a caller here made: it is gone. One that ended
    /// after the delete counts, as on a leaf of v10.6.0. So does one that was prepared after it, also if only another shard's end is there, whose clock is behind.
    /// </summary>
    [Test]
    public void A_backup_of_a_log_of_v10_6_0_leaves_out_what_had_ended_before_the_delete(
        [Values("another cluster's batch", "a caller here")] string by, [Values("before", "after", "prepared after, and another shard's clock is behind")] string ended, [Values(null, "here")] string? change)
    {
        static HybridLogicalClock At(int ticks) => new() { WallClockTicks = ticks };
        var (added, deletes) = (Guid.NewGuid(), Guid.NewGuid());
        var shapes = new CrdtShapeRegistry();
        shapes.Register(MaterialiserTreeId, CrdtShape.ForGCounter());
        var folder = new SnapshotProjectionFolder(MaterialiserTreeId, shapes, localOriginClusterId: "here") { Shard = 0, DeclaredKind = LatticeMergeMode.GCounter };
        var isTheirs = by.StartsWith("another");
        LatticeMutation[] log =
        [
            new() { TreeId = MaterialiserTreeId, Kind = MutationKind.Set, Key = "k", Value = GCounterState(("old", 16), ("r8", 8)), Delta = GCounterDeltaBytes("r8", 8), Mode = LatticeMergeMode.GCounter, Timestamp = At(ended.StartsWith("prepared") ? 35 : 10), TransactionId = added, IsPrepared = true, PrepareStampOriginal = true, OriginClusterId = change },
            new() { TreeId = MaterialiserTreeId, Kind = MutationKind.Delete, Key = "k", IsTombstone = true, Mode = LatticeMergeMode.GCounter, Timestamp = At(30), OriginClusterId = isTheirs ? "west" : change, TransactionId = isTheirs ? deletes : Guid.Empty, IsBackstop = isTheirs, IsMigrated = isTheirs },
        ];
        LatticeMutation[] ends = [new() { TreeId = MaterialiserTreeId, Kind = MutationKind.TxCommit, Key = "0", TransactionId = added, Timestamp = At(ended == "after" ? 40 : 20), ShardIndex = ended.StartsWith("prepared") ? 1 : 0 }];

        foreach (var record in log)
            folder.Apply(record, 0, record.Timestamp.WallClockTicks);
        folder.CancelChangesBeforeDeletesOf(ends);
        foreach (var end in folder.InApplyOrder(ends))
            folder.Apply(end);

        var row = folder.Materialize().Single(static row => row.Key == "k");
        long? shown = row.Value.IsTombstone ? null : ((GCounter)CrdtShape.ForGCounter().DeserializeState(row.Value.Value!)).Value;
        Assert.That(shown, Is.EqualTo(ended == "before" ? null : (long?)8));
    }
}
