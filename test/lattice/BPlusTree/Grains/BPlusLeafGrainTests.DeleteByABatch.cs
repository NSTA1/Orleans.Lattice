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
}
