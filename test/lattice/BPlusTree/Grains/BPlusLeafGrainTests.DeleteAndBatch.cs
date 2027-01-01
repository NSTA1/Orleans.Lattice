using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Deletes and atomic batches over the same keys (#7006). A leaf that opens again holds exactly
/// what it held before, whichever log partition it reads last.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private sealed class DeletedBatchLeaf(LatticeMergeMode mode, bool range, int rangeIn, int readLast)
    {
        internal DeferredWorkLeaf Leaf { get; private init; } = new() { WritesLog = true, MergeMode = mode };

        /// <summary>The tree declares no kind of value, as every tree in which a caller may delete a counter.</summary>
        internal bool Undeclared
        {
            init => Leaf = value ? new() { WritesLog = true } : Leaf;
        }

        /// <summary>How the leaf handles CRDT values, in a tree that declares no kind. Not with the settings that replace the leaf.</summary>
        internal CrdtShapeRegistry Shapes
        {
            init => Leaf = new() { WritesLog = true, Shapes = value };
        }

        /// <summary>The id of the leaf's cluster. Not with the settings that replace the leaf.</summary>
        internal string ClusterId
        {
            init => Leaf = new() { WritesLog = true, MergeMode = Leaf.MergeMode, ClusterId = value };
        }

        /// <summary>The tree is replicated and holds plain values. The value is the cluster's id.</summary>
        internal string ReplicatedIn
        {
            init => Leaf = new() { WritesLog = true, MergeMode = LatticeMergeMode.LwwRegister, ClusterId = value };
        }

        /// <summary>The tree declares nothing in a cluster that has an id. A batch may put a counter's changes into it, and what another cluster wrote can be told apart.</summary>
        internal string UndeclaredIn
        {
            init => Leaf = new() { WritesLog = true, ClusterId = value };
        }

        /// <summary>How many unfinished records the leaf may keep in its row. Set after <see cref="Undeclared"/>.</summary>
        internal int Cap
        {
            init => Leaf = new() { WritesLog = true, MergeMode = Leaf.MergeMode, Cap = value };
        }

        /// <summary>The leaf's read position follows its own writes. Not with the settings that replace the leaf.</summary>
        internal LiveAdvanceRig FollowedBy
        {
            init => Leaf = new(value) { WritesLog = true, MergeMode = Leaf.MergeMode };
        }

        /// <summary>The tree declares nothing at first, and can be enabled for replication while the leaf runs.</summary>
        internal bool CanBeEnabled
        {
            init => Leaf = value ? new() { WritesLog = true, LearnsMergeMode = true } : Leaf;
        }

        /// <summary>The leaf's row is written rarely.</summary>
        internal bool WritesRowRarely
        {
            init => Leaf = value ? new() { WritesLog = true, MergeMode = Leaf.MergeMode, Cap = Leaf.Cap, PersistInterval = TimeSpan.FromHours(1) } : Leaf;
        }

        private readonly HashSet<Guid> _committed = [];

        /// <summary>The key both touch, in partition 1.</summary>
        internal string Key { get; } = DeferredWorkKey(1, 20);

        /// <summary>A key the range also covers, so the leaf always has something to delete.</summary>
        internal string Neighbour { get; } = DeferredWorkKey(1, 21);

        /// <summary>The range's record goes where its first key hashes to.</summary>
        internal string RangeStart { get; } = DeferredWorkKey(rangeIn, 3);

        internal async Task OpenAsync()
        {
            Leaf.Registry.GetStatusAsync(Arg.Any<Guid>()).Returns(c => Task.FromResult(_committed.Contains(c.ArgAt<Guid>(0)) ? TxStatus.Committed : TxStatus.InFlight));
            Leaf.Registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(c => Task.FromResult(_committed.Contains(c.ArgAt<Guid>(0)) ? TxStatus.Committed : TxStatus.InFlight));
            Leaf.EditRow(row => row.ShardIndex = 0);
            await Leaf.ActivateAsync();
            await WriteAsync(Neighbour, 1);
        }

        internal byte[] Change(int amount) =>
            mode == LatticeMergeMode.GCounter ? GCounterDeltaBytes($"r{amount}", amount) : SingleAddOrSetDelta($"{amount}");

        /// <summary>
        /// The leaf writes the whole value for every change, as it does for maps, and not only when
        /// it is read. Set after <see cref="Undeclared"/>.
        /// </summary>
        internal bool WritesWholeValues
        {
            init
            {
                if (!value || IsPlain)
                    return;
                var streamed = mode == LatticeMergeMode.GCounter ? CrdtShape.ForGCounter() : CrdtShape.ForOrSet();
                var shapes = new CrdtShapeRegistry();
                shapes.Register(MaterialiserTreeId, new(
                    mode, streamed.DeserializeState, streamed.DeserializeDelta, streamed.MergeDelta, streamed.MergeStates,
                    streamed.CreateEmpty, streamed.SerializeState, streamed.SerializeDelta));
                Leaf = new() { WritesLog = true, MergeMode = Leaf.MergeMode, Shapes = shapes };
            }
        }

        internal bool IsPlain => mode == LatticeMergeMode.LwwRegister;

        /// <summary>The writes go through the batch methods of the leaf.</summary>
        internal bool WritesInBatches { get; init; }

        internal Task WriteAsync(string key, int amount, long expiresAtTicks) => Leaf.Grain.ApplyCrdtDeltaAsync(key, mode, Change(amount), expiresAtTicks);

        internal Task WriteAsync(string key, int amount) => (mode == LatticeMergeMode.LwwRegister, WritesInBatches) switch
        {
            (false, false) when Leaf.Cuts is not null => Leaf.Grain.ApplyCrdtDeltaStampedAsync(key, mode, Change(amount), 0, LiveAdvanceRig.Routing),
            (true, false) => Leaf.Grain.SetAsync(key, [(byte)amount]),
            (true, true) => Leaf.Grain.SetManyAsync([new(key, [(byte)amount])]),
            (false, false) => Leaf.Grain.ApplyCrdtDeltaAsync(key, mode, Change(amount)),
            (false, true) => Leaf.Grain.ApplyCrdtDeltaManyAsync([new(key, Change(amount))], mode),
        };

        internal async Task PrepareAsync(Guid batch, int amount, string? key = null)
        {
            using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
            if (mode == LatticeMergeMode.LwwRegister)
            {
                await BPlusLeafGrainTests.PrepareAsync(Leaf.Grain, batch, [(byte)amount], key ?? Key);
                return;
            }

            using var delta = LatticeDeltaContext.With(Change(amount));
            if (Leaf.Cuts is null)
            {
                await BPlusLeafGrainTests.PrepareAsync(Leaf.Grain, batch, "staged"u8.ToArray(), key ?? Key);
                return;
            }

            LatticeTransactionContext.Set(batch);
            using var prepared = LatticePreparedContext.BeginScope();
            await Leaf.Grain.SetStampedAsync(key ?? Key, "staged"u8.ToArray(), 0, LiveAdvanceRig.Routing);
            LatticeTransactionContext.Set(Guid.Empty);
        }

        internal void LogCommit(Guid batch)
        {
            _committed.Add(batch);
            Leaf.Wal[0].GrowTo(Math.Max(1, Leaf.Wal[0].NewestOffset + 1), _ => BuildTerminal(batch, committed: true));
        }

        /// <summary>The batch is decided; its end has reached neither the leaf nor the log.</summary>
        internal void Decide(Guid batch) => _committed.Add(batch);

        internal void LogEnd(Guid batch, bool committed)
        {
            Leaf.Wal[0].GrowTo(Math.Max(1, Leaf.Wal[0].NewestOffset + 1), _ => BuildTerminal(batch, committed));
        }

        internal async Task AbortAsync(Guid batch)
        {
            Leaf.Wal[0].GrowTo(Math.Max(1, Leaf.Wal[0].NewestOffset + 1), _ => BuildTerminal(batch, committed: false));
            await Leaf.Grain.ApplyTxTerminalAsync(batch, committed: false);
        }

        internal async Task CommitAsync(Guid batch)
        {
            LogCommit(batch);
            await Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
        }

        /// <summary>More batches on a third key, so that the story's own is no longer among the newest.</summary>
        internal async Task GoOnAsync(int batches)
        {
            for (var i = 0; i < batches; i++)
            {
                var batch = Guid.NewGuid();
                await PrepareAsync(batch, 1 + i, DeferredWorkKey(1, 40));
                await CommitAsync(batch);
            }
        }

        internal Task DeleteAsync() => range
            ? Leaf.Cuts is null
                ? Leaf.Grain.DeleteRangeAsync(RangeStart, Neighbour + "\0")
                : Leaf.Grain.DeleteRangeAndNextSiblingStampedAsync(RangeStart, Neighbour + "\0", null, LiveAdvanceRig.Routing)
            : Leaf.Grain.DeleteAsync(Key);

        /// <summary>Opens the leaf; the first opening ends at its <paramref name="cut"/>-th read of the log, if it has that many.</summary>
        internal async Task<bool> OpenCutShortAsync(int cut)
        {
            var reads = 0;
            foreach (var wal in Leaf.Wal)
            {
                wal.MaxRecordsPerSlice = 10;
                wal.OnRead = () => ++reads == cut ? throw new OperationCanceledException("cut short") : Task.CompletedTask;
            }

            try
            {
                await Leaf.ActivateAsync();
                return false;
            }
            catch (OperationCanceledException)
            {
                Leaf.Crash();
                await Leaf.ActivateAsync();
                return true;
            }
        }

        /// <summary>Makes one partition the longest, so that the opening reads it last.</summary>
        internal async Task PadAsync()
        {
            for (var i = 0; i < 40; i++)
                await WriteAsync(DeferredWorkKey(readLast, 60 + i), 1);
        }

        internal async Task<int?> ReadAsync(string key)
        {
            var value = await Leaf.Grain.GetAsync(key);
            return value is null ? null : Decode(value);
        }

        internal int Decode(byte[] value) => mode switch
        {
            LatticeMergeMode.LwwRegister => value[0],
            LatticeMergeMode.GCounter => (int)((GCounter)CrdtShape.ForGCounter().DeserializeState(value)).Value,
            _ => JsonLatticeSerializer<OrSet>.Default.Deserialize(value).Elements().Sum(e => int.Parse(System.Text.Encoding.UTF8.GetString(e))),
        };
    }

    private static readonly string[] DeletedBatchStories =
    [
        "committed, deleted",
        "committed, deleted, written",
        "written, deleted, written",
        "written, deleted, compacted, written",
        "written, prepared, deleted, committed, written",
        "prepared, deleted, committed",
        "written, prepared, deleted, committed",
        "prepared, commit logged, deleted, commit applied",
        "written, prepared, commit logged, deleted, commit applied",
        "prepared, delete stamped, committed, deleted",
        "written, prepared, delete stamped, committed, deleted",
        "prepared, delete stamped, clock moved, committed, deleted",
        "written, prepared, delete stamped, clock moved, committed, deleted",
        "written, delete stamped, written again, deleted",
        "deleted, prepared, committed",
        "written, deleted, prepared, committed",
        "prepared, deleted while the prepare is being logged, committed",
        "prepared, committed while the delete is being logged",
        "prepared while the delete is being logged, committed",
        "written, prepared while the delete is being logged, committed",
        "written, prepared, committed while the delete is being logged",
        "written, written while the delete is being logged",
        "deleted while a write is being logged, the write is answered first",
        "deleted while a write is being logged, the delete is answered first",
        "written, deleted while a write is being logged, the write is answered first",
        "written, deleted while a write is being logged, the delete is answered first",
        "prepared, deleted, aborted",
        "written, prepared, deleted, aborted",
    ];

    [Test]
    public async Task A_leaf_opens_again_with_exactly_what_a_delete_and_a_batch_left(
        [ValueSource(nameof(DeletedBatchStories))] string story,
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode,
        [Values("one key", "range logged in 0", "range logged in 1")] string delete,
        [Values(0, 1)] int readLast)
    {
        var (range, rangeIn) = (delete != "one key", delete.EndsWith('0') ? 0 : 1);
        var it = new DeletedBatchLeaf(mode, range, rangeIn, readLast);
        await LiveAsync(it, story);
        await it.PadAsync();
        var held1 = (await it.ReadAsync(it.Key), await it.ReadAsync(it.Neighbour));
        it.Leaf.Crash();

        await it.Leaf.ActivateAsync();
        var opened = (await it.ReadAsync(it.Key), await it.ReadAsync(it.Neighbour));
        Assert.That(opened, Is.EqualTo(held1), "the leaf opens with what it held");
    }

    /// <summary>
    /// A write that runs beside a delete ends up on one side of it: deleted with the key when the delete
    /// found that and the write was stamped first, and otherwise kept, without what the delete removed.
    /// </summary>
    [Test]
    public async Task A_write_beside_a_delete_is_before_it_or_after_it(
        [Values("written, written while the delete is being logged",
            "deleted while a write is being logged, the write is answered first",
            "deleted while a write is being logged, the delete is answered first",
            "written, deleted while a write is being logged, the write is answered first",
            "written, deleted while a write is being logged, the delete is answered first")] string story,
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode,
        [Values] bool range, [Values(0, 1)] int rangeIn, [Values] bool inBatches, [Values] bool undeclared, [Values] bool wholeValues)
    {
        var it = new DeletedBatchLeaf(mode, range, rangeIn, 1 - rangeIn) { WritesInBatches = inBatches, Undeclared = undeclared, WritesWholeValues = wholeValues };
        await LiveAsync(it, story);
        int? expected = story.EndsWith("while the delete is being logged") ? 7 : null;
        // A delete finds nothing to delete yet. A batch of CRDT changes is in the rows before it is logged.
        if (story.StartsWith("deleted") && !(inBatches && mode != LatticeMergeMode.LwwRegister))
            expected = 7;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        await it.PadAsync();
        it.Leaf.Crash();

        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "after it opened again");
    }

    /// <summary>Only a CRDT change of a key the delete reaches waits, and the wait ends also when the delete fails.</summary>
    [Test]
    public Task A_change_waits_only_for_a_delete_of_its_key_and_not_beyond_its_failure([Values] bool range, [Values] bool undeclared) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range, 1, 1) { Undeclared = undeclared };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        var held = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
        var delete = it.DeleteAsync();
        it.Leaf.Writer!.HoldReplies = null;

        await it.WriteAsync("zz-not-in-the-range", 1);
        var write = it.WriteAsync(it.Key, 7);
        Assert.That(write.IsCompleted, Is.False);
        held.SetException(new TimeoutException("no answer from the log"));

        Assert.That(async () => await delete, Throws.InstanceOf<TimeoutException>());
        await write;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(9), "the delete was never acknowledged");
    });

    /// <summary>
    /// The key moves to a new leaf while its write is being logged. The range delete was applied
    /// here before that, so the new leaf gets the delete and not the value.
    /// </summary>
    [Test]
    public Task A_write_the_range_delete_reached_is_deleted_also_when_its_key_moves_meanwhile([Values] bool inBatches) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, 1, 1) { WritesInBatches = inBatches };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        var held = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
        var write = it.WriteAsync(it.Key, 7);
        it.Leaf.Writer!.HoldReplies = null;
        await it.DeleteAsync();
        it.Leaf.State.State.HighKeyExclusive = it.Key;
        it.Leaf.State.State.NextSibling = GrainId.Create("leaf", "sibling");

        held.SetResult();
        await write;

        await it.Leaf.Sibling.Received(1).MergeManyAsync(
            Arg.Is<Dictionary<string, LwwValue<byte[]>>>(moved => moved.Count == 1 && moved[it.Key].IsTombstone), false);
    });

    /// <summary>A key is written again, and that waits for the log while a range delete removes the key, and the leaf reads its log on.</summary>
    private static async Task<(TaskCompletionSource Landing, Task Write)> DeleteUnderAWriteAsync(DeletedBatchLeaf it)
    {
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        var landing = it.Leaf.Writer!.HoldAppends = new TaskCompletionSource();
        var write = it.WriteAsync(it.Key, 7);
        it.Leaf.Writer!.HoldAppends = null;
        await it.DeleteAsync();
        await it.Leaf.Grain.DriveStarvedCheckpointAsync();
        return (landing, write);
    }

    /// <summary>
    /// The write is deleted when it lands (#7027), and must not come back when the leaf opens from a
    /// snapshot stored before that, which does not know why it was deleted.
    /// </summary>
    [Test]
    public async Task A_write_the_range_delete_reached_stays_deleted_when_a_snapshot_was_stored_before_it_landed(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode, [Values(0, 1)] int rangeIn, [Values] bool inBatches)
    {
        var it = new DeletedBatchLeaf(mode, range: true, rangeIn, 1) { WritesInBatches = inBatches };
        var (landing, write) = await DeleteUnderAWriteAsync(it);
        await it.Leaf.Grain.CaptureSnapshotAsync();
        Assert.That(it.Leaf.Stored, Is.Not.Null, "precondition: a snapshot is stored");

        landing.SetResult();
        await write;
        Assert.That(await it.ReadAsync(it.Key), Is.Null, "the open leaf");
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.Null, "after it opened again");
    }

    /// <summary>
    /// Two changes of a CRDT value are logged at the same time (#7036). Both count, whether or not
    /// the leaf had the value in memory, and the one a delete came after goes with it.
    /// </summary>
    [Test]
    public Task Two_changes_that_are_logged_at_the_same_time_both_count(
        [Values("a new key", "the first ones after an opening", "in memory", "the key deleted between them", "its range deleted between them", "deleted while both wait", "deleted while both wait, answered last")] string how,
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode,
        [Values] bool secondAnsweredFirst, [Values] bool undeclared, [Values] bool wholeValues) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(mode, how.Contains("range"), 1, 1) { Undeclared = undeclared, WritesWholeValues = wholeValues };
        await it.OpenAsync();
        if (how != "a new key")
            await it.WriteAsync(it.Key, 2);
        if (how == "the first ones after an opening")
        {
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }

        (TaskCompletionSource Answer, Task Change) Begin(int amount)
        {
            var answer = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
            var change = it.WriteAsync(it.Key, amount);
            it.Leaf.Writer!.HoldReplies = null;
            return (answer, change);
        }

        var first = Begin(3);
        if (how.EndsWith("deleted between them"))
            await it.DeleteAsync();
        var second = Begin(7);
        var deleteAnswer = new TaskCompletionSource();
        if (how.EndsWith("answered last"))
            it.Leaf.Writer!.HoldReplies = deleteAnswer;
        var delete = how.StartsWith("deleted while both wait") ? it.DeleteAsync() : Task.CompletedTask;
        it.Leaf.Writer!.HoldReplies = null;
        if (!how.EndsWith("answered last"))
            await delete;
        foreach (var (answer, change) in secondAnsweredFirst ? [second, first] : new[] { first, second })
        {
            answer.SetResult();
            await change;
        }

        deleteAnswer.SetResult();
        await delete;
        AssertDigestMatchesRows(it.Leaf);
        int? expected = how switch
        {
            "a new key" => 10,
            "the first ones after an opening" or "in memory" => 12,
            "deleted while both wait" or "deleted while both wait, answered last" => null,
            _ => 7,
        };
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        await it.PadAsync();
        it.Leaf.Crash();

        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "after it opened again");
    });

    /// <summary>
    /// A change of a counter is being logged when a range delete removes the counter, and the change
    /// with it. The next change starts anew, and the deleted one must not come back with it.
    /// </summary>
    [Test]
    public Task A_change_after_a_range_delete_leaves_out_an_older_one_that_lands_late(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode,
        [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast,
        [Values] bool olderLandsFirst, [Values] bool undeclared, [Values] bool wholeValues, [Values] bool atomic) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(mode, range: true, rangeIn, readLast) { Undeclared = undeclared && !atomic, WritesWholeValues = wholeValues };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        var answer = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
        var older = it.WriteAsync(it.Key, 3);
        it.Leaf.Writer!.HoldReplies = null;
        await it.DeleteAsync();
        if (atomic)
        {
            // The batch's commit has no record that could name the delete; the next change does.
            var batch = Guid.NewGuid();
            await it.PrepareAsync(batch, 5);
            await it.CommitAsync(batch);
        }

        var nextAnswer = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
        var next = it.WriteAsync(it.Key, 7);
        it.Leaf.Writer!.HoldReplies = null;
        foreach (var (reply, change) in olderLandsFirst ? new[] { (answer, older), (nextAnswer, next) } : [(nextAnswer, next), (answer, older)])
        {
            reply.SetResult();
            await change;
        }

        var held = await it.ReadAsync(it.Key);
        Assert.That(held, Is.EqualTo(atomic ? 12 : 7), "the open leaf");
        await it.PadAsync();
        it.Leaf.Crash();

        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(held), "after it opened again");
    });

    /// <summary>The counter as another shard holds it now, for a copy to this one.</summary>
    private static async Task<LwwValue<byte[]>> RowOfAnotherShardAsync(DeletedBatchLeaf it, int amount, string writer = "other")
    {
        var shape = CrdtShape.ForGCounter();
        var state = shape.CreateEmpty();
        shape.MergeDelta(state, shape.DeserializeDelta(GCounterDeltaBytes(writer, amount)));
        return LwwValue<byte[]>.Create(shape.SerializeState(state), HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()));
    }

    /// <summary>
    /// A shard split copies a counter, the old shard deletes it with its range and increases it
    /// again, and a later pass of the copy brings the new amount (#7038). The deleted one does not
    /// come back. The old shard sends its delete along, or this one knows only what it copied. This shard
    /// increases the counter once the map has changed, which is after that copy and before the last one.
    /// </summary>
    [Test]
    public async Task A_counter_that_is_copied_again_after_its_deletion_holds_only_the_new_amount(
        [Values] bool forwarded, [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast, [Values] bool increasedHereToo, [Values] bool thirdPass, [Values] bool undeclared)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, rangeIn, readLast) { Undeclared = undeclared };
        await it.OpenAsync();
        async Task CopyAsync(int amount, string writer) => await it.Leaf.Grain.MergeManyAsync(
            new() { [it.Key] = await RowOfAnotherShardAsync(it, amount, writer) }, isCrossShardMigration: true);
        await CopyAsync(2, "first");
        var stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var log = it.Leaf.Wal[rangeIn];
        log.GrowTo(Math.Max(1, log.NewestOffset + 1), _ => BuildDeleteRange(it.RangeStart, it.Key + "\0", stamp.WallClockTicks, treeId: MaterialiserTreeId) with
        {
            Timestamp = stamp, ShardIndex = 1, DeleteScope = new(), MatchedKeys = [it.Key],
        });
        if (forwarded)
            await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = LwwValue<byte[]>.Tombstone(stamp) }, isCrossShardMigration: true);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        if (forwarded)
            Assert.That(await it.ReadAsync(it.Key), Is.Null, "precondition: deleted");
        await CopyAsync(8, "second");
        if (increasedHereToo)
            await it.WriteAsync(it.Key, 5);
        if (thirdPass)
            await CopyAsync(8, "second");
        var expected = increasedHereToo ? 13 : 8;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        await it.PadAsync();
        it.Leaf.Crash();

        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "after it opened again");
    }

    /// <summary>
    /// A shard split copies a counter here while it is being increased (#7038). The copied amount
    /// and the increase both count, whichever was sent and whichever is answered first.
    /// </summary>
    [Test]
    public Task A_counter_that_is_increased_while_it_is_copied_keeps_both_amounts(
        [Values] bool isNewHere, [Values] bool increaseSentFirst, [Values] bool increaseAnsweredFirst, [Values] bool copiedAgain, [Values] bool undeclared) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 1) { Undeclared = undeclared };
        await it.OpenAsync();
        if (!isNewHere)
            await it.WriteAsync(it.Key, 2);
        var row = await RowOfAnotherShardAsync(it, 10);
        Task CopyAsync() => it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row }, isCrossShardMigration: true);

        (TaskCompletionSource Answer, Task Call) Begin(Func<Task> call)
        {
            var answer = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
            var running = call();
            it.Leaf.Writer!.HoldReplies = null;
            return (answer, running);
        }

        (TaskCompletionSource Answer, Task Call) increase = default;
        if (increaseSentFirst)
            increase = Begin(() => it.WriteAsync(it.Key, 7));
        var copy = Begin(CopyAsync);
        if (!increaseSentFirst)
            increase = Begin(() => it.WriteAsync(it.Key, 7));
        foreach (var (answer, call) in increaseAnsweredFirst ? new[] { increase, copy } : [copy, increase])
        {
            answer.SetResult();
            await call;
        }

        if (copiedAgain)
            await CopyAsync();
        var live = await it.ReadAsync(it.Key);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        int? expected = isNewHere ? 17 : 19;
        Assert.That((live, await it.ReadAsync(it.Key)), Is.EqualTo((expected, expected)), "the open leaf, and after it opened again");
    });

    /// <summary>
    /// A batch's counter reaches a leaf that has no prepare for it, and is joined with the row. An
    /// increase that is logged at the same time counts as well.
    /// </summary>
    [Test]
    public Task A_counter_a_batch_brings_without_a_prepare_counts_beside_an_increase(
        [Values] bool isNewHere, [Values] bool increaseSentFirst, [Values] bool increaseAnsweredFirst, [Values] bool deletedBefore) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 1);
        await it.OpenAsync();
        if (!isNewHere)
            await it.WriteAsync(it.Key, 2);
        if (deletedBefore)
            await it.DeleteAsync();
        var batch = Guid.NewGuid();
        var brought = (await RowOfAnotherShardAsync(it, 10)).Value!;
        it.LogCommit(batch);

        (TaskCompletionSource Answer, Task Call) Begin(Func<Task> call)
        {
            var answer = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
            var running = call();
            it.Leaf.Writer!.HoldReplies = null;
            return (answer, running);
        }

        Task CommitAsync() => it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [it.Key] = brought });
        Task IncreaseAsync() => it.WriteAsync(it.Key, 7);
        var first = Begin(increaseSentFirst ? IncreaseAsync : CommitAsync);
        var second = Begin(increaseSentFirst ? CommitAsync : IncreaseAsync);
        foreach (var (answer, call) in increaseSentFirst == increaseAnsweredFirst ? new[] { first, second } : [second, first])
        {
            answer.SetResult();
            await call;
        }

        var expected = isNewHere || deletedBefore ? 17 : 19;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        await it.PadAsync();
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "after it opened again");
    });

    /// <summary>
    /// A range delete ends, and then a batch commits a key this leaf has no prepare for. The caller was
    /// told of the commit after the delete, so the value can be read, though its prepare is older.
    /// </summary>
    [Test]
    public async Task A_value_a_batch_brings_after_a_range_delete_can_be_read([Values(0, 1)] int rangeIn)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, rangeIn, 1);
        await it.OpenAsync();
        var prepared = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        await it.DeleteAsync();
        var batch = Guid.NewGuid();
        it.LogCommit(batch);

        using (LatticeOriginalPrepareStampContext.With(new() { [it.Key] = prepared }))
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [it.Key] = [7] });

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(7));
    }

    /// <summary>docs/lattice/ttl.md: "A durable (no-TTL) CRDT write leaves any existing expiry unchanged." A batch's change that comes once the key has expired brings it back where the tree declares its kind.</summary>
    [Test]
    public async Task A_counter_a_batch_brings_leaves_the_expiry_as_it_is([Values] bool expired)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 1);
        await it.OpenAsync();
        var expiry = DateTime.UtcNow.AddHours(expired ? -1 : 1).Ticks;
        await it.Leaf.Grain.ApplyCrdtDeltaAsync(it.Key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r2", 2), expiry);
        var batch = Guid.NewGuid();
        it.LogCommit(batch);
        await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [it.Key] = (await RowOfAnotherShardAsync(it, 10)).Value! });

        var held = (await it.ReadAsync(it.Key), it.Leaf.Grain.EntriesForTest[it.Key].ExpiresAtTicks);
        Assert.That(held, Is.EqualTo(expired ? (12, 0L) : (12, expiry)), "the open leaf");
        await it.PadAsync();
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That((await it.ReadAsync(it.Key), it.Leaf.Grain.EntriesForTest[it.Key].ExpiresAtTicks), Is.EqualTo(held), "after it opened again");
    }

    /// <summary>A division takes the counter while the batch's value is being logged: its owner gets that value, not the old row again.</summary>
    [Test]
    public Task A_counter_a_batch_brings_goes_on_alone_when_a_division_takes_it([Values] bool increasedMeanwhile) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 1);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        var batch = Guid.NewGuid();
        var brought = (await RowOfAnotherShardAsync(it, 10)).Value!;
        List<(byte[] Value, bool HasStamp)> sent = [];
        it.Leaf.Sibling.When(s => s.ApplyTxTerminalAsync(batch, true, Arg.Any<IReadOnlyDictionary<string, byte[]>?>())).Do(call =>
            sent.Add((call.ArgAt<IReadOnlyDictionary<string, byte[]>>(2)[it.Key], LatticeOriginalPrepareStampContext.TryGetStamp(it.Key, out _))));

        var answer = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
        var settling = it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [it.Key] = brought });
        it.Leaf.Writer!.HoldReplies = null;
        if (increasedMeanwhile)
            await it.WriteAsync(it.Key, 7);
        it.Leaf.State.State.HighKeyExclusive = it.Key;
        it.Leaf.State.State.NextSibling = ((IGrainBase)it.Leaf.Sibling).GrainContext.GrainId;
        answer.SetResult();
        await settling;

        Assert.That(sent, Is.EqualTo(new[] { (brought, true) }).Using<(byte[] Value, bool HasStamp)>(static (a, b) => a.HasStamp == b.HasStamp && a.Value.SequenceEqual(b.Value)));
    });

    /// <summary>The same when the other change comes from the batch method or from an atomic batch (#7036).</summary>
    [Test]
    public Task A_change_that_lands_after_a_batch_of_changes_counts_beside_it([Values] bool atomic, [Values] bool singleFirst) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 1);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        var batch = Guid.NewGuid();
        if (atomic)
            await it.PrepareAsync(batch, 7);

        var answer = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
        var single = singleFirst ? it.WriteAsync(it.Key, 3) : null;
        var other = atomic ? it.CommitAsync(batch) : it.Leaf.Grain.ApplyCrdtDeltaManyAsync([new(it.Key, GCounterDeltaBytes("r7", 7))], LatticeMergeMode.GCounter);
        single ??= it.WriteAsync(it.Key, 3);
        it.Leaf.Writer!.HoldReplies = null;
        answer.SetResult();
        await Task.WhenAll(single, other);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(12), "the open leaf");
        AssertDigestMatchesRows(it.Leaf);
        await it.PadAsync();
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(12), "after it opened again");
    });

    /// <summary>
    /// Two changes that were logged at the same time stand in the log in the other order (#7036).
    /// Both count, and reading them again changes nothing.
    /// </summary>
    [Test]
    public async Task Two_changes_count_in_either_order_in_the_log([Values] bool onADeletedRow)
    {
        var leaf = new DeferredWorkLeaf();
        LatticeMutation Change(int amount, long at, HybridLogicalClock? on = null) => new()
        {
            TreeId = MaterialiserTreeId, Kind = MutationKind.Set, Key = DeferredWorkKey(1), Mode = LatticeMergeMode.GCounter,
            Delta = GCounterDeltaBytes($"r{amount}", amount), Timestamp = new() { WallClockTicks = at }, BuildsOnDelete = on,
        };
        LatticeMutation[] log = [Change(2, 100), Change(7, 300, onADeletedRow ? new() { WallClockTicks = 250 } : null), Change(3, 200)];
        leaf.Wal[1].GrowTo(log.Length, o => log[(int)o - 1]);

        await leaf.ActivateAsync();
        leaf.Crash();
        await leaf.ActivateAsync();

        var held = (GCounter)CrdtShape.ForGCounter().DeserializeState((await leaf.Grain.GetAsync(DeferredWorkKey(1)))!);
        Assert.That(held.Value, Is.EqualTo(onADeletedRow ? 7 : 12), "the delete came after the 2 and the 3");
    }

    /// <summary>The leaf keeps its digest up to date row by row; a new one from all rows has to be the same.</summary>
    private static void AssertDigestMatchesRows(DeferredWorkLeaf leaf)
    {
        var kept = leaf.Grain.PersistedProjectionHash;
        Assert.That(kept, Is.Not.Null);
        leaf.State.State.ProjectionHash = null;
        leaf.Grain.GetProjectionDigestAsync().GetAwaiter().GetResult();
        Assert.That(kept, Is.EqualTo(leaf.Grain.PersistedProjectionHash), "the leaf's digest");
    }

    /// <summary>A write sent after the range delete has answered stays, wherever the clock was moved to.</summary>
    [Test]
    public async Task A_write_after_a_range_delete_stays(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode, [Values] bool deleteFromTheFuture)
    {
        var it = new DeletedBatchLeaf(mode, range: true, 1, 1);
        await it.OpenAsync();
        var clock = await it.Leaf.Grain.GetClockAsync();
        using (deleteFromTheFuture ? LatticeHlcOverrideContext.With(clock with { WallClockTicks = clock.WallClockTicks + TimeSpan.TicksPerHour }) : null)
            await it.DeleteAsync();
        await it.WriteAsync(it.Key, 7);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(7));
        await it.PadAsync();
        it.Leaf.Crash();

        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(7));
    }

    /// <summary>
    /// A value that brings a stamp older than the range delete is deleted by it if the delete found the
    /// key, as by a single delete. A CRDT change is new to the leaf whatever its stamp, and is kept.
    /// </summary>
    [Test]
    public async Task A_write_that_comes_after_a_range_delete_with_an_older_stamp_opens_as_it_was(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode,
        [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast, [Values] bool found)
    {
        var it = new DeletedBatchLeaf(mode, range: true, rangeIn, readLast);
        await it.OpenAsync();
        if (found)
            await it.WriteAsync(it.Key, 2);
        var older = await it.Leaf.Grain.GetClockAsync();
        await it.DeleteAsync();
        using (LatticeHlcOverrideContext.With(older))
            await it.WriteAsync(it.Key, 7);
        int? expected = found && mode == LatticeMergeMode.LwwRegister ? null : 7;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected));
        await it.PadAsync();
        it.Leaf.Crash();

        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected));
    }

    /// <summary>
    /// The same with many batches after it: the opening then applies the story's commit before it
    /// has read the log to its end, and still has to respect a range delete it has only set aside.
    /// </summary>
    [Test]
    public async Task A_leaf_opens_with_what_it_held_when_many_batches_came_after(
        [ValueSource(nameof(DeletedBatchStories))] string story,
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode,
        [Values(0, 1)] int rangeIn,
        [Values(0, 1)] int readLast,
        [Values] bool cutShort)
    {
        for (var cut = 1; ; cut += 3)
        {
            var it = new DeletedBatchLeaf(mode, range: true, rangeIn, readLast);
            await LiveAsync(it, story);
            await it.GoOnAsync(70);
            for (var i = 0; i < 3; i++)
                await it.PadAsync();
            var held = (await it.ReadAsync(it.Key), await it.ReadAsync(it.Neighbour), await it.ReadAsync(DeferredWorkKey(1, 40)));
            it.Leaf.Crash();
            var wasCut = await it.OpenCutShortAsync(cutShort ? cut : 0);

            var opened = (await it.ReadAsync(it.Key), await it.ReadAsync(it.Neighbour), await it.ReadAsync(DeferredWorkKey(1, 40)));
            Assert.That(opened, Is.EqualTo(held), $"cut at read {cut}");
            if (!wasCut)
                return;
        }
    }

    /// <summary>A range delete passes over a row that has expired, and over what a batch had prepared for it.</summary>
    [Test]
    public async Task A_batch_on_an_expired_row_opens_as_the_range_delete_left_it(
        [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast, [Values] bool committedFirst)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, rangeIn, readLast);
        await it.OpenAsync();
        await it.Leaf.Grain.SetAsync(it.Key, [2], DateTimeOffset.UtcNow.AddMilliseconds(30).UtcTicks);
        await Task.Delay(60);
        Assert.That(await it.ReadAsync(it.Key), Is.Null, "precondition: the row has expired");
        var batch = Guid.NewGuid();
        await it.PrepareAsync(batch, 3);
        if (committedFirst)
            await it.CommitAsync(batch);
        await it.DeleteAsync();
        if (!committedFirst)
            await it.CommitAsync(batch);
        await it.PadAsync();
        var held = await it.ReadAsync(it.Key);
        it.Leaf.Crash();

        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(held));
    }

    /// <summary>The same for deletes and single changes in a tree that declares no kind of value.</summary>
    [Test]
    public async Task A_leaf_opens_with_the_counter_it_held_in_a_tree_that_declares_none(
        [Values("written, deleted, written", "written, deleted, compacted, written", "written, delete stamped, written again, deleted")] string story,
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode,
        [Values] bool range, [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast)
    {
        var it = new DeletedBatchLeaf(mode, range, rangeIn, readLast) { Undeclared = true };
        await LiveAsync(it, story);
        await it.PadAsync();
        var held = (await it.ReadAsync(it.Key), await it.ReadAsync(it.Neighbour));
        it.Leaf.Crash();

        await it.Leaf.ActivateAsync();

        Assert.That((await it.ReadAsync(it.Key), await it.ReadAsync(it.Neighbour)), Is.EqualTo(held));
    }

    /// <summary>
    /// The first opening ends at its n-th read of the log, row write or stored snapshot, for every
    /// n, and the silo is gone: the next one goes on from what was stored by then.
    /// </summary>
    [Test]
    public async Task A_leaf_opens_with_what_it_held_after_an_opening_that_was_cut_short(
        [ValueSource(nameof(DeletedBatchStories))] string story,
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode,
        [Values] bool range,
        [Values(0, 1)] int readLast,
        [Values("read", "row write", "snapshot")] string cutAt)
    {
        for (var cut = 1; ; cut++)
        {
            var it = new DeletedBatchLeaf(mode, range, 1 - readLast, readLast);
            await LiveAsync(it, story);
            await it.PadAsync();
            var held = (await it.ReadAsync(it.Key), await it.ReadAsync(it.Neighbour));
            it.Leaf.Crash();

            var steps = 0;
            void Step(string kind)
            {
                if (kind == cutAt && ++steps == cut)
                {
                    it.Leaf.Crash();
                    throw new IOException("the silo is gone");
                }
            }

            foreach (var wal in it.Leaf.Wal)
            {
                wal.MaxRecordsPerSlice = 3;
                wal.OnRead = () =>
                {
                    Step("read");
                    return Task.CompletedTask;
                };
            }

            it.Leaf.OnRowWrite = () => Step("row write");
            it.Leaf.OnSave = blob =>
            {
                it.Leaf.Stored = blob;
                Step("snapshot");
                return LeafSnapshotSaveOutcome.Kept;
            };
            try
            {
                await it.Leaf.ActivateAsync();
            }
            catch (IOException)
            {
            }

            var ended = steps < cut;
            it.Leaf.Crash();
            it.Leaf.OnRowWrite = null;
            it.Leaf.OnSave = null;
            foreach (var wal in it.Leaf.Wal)
                wal.OnRead = null;
            await it.Leaf.ActivateAsync();
            var opened = (await it.ReadAsync(it.Key), await it.ReadAsync(it.Neighbour));
            Assert.That(opened, Is.EqualTo(held), $"cut at {cutAt} {cut}");
            if (ended)
                return;
        }
    }

    /// <summary>
    /// Every leaf of a shard reads a range delete's record, whichever of them wrote it. A leaf that
    /// holds only a prepare in the range has nothing to delete and writes none, and another leaf's
    /// record names only that leaf's keys.
    /// </summary>
    [Test]
    public async Task A_range_delete_another_leaf_logged_leaves_a_batch_committed_after_it_alone(
        [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast, [Values] bool otherLeafIsAbove)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, rangeIn, readLast);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        await it.PrepareAsync(batch, 3);
        var wal = it.Leaf.Wal[rangeIn];
        wal.GrowTo(Math.Max(1, wal.NewestOffset + 1), _ => BuildDeleteRange(
            it.RangeStart, "zz", DateTimeOffset.UtcNow.UtcTicks, treeId: MaterialiserTreeId) with
        {
            MatchedKeys = [otherLeafIsAbove ? "zy" : it.RangeStart],
            DeleteScope = DeleteScope.NoneOpen,
        });
        await it.CommitAsync(batch);
        await it.PadAsync();
        it.Leaf.Crash();

        await it.Leaf.ActivateAsync();

        Assert.That((await it.ReadAsync(it.Key), await it.ReadAsync(it.Neighbour)), Is.EqualTo(((int?)3, (int?)1)));
    }

    /// <summary>
    /// A replicated prepare brings its stamp along and can arrive after a delete with a newer one.
    /// The stamps then do not say that it was there when the delete came.
    /// </summary>
    [Test]
    public async Task A_prepare_that_arrived_after_the_delete_with_an_older_stamp_is_kept([Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast)
    {
        for (var cut = 1; ; cut++)
        {
            var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, rangeIn, readLast);
            await it.OpenAsync();
            var older = await it.Leaf.Grain.GetClockAsync();
            await it.WriteAsync(it.Neighbour, 2);
            await it.DeleteAsync();
            var batch = Guid.NewGuid();
            using (LatticeHlcOverrideContext.With(older))
                await it.PrepareAsync(batch, 3);
            await it.CommitAsync(batch);
            await it.GoOnAsync(30);
            await it.PadAsync();
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(3), "precondition: the leaf holds it");
            it.Leaf.Crash();

            var wasCut = await it.OpenCutShortAsync(cut);

            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(3), $"cut at read {cut}");
            if (!wasCut)
                return;
        }
    }

    /// <summary>
    /// A record from an older silo does not say which came first, and is applied as it always was:
    /// the longer log partition decides.
    /// </summary>
    [TestCase(1, 0, null)]
    [TestCase(1, 1, 3)]
    public async Task A_range_delete_from_an_older_silo_is_applied_as_before(int rangeIn, int readLast, int? expected)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, rangeIn, readLast);
        await it.OpenAsync();
        it.Leaf.Writer!.DropsDeleteScope = true;
        await LiveAsync(it, "committed, deleted", opened: true);
        await it.PadAsync();
        it.Leaf.Crash();

        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected));
    }

    /// <summary>
    /// A batch's change is the first on a deleted counter, and the leaf logs no record of it. What
    /// it remembers of the delete has to outlast a snapshot and an opening that starts from it.
    /// </summary>
    [Test]
    public async Task A_deleted_amount_stays_deleted_when_only_a_snapshot_remembered_the_delete(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast)
    {
        var it = new DeletedBatchLeaf(mode, range: true, rangeIn, readLast);
        await LiveAsync(it, "written, prepared, deleted, committed");
        await it.PadAsync();
        await it.Leaf.RestartAsync(cleanly: true);
        await it.Leaf.RestartAsync(cleanly: true);
        await it.WriteAsync(it.Key, 1);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(4), "precondition: the leaf holds the batch's 3 and the last 1");

        // The snapshot can no longer be read, and the operator has the leaf rebuilt from its whole log.
        it.Leaf.Stored = null;
        await it.Leaf.Grain.RebuildProjectionFromWalAsync();
        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(4));
    }

    private static async Task LiveAsync(DeletedBatchLeaf it, string story, bool opened = false)
    {
        if (!opened)
            await it.OpenAsync();
        var batch = Guid.NewGuid();
        if (story.StartsWith("written"))
            await it.WriteAsync(it.Key, 2);
        TaskCompletionSource Hold() => it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
        async Task LandAsync(TaskCompletionSource held, Task append)
        {
            it.Leaf.Writer!.HoldReplies = null;
            held.SetResult();
            await append;
        }

        var middle = story.StartsWith("written, ") ? story["written, ".Length..] : story;
        if (middle.EndsWith(", written"))
            middle = middle[..^", written".Length];
        switch (middle)
        {
            case "committed, deleted":
                await it.PrepareAsync(batch, 3);
                await it.CommitAsync(batch);
                await it.DeleteAsync();
                break;
            case "deleted":
                await it.DeleteAsync();
                break;
            case "delete stamped, written again, deleted":
            {
                var stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
                await it.WriteAsync(it.Key, 7);
                using (LatticeHlcOverrideContext.With(stamp))
                    await it.DeleteAsync();
                break;
            }
            case "written while the delete is being logged":
            {
                var held = Hold();
                var delete = it.DeleteAsync();
                it.Leaf.Writer!.HoldReplies = null;
                var write = it.WriteAsync(it.Key, 7);
                Assert.That(write.IsCompleted, Is.EqualTo(it.IsPlain), "only a CRDT change waits for the delete");
                await LandAsync(held, delete);
                await write;
                break;
            }
            case "deleted while a write is being logged, the write is answered first":
            case "deleted while a write is being logged, the delete is answered first":
            {
                var heldWrite = Hold();
                var write = it.WriteAsync(it.Key, 7);
                var heldDelete = Hold();
                var delete = it.DeleteAsync();
                it.Leaf.Writer!.HoldReplies = null;
                (TaskCompletionSource, Task)[] answers = [(heldWrite, write), (heldDelete, delete)];
                foreach (var (held, append) in story.EndsWith("the write is answered first") ? answers : answers.Reverse())
                    await LandAsync(held, append);
                break;
            }
            case "deleted, compacted":
                await it.DeleteAsync();
                await it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
                break;
            case "prepared, deleted, committed":
                await it.PrepareAsync(batch, 3);
                await it.DeleteAsync();
                await it.CommitAsync(batch);
                break;
            case "prepared, deleted, aborted":
                await it.PrepareAsync(batch, 3);
                await it.DeleteAsync();
                await it.AbortAsync(batch);
                break;
            case "prepared, commit logged, deleted, commit applied":
                await it.PrepareAsync(batch, 3);
                it.LogCommit(batch);
                await it.DeleteAsync();
                await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
                break;
            case "prepared, delete stamped, committed, deleted":
            case "prepared, delete stamped, clock moved, committed, deleted":
            {
                await it.PrepareAsync(batch, 3);
                var stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
                if (story.Contains("clock moved"))
                    await it.WriteAsync(DeferredWorkKey(1, 41), 1); // The commit's stamp is then above the delete's.
                await it.CommitAsync(batch);
                using (LatticeHlcOverrideContext.With(stamp))
                    await it.DeleteAsync();
                break;
            }
            case "deleted, prepared, committed":
                await it.DeleteAsync();
                await it.PrepareAsync(batch, 3);
                await it.CommitAsync(batch);
                break;
            case "prepared, deleted while the prepare is being logged, committed":
            {
                var held = Hold();
                var prepare = it.PrepareAsync(batch, 3);
                it.Leaf.Writer!.HoldReplies = null;
                await it.DeleteAsync();
                await LandAsync(held, prepare);
                await it.CommitAsync(batch);
                break;
            }
            case "prepared, committed while the delete is being logged":
            {
                await it.PrepareAsync(batch, 3);
                var held = Hold();
                var delete = it.DeleteAsync();
                it.Leaf.Writer!.HoldReplies = null;
                var commit = it.CommitAsync(batch);
                await LandAsync(held, delete);
                await commit;
                break;
            }
            case "prepared while the delete is being logged, committed":
            {
                var held = Hold();
                var delete = it.DeleteAsync();
                it.Leaf.Writer!.HoldReplies = null;
                await it.PrepareAsync(batch, 3);
                await LandAsync(held, delete);
                await it.CommitAsync(batch);
                break;
            }
            default:
                Assert.Fail(story);
                break;
        }

        if (story.EndsWith(", written"))
            await it.WriteAsync(it.Key, 5);
    }
}
