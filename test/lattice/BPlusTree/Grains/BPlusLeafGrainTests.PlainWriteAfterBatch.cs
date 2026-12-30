using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A tree is replicated as plain values, and another cluster's batch has added to a counter in it (issue #7094). What that cluster did to the key
    /// after the batch had ended replaces the counter here too: although this leaf's clock is ahead of both, and whichever of them gets here first.
    /// </summary>
    [Test]
    public Task What_the_other_cluster_does_after_its_batch_replaces_the_batchs_change(
        [Values("a delete", "a plain write")] string then, [Values("last", "before the batch's end", "while the batch's end is applied")] string arrives,
        [Values] bool hasValueBetween, [Values(0, 1)] int readLast,
        [Values("open", "opens from the log", "opens from a snapshot that claims less", "opens from a snapshot", "is rebuilt", "online snapshot", "is folded")] string how) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { ReplicatedIn = "west" };
        await it.OpenAsync();
        var (change, value) = (Guid.NewGuid(), Guid.NewGuid());
        await TheirsAsync(1, () => StageOnAsync(it.Leaf.Grain, change, 1, it.Key));
        if (arrives == "last")
            await EndTheirsAsync(it, change, 2);
        if (hasValueBetween)
        {
            await TheirsAsync(3, () => PrepareAsync(it.Leaf.Grain, value, GCounterState(("r16", 16)), it.Key));
            await EndTheirsAsync(it, value, 4);
        }

        var write = then == "a delete" ? LwwValue<byte[]>.Tombstone(TheirClock(5)) : LwwValue<byte[]>.Create(GCounterState(("r8", 8)), TheirClock(5));
        var held = new TaskCompletionSource();
        if (arrives == "while the batch's end is applied")
            it.Leaf.Writer!.HoldAppends = held;
        var writing = it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = write with { OriginClusterId = "east" } }, isCrossShardMigration: false);
        it.Leaf.Writer!.HoldAppends = null;
        Assert.That(writing.IsCompleted, Is.EqualTo(arrives != "while the batch's end is applied"), "precondition: the write is being logged");
        var ending = arrives == "last" ? Task.CompletedTask : EndTheirsAsync(it, change, 2);
        held.SetResult();
        await writing;
        await ending;

        await it.PadAsync();
        var expected = then == "a delete" ? 0 : 8;
        Assert.That(await it.ReadAsync(it.Key) ?? 0, Is.EqualTo(expected), "the open leaf");
        Assert.That(await ReadTheirsAsync(it, how) ?? 0, Is.EqualTo(expected));
    });

    /// <summary>
    /// The same tree, and the other cluster's batch writes a plain value after another batch had prepared its change. The value replaces the change if that ended
    /// first, as it does in the cluster that wrote both. A change that ended later counts on the value.
    /// </summary>
    [Test]
    public async Task The_other_clusters_batch_value_replaces_a_change_that_was_prepared_before_it(
        [Values] bool changeEndsFirst, [Values] bool hadAmount, [Values(0, 1)] int readLast,
        [Values("open", "opens from the log", "opens from a snapshot that claims less", "opens from a snapshot", "is rebuilt", "online snapshot", "is folded")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { ReplicatedIn = "west" };
        await it.OpenAsync();
        if (hadAmount)
            await TheyHadAsync(it, 32);

        var (change, value) = (Guid.NewGuid(), Guid.NewGuid());
        await TheirsAsync(1, () => StageOnAsync(it.Leaf.Grain, change, 1, it.Key));
        await TheirsAsync(2, () => PrepareAsync(it.Leaf.Grain, value, GCounterState(("r16", 16)), it.Key));
        await EndTheirsAsync(it, changeEndsFirst ? change : value, 3);
        await EndTheirsAsync(it, changeEndsFirst ? value : change, 4);

        await it.PadAsync();
        var expected = changeEndsFirst ? 16 : 17;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        Assert.That(await ReadTheirsAsync(it, how), Is.EqualTo(expected));
    }

    /// <summary>
    /// The other cluster's batch ends while a plain write or a delete that its change does not come under is still being logged: one of this cluster, or one
    /// that the other cluster made while its batch was open. The end waits, or the open leaf would lose the change and an opening would find it.
    /// </summary>
    [Test]
    public Task A_change_of_another_cluster_that_ends_while_a_write_is_logged_is_the_same_after_an_opening(
        [Values("a delete", "a plain write", "several plain writes")] string write, [Values] bool writeIsTheirs, [Values] bool hadAmount, [Values(0, 1)] int readLast,
        [Values("open", "opens from the log", "opens from a snapshot that claims less", "opens from a snapshot", "is rebuilt", "online snapshot", "is folded")] string how) => OneTurnAtATimeAsync(async () =>
    {
        if (writeIsTheirs && write.StartsWith("several"))
            Assert.Ignore("They come in one by one.");
        if (write == "a delete" && !writeIsTheirs && !hadAmount)
            Assert.Ignore("A delete that finds nothing is not logged.");
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { ReplicatedIn = "west" };
        await it.OpenAsync();
        if (hadAmount)
            await TheyHadAsync(it, 32);
        var change = Guid.NewGuid();
        await TheirsAsync(1, () => StageOnAsync(it.Leaf.Grain, change, 1, it.Key));

        var held = it.Leaf.Writer!.HoldAppends = new();
        var plain = GCounterState(("r8", 8));
        var row = write == "a delete" ? LwwValue<byte[]>.Tombstone(TheirClock(2)) : LwwValue<byte[]>.Create(plain, TheirClock(2));
        Task writing = (writeIsTheirs, write) switch
        {
            (true, _) => it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row with { OriginClusterId = "east" } }, isCrossShardMigration: false),
            (_, "a delete") => it.Leaf.Grain.DeleteAsync(it.Key),
            (_, "a plain write") => it.Leaf.Grain.SetAsync(it.Key, plain),
            _ => it.Leaf.Grain.SetManyAsync([new(it.Neighbour, plain), new(it.Key, plain)]),
        };
        it.Leaf.Writer.HoldAppends = null;
        Assert.That(writing.IsCompleted, Is.False, "precondition: the write is being logged");
        var ending = EndTheirsAsync(it, change, 3);
        held.SetResult();
        await writing;
        await ending;

        await it.PadAsync();
        var open = await it.ReadAsync(it.Key);
        Assert.That(open, Is.EqualTo(write == "a delete" ? 1 : 9), "the open leaf");
        Assert.That(await ReadTheirsAsync(it, how), Is.EqualTo(open));
    });

    /// <summary>
    /// A batch of this cluster, on the leaf that staged it, in a tree that declares no kind or is replicated as plain values. The leaf's clock is ahead of the silo's, or level with it. What
    /// is written after the end replaces the change, and what is written before the end counts below it.
    /// </summary>
    [Test]
    public async Task A_change_of_this_clusters_batch_counts_on_what_was_written_before_its_end_only(
        [Values(0, 10, 60)] int aheadBy, [Values("a delete", "a plain write")] string write, [Values] bool isBeforeTheEnd, [Values] bool endBringsAStamp, [Values] bool isReplicated, [Values(0, 1)] int readLast,
        [Values("open", "opens from the log", "opens from a snapshot that claims less", "opens from a snapshot", "is rebuilt", "online snapshot", "is folded")] string how)
    {
        var it = isReplicated ? new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { ReplicatedIn = "west" }
            : new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 32);
        if (aheadBy > 0)
        {
            var clock = await it.Leaf.Grain.GetClockAsync();
            using var ahead = LatticeHlcOverrideContext.With(clock with { WallClockTicks = clock.WallClockTicks + TimeSpan.FromSeconds(aheadBy).Ticks });
            await it.WriteAsync(it.Neighbour, 2);
        }

        var change = Guid.NewGuid();
        await StageOnAsync(it.Leaf.Grain, change, 1, it.Key);
        // A move can pass an end on with the stamp it had.
        var endedAt = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        if (isBeforeTheEnd)
            await WriteAsync();
        using (LatticeHlcOverrideContext.With(endBringsAStamp ? endedAt : null))
            await it.CommitAsync(change);
        if (!isBeforeTheEnd)
            await WriteAsync();

        await it.PadAsync();
        var expected = (write == "a delete" ? 0 : 8) + (isBeforeTheEnd ? 1 : 0);
        Assert.That(await it.ReadAsync(it.Key) ?? 0, Is.EqualTo(expected), "the open leaf");
        Assert.That(await ReadTheirsAsync(it, how) ?? 0, Is.EqualTo(expected));

        async Task WriteAsync()
        {
            if (write == "a delete")
                await it.Leaf.Grain.DeleteAsync(it.Key);
            else
                await it.Leaf.Grain.SetAsync(it.Key, GCounterState(("r8", 8)));
        }
    }

    /// <summary>
    /// A region is filled from another one while that one's batches arrive already. The row that a batch's change was made on comes after the change then. It
    /// is not a rival of the change, so both count, once each if the row was read after a batch had ended. A row that something newer has replaced here does
    /// not come back with an import.
    /// </summary>
    [Test]
    public async Task An_import_that_brings_what_a_change_was_made_on_keeps_both(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode,
        [Values("nothing", "the same row", "a newer plain write", "a newer delete", "the row, and a newer plain write", "the row, and a newer delete")] string knows,
        [Values("no change", "one change", "one change, and has its stamp", "one of two changes")] string holds, [Values("no", "from the log", "from a snapshot")] string opensBeforeTheImport, [Values(0, 1)] int readLast,
        [Values("open", "opens from the log", "opens from a snapshot that claims less", "opens from a snapshot", "is rebuilt", "online snapshot", "is folded")] string how)
    {
        var it = new DeletedBatchLeaf(mode, false, 1, readLast) { ReplicatedIn = "west" };
        await it.OpenAsync();
        if (knows is "the same row" || knows.StartsWith("the row"))
            await ImportAsync(0, 32);
        if (knows.EndsWith("plain write"))
            await ImportAsync(1, 8);
        else if (knows.EndsWith("delete"))
            await ImportAsync(1);
        var isOnTheRow = knows is "nothing" or "the same row";
        if (!isOnTheRow && holds != "no change")
            Assert.Ignore("A row that something has replaced does not hold a later change.");

        int[] changes = holds == "one of two changes" ? [1, 2] : [1];
        foreach (var amount in changes)
        {
            var batch = Guid.NewGuid();
            await TheirsAsync(2 * amount, async () =>
            {
                using var kind = LatticeStagedKindContext.With(it.Key, mode);
                await it.PrepareAsync(batch, amount);
            });
            await EndTheirsAsync(it, batch, 2 * amount + 1);
        }

        if (opensBeforeTheImport != "no")
            await ReadAfterAsync(it, opensBeforeTheImport == "from the log" ? "opens from the log" : "opens from a snapshot", it.Key);

        // A row that holds a change has a stamp from after its batch's end.
        if (holds == "no change")
            await ImportAsync(0, 32);
        else if (holds == "one change, and has its stamp")
            await ImportRowAsync(it, mode, TheirClock(2) with { Counter = 1 }, 32, 1);
        else
            await ImportAsync(3, 32, 1);

        await it.PadAsync();
        var expected = (isOnTheRow ? 32 : knows.EndsWith("plain write") ? 8 : 0) + changes.Sum();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        Assert.That(await ReadTheirsAsync(it, how), Is.EqualTo(expected));

        Task ImportAsync(int step, params int[] amounts) => ImportRowAsync(it, mode, TheirClock(step), amounts);
    }

    /// <summary>
    /// The leaf was opened from a snapshot of v10.6.0, which does not say that a plain write is under the row. An older row that arrives once more was replaced by
    /// that write, and does not come back.
    /// </summary>
    [Test]
    public async Task An_older_import_does_not_join_a_row_of_which_the_leaf_does_not_know_what_it_stands_on(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool snapshotSaysNothing, [Values(0, 1)] int readLast,
        [Values("open", "opens from the log", "opens from a snapshot that claims less", "opens from a snapshot", "is rebuilt", "online snapshot", "is folded")] string how)
    {
        var it = new DeletedBatchLeaf(mode, false, 1, readLast) { ReplicatedIn = "west" };
        await it.OpenAsync();
        await ImportRowAsync(it, mode, TheirClock(0), 32);
        await ChangeAsync(1, 1);
        await ImportRowAsync(it, mode, TheirClock(3), 8);
        await ChangeAsync(2, 4);
        await it.PadAsync();
        await StoreSnapshotAsync(it);
        var stored = it.Leaf.Stored!;
        Assert.That(stored.DeletesUnderRows, Is.Not.Empty, "precondition: this version says what is under the row");
        if (snapshotSaysNothing)
            (stored.DeletesUnderRows, stored.DeletesUnknownUpTo) = (null, null);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();

        await ImportRowAsync(it, mode, TheirClock(2), 32, 1);

        await it.PadAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(10), "the open leaf");
        Assert.That(await ReadTheirsAsync(it, how), Is.EqualTo(10));

        async Task ChangeAsync(int amount, int step)
        {
            var batch = Guid.NewGuid();
            await TheirsAsync(step, async () =>
            {
                using var kind = LatticeStagedKindContext.With(it.Key, mode);
                await it.PrepareAsync(batch, amount);
            });
            await EndTheirsAsync(it, batch, step + 1);
        }
    }

    /// <summary>As above, but the batch arrives while the leaf waits for the log: for the row to be written, or for the answer that it has been.</summary>
    [Test]
    public Task A_change_that_arrives_while_an_import_is_logged_counts_on_the_imported_row(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool hasLanded, [Values] bool isPreparedBefore, [Values(0, 1)] int readLast,
        [Values("open", "opens from the log", "opens from a snapshot that claims less", "opens from a snapshot", "is rebuilt", "online snapshot", "is folded")] string how) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(mode, false, 1, readLast) { ReplicatedIn = "west" };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        if (isPreparedBefore)
            await PrepareAsync();
        var held = new TaskCompletionSource();
        (it.Leaf.Writer!.HoldReplies, it.Leaf.Writer.HoldAppends) = (hasLanded ? held : null, hasLanded ? null : held);
        var import = ImportRowAsync(it, mode, TheirClock(0), 32);
        (it.Leaf.Writer.HoldReplies, it.Leaf.Writer.HoldAppends) = (null, null);
        Assert.That(import.IsCompleted, Is.False);
        if (!isPreparedBefore)
            await PrepareAsync();
        var end = EndTheirsAsync(it, batch, 3);
        Assert.That(await Task.WhenAny(end, Task.Delay(100)) == end, Is.EqualTo(!isPreparedBefore), "the end waits for a row of a key that its batch had already prepared");
        held.SetResult();
        await Task.WhenAll(import, end);

        await it.PadAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(33), "the open leaf");
        Assert.That(await ReadTheirsAsync(it, how), Is.EqualTo(33));

        Task PrepareAsync() => TheirsAsync(2, async () =>
        {
            using var kind = LatticeStagedKindContext.With(it.Key, mode);
            await it.PrepareAsync(batch, 1);
        });
    });

    /// <summary>
    /// The leaf divides while another cluster's batch is on its way. The new leaf has the write that the other cluster made after the batch had ended, or while it was
    /// open, and tells the two apart as the old one would.
    /// </summary>
    [Test]
    public async Task A_new_leaf_knows_whether_another_clusters_write_came_after_its_batch(
        [Values("a delete", "a plain write")] string write, [Values] bool cameAfterTheEnd, [Values] bool hadAmount, [Values("before the write", "after the write", "after the end")] string divides,
        [Values("open", "opens from the log", "opens from a snapshot", "is folded")] string how)
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided, replicatedIn: "west");
        if (hadAmount)
            await ArrivesAsync(LwwValue<byte[]>.Create(GCounterState(("r32", 32)), TheirClock(0)));
        var batch = Guid.NewGuid();
        await TheirsAsync(1, () => StageOnAsync(pair.Donor.Grain, batch, 1, key));
        if (divides == "before the write")
            await pair.DivideAsync();
        var writtenAt = TheirClock(cameAfterTheEnd ? 4 : 2);
        await ArrivesAsync(write == "a delete" ? LwwValue<byte[]>.Tombstone(writtenAt) : LwwValue<byte[]>.Create(GCounterState(("r8", 8)), writtenAt));
        if (divides == "after the write")
            await pair.DivideAsync();
        decided.Add(batch);
        pair.Donor.Wal[0].GrowTo(pair.Donor.Wal[0].NewestOffset + 1, _ => BuildTerminal(batch, committed: true) with { Timestamp = TheirClock(3), OriginClusterId = "east" });
        await TheirsAsync(3, () => pair.Donor.Grain.ApplyTxTerminalAsync(batch, committed: true));
        if (divides == "after the end")
            await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(key, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: the key has moved");

        var expected = (write == "a delete" ? 0 : 8) + (cameAfterTheEnd ? 0 : 1);
        Assert.That(await ReadCounterAsync(pair.Born.Grain, key) ?? 0, Is.EqualTo(expected), "the running leaf");
        if (how == "is folded")
        {
            var folded = FoldOf(pair.Donor.Wal, key, "west");
            Assert.That(folded is null ? 0 : (int)((GCounter)CrdtShape.ForGCounter().DeserializeState(folded)).Value, Is.EqualTo(expected));
            return;
        }

        if (how == "open")
            return;
        if (how == "opens from a snapshot")
        {
            pair.Born.OnSave = null;
            await pair.Born.RestartAsync(cleanly: true);
            Assert.That(pair.Born.Stored, Is.Not.Null, "precondition: the new leaf has a snapshot");
        }
        else
        {
            pair.Born.Crash();
            await pair.Born.ActivateAsync();
        }

        Assert.That(await ReadCounterAsync(pair.Born.Grain, key) ?? 0, Is.EqualTo(expected), how);

        Task ArrivesAsync(LwwValue<byte[]> row) =>
            (pair.Donor.Row.HighKeyExclusive is null ? pair.Donor : pair.Born).Grain.MergeManyAsync(new() { [key] = row with { OriginClusterId = "east" } }, isCrossShardMigration: false);
    }

    /// <summary>
    /// A silo of v10.6.0 has copied another cluster's counter here, and did not say that it is one. The copy lacks a change that had ended before the row's stamp
    /// and arrives late. The change counts: nobody has said that the row replaced it.
    /// </summary>
    [Test]
    public async Task A_change_of_another_cluster_counts_on_a_copy_that_does_not_say_what_it_is(
        [Values] bool isPreparedBefore, [Values(0, 1)] int readLast,
        [Values("open", "opens from the log", "opens from a snapshot that claims less", "opens from a snapshot", "is rebuilt", "online snapshot", "is folded")] string how, [Values("no", "from the log", "from a snapshot")] string opensBeforeTheEnd)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { ReplicatedIn = "west" };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        if (isPreparedBefore)
            await PrepareAsync();
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = LwwValue<byte[]>.Create(GCounterState(("r32", 32), ("r4", 4)), TheirClock(5)) with { OriginClusterId = "east" } }, isCrossShardMigration: true);
        if (!isPreparedBefore)
            await PrepareAsync();
        if (opensBeforeTheEnd != "no")
            await ReadAfterAsync(it, opensBeforeTheEnd == "from the log" ? "opens from the log" : "opens from a snapshot", it.Key);
        await EndTheirsAsync(it, batch, 2);

        await it.PadAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(37), "the open leaf");
        Assert.That(await ReadTheirsAsync(it, how), Is.EqualTo(37));

        Task PrepareAsync() => TheirsAsync(1, () => StageOnAsync(it.Leaf.Grain, batch, 1, it.Key));
    }

    /// <summary>Another cluster's row arrives as an import brings it: a counter or set that holds <paramref name="amounts"/>, or a delete if there are none.</summary>
    private static Task ImportRowAsync(DeletedBatchLeaf it, LatticeMergeMode mode, HybridLogicalClock stamp, params int[] amounts)
    {
        var shape = mode == LatticeMergeMode.GCounter ? CrdtShape.ForGCounter() : CrdtShape.ForOrSet();
        var state = shape.CreateEmpty();
        foreach (var amount in amounts)
            shape.MergeDelta(state, shape.DeserializeDelta(mode == LatticeMergeMode.GCounter ? GCounterDeltaBytes($"r{amount}", amount) : SingleAddOrSetDelta($"{amount}")));
        var row = amounts.Length == 0 ? LwwValue<byte[]>.Tombstone(stamp) : LwwValue<byte[]>.Create(shape.SerializeState(state), stamp);
        return it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row with { OriginClusterId = "east" } }, isCrossShardMigration: false);
    }

    private static readonly long s_theirStart = DateTimeOffset.UtcNow.AddMinutes(-1).UtcTicks;

    /// <summary>The other cluster's clock. What it stamps arrives here late.</summary>
    private static HybridLogicalClock TheirClock(int step) => new() { WallClockTicks = s_theirStart + step * TimeSpan.TicksPerSecond };

    private static async Task TheirsAsync(int step, Func<Task> work)
    {
        using var origin = LatticeOriginContext.With("east");
        using var stamp = LatticeHlcOverrideContext.With(TheirClock(step));
        await work();
    }

    private static Task TheyHadAsync(DeletedBatchLeaf it, int amount) => it.Leaf.Grain.MergeManyAsync(
        new() { [it.Key] = LwwValue<byte[]>.Create(GCounterState(($"r{amount}", amount)), TheirClock(0)) with { OriginClusterId = "east" } }, isCrossShardMigration: false);

    private static Task EndTheirsAsync(DeletedBatchLeaf it, Guid batch, int step)
    {
        it.Decide(batch);
        it.Leaf.Wal[0].GrowTo(Math.Max(1, it.Leaf.Wal[0].NewestOffset + 1), _ => BuildTerminal(batch, committed: true) with { Timestamp = TheirClock(step), OriginClusterId = "east" });
        return TheirsAsync(step, () => it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true));
    }

    private static async Task<int?> ReadTheirsAsync(DeletedBatchLeaf it, string how)
    {
        if (how == "is rebuilt")
            await RebuildAsync(it);
        return how switch
        {
            "open" or "is rebuilt" => await it.ReadAsync(it.Key),
            "is folded" => await FoldFromStartAsync(it),
            _ => await ReadAfterAsync(it, how, it.Key),
        };
    }
}
