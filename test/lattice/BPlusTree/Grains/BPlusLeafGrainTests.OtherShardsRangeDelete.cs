using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// All shards of a tree share the log, and a leaf reads the range deletes of every shard. One that
/// another shard logged says nothing about what this shard wrote (issue #7052): its stamp can lie
/// above a write that was acknowledged after it, and above the prepare of a batch committed after it.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static readonly string[] WaysToReadTheLog = ["reads on", "opens from the log", "opens from a snapshot", "opens from a snapshot that claims less", "online snapshot"];

    /// <summary>Shard 1 deletes the range the leaf's keys are in, with a stamp above everything the leaf has.</summary>
    private static async Task LogDeleteOfAnotherShardAsync(DeletedBatchLeaf it, int rangeIn, bool scoped)
    {
        var stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()) with { Counter = 100 };
        Log(it.Leaf, rangeIn, BuildDeleteRange(it.RangeStart, it.Neighbour + "\0", stamp.WallClockTicks, treeId: MaterialiserTreeId) with
        {
            Timestamp = stamp, ShardIndex = 1, DeleteScope = scoped ? DeleteScope.NoneOpen : null, MatchedKeys = scoped ? [it.Key, it.Neighbour] : null,
        });
    }

    /// <summary>
    /// Shard 1 had only a copy of the key's row, which it has handed on to this shard. A third shard's delete or value, late
    /// and from a clock that is ahead, still comes to it as a copy, and it logs that as a single record.
    /// </summary>
    private static async Task LogCopyOfAnotherShardAsync(DeletedBatchLeaf it, bool isValue, int minutesAhead = 0)
    {
        var stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()) with { Counter = 100 };
        stamp = stamp with { WallClockTicks = stamp.WallClockTicks + TimeSpan.FromMinutes(minutesAhead).Ticks };
        var record = isValue ? BuildCommittedSet(it.Key, HeldAs(it, 9)) : BuildDelete(it.Key, treeId: MaterialiserTreeId);
        Log(it.Leaf, 1, record with { Timestamp = stamp, ShardIndex = 1, IsMerge = true, IsMigrated = true });
    }

    /// <summary>The bytes of a row that holds <paramref name="amount"/>.</summary>
    private static byte[] HeldAs(DeletedBatchLeaf it, int amount)
    {
        if (it.IsPlain)
            return [(byte)amount];
        var shape = CrdtShape.ForGCounter();
        var held = shape.CreateEmpty();
        shape.MergeDelta(held, shape.DeserializeDelta(GCounterDeltaBytes($"r{amount}", amount)));
        return shape.SerializeState(held);
    }

    [Test]
    public async Task What_this_shard_logged_stays_under_a_copy_that_another_shard_logged(
        [Values("a write", "a delete", "a copied row", "a batch committed after it", "nothing")] string what, [Values] bool isValue, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, 0, 0);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        if (what is "a write" or "a delete")
            await it.WriteAsync(it.Key, 3);
        if (what == "a delete")
            await it.Leaf.Grain.DeleteAsync(it.Key);
        else if (what is "a copied row" or "a batch committed after it")
            await it.Leaf.Grain.MergeManyAsync(
                new() { [it.Key] = LwwValue<byte[]>.Create([what == "a copied row" ? (byte)3 : (byte)2], HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync())) }, isCrossShardMigration: true);
        else if (what == "nothing")
            Log(it.Leaf, 1, BuildCommittedSet(it.Key, [3]) with { Timestamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), ShardIndex = 1 });
        if (what == "a batch committed after it")
            await it.PrepareAsync(batch, 3);
        await LogCopyOfAnotherShardAsync(it, isValue);
        if (what == "a batch committed after it")
            await it.CommitAsync(batch);
        await it.PadAsync();

        // Where this shard has only a copy as well, the newer of the two counts: a delete or value that was acknowledged late.
        int? expected = what switch { "nothing" or "a copied row" => isValue ? 9 : null, "a delete" => null, _ => 3 };
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected));
    }

    /// <summary>
    /// This shard has a copy of the row, another one logs a late copy with a clock that is a minute ahead, and then this shard writes. The
    /// open leaf has not read the late one, so the write is stamped below it. It was acknowledged, and is there after every way to read the log.
    /// </summary>
    [Test]
    public async Task What_this_shard_does_after_a_late_copy_of_another_shard_stays(
        [Values("writes", "deletes", "adds", "writes in a batch", "adds in a batch", "deletes in a batch")] string what, [Values] bool isValue, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        if (isValue && what.StartsWith("adds", StringComparison.Ordinal))
            Assert.Ignore("a copied counter is joined, whichever comes later");
        var it = new DeletedBatchLeaf(what.StartsWith("adds", StringComparison.Ordinal) ? LatticeMergeMode.GCounter : LatticeMergeMode.LwwRegister, range: true, 0, 0);
        await it.OpenAsync();
        var copied = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = LwwValue<byte[]>.Create(HeldAs(it, 2), copied) }, isCrossShardMigration: true);
        await LogCopyOfAnotherShardAsync(it, isValue, minutesAhead: 1);
        var batch = Guid.NewGuid();
        switch (what)
        {
            case "writes" or "adds":
                await it.WriteAsync(it.Key, 3);
                break;
            case "deletes":
                await it.Leaf.Grain.DeleteAsync(it.Key);
                break;
            default:
                await (what == "deletes in a batch" ? PrepareDeleteAsync(it, batch) : it.PrepareAsync(batch, 3));
                await it.CommitAsync(batch);
                break;
        }

        await it.PadAsync();
        int? expected = what switch { "deletes" or "deletes in a batch" => null, "adds" or "adds in a batch" => 5, _ => 3 };
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "precondition: the open leaf");

        // The delete was acknowledged, and is newer than the copy it is read behind. The increase that is read after it stays, and what it was made on does not.
        if (how == "opens from the log" && what.StartsWith("adds", StringComparison.Ordinal))
            expected = 3;
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected));
    }

    /// <summary>
    /// Nothing that this shard has done to the key since the late record stands: a batch was aborted, or it logged another copy that is older. The late
    /// delete or value had been acknowledged, and is the newest there is.
    /// </summary>
    [Test]
    public async Task A_late_copy_of_another_shard_stays_when_this_shard_has_done_nothing_since(
        [Values("a batch prepared after it is aborted", "a batch prepared before it is aborted", "another copy", "another, newer copy", "two late ones")] string what,
        [Values] bool isValue, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, 0, 0);
        await it.OpenAsync();
        var copied = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        Task CopyAsync(byte value, HybridLogicalClock at) => it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = LwwValue<byte[]>.Create([value], at) }, isCrossShardMigration: true);
        await CopyAsync(2, copied);
        var batch = Guid.NewGuid();
        if (what == "a batch prepared before it is aborted")
            await it.PrepareAsync(batch, 3);
        if (what == "two late ones")
            await LogCopyOfAnotherShardAsync(it, !isValue, minutesAhead: 1);
        await LogCopyOfAnotherShardAsync(it, isValue, minutesAhead: 2);
        if (what == "a batch prepared after it is aborted")
            await it.PrepareAsync(batch, 3);
        if (what.EndsWith("aborted", StringComparison.Ordinal))
            await it.AbortAsync(batch);
        if (what is "another copy" or "another, newer copy")
            await CopyAsync(4, what == "another copy" ? copied with { Counter = copied.Counter + 1 } : copied with { WallClockTicks = copied.WallClockTicks + TimeSpan.FromMinutes(5).Ticks });
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(what == "another, newer copy" ? 4 : isValue ? 9 : (int?)null));
    }

    /// <summary>
    /// A batch had changed the key where it was before, and the copy that came here has that. Its end is read again, in any order with the
    /// ends of the batches here, and does nothing more.
    /// </summary>
    [Test]
    public async Task What_a_batch_did_before_the_key_came_here_is_not_done_again(
        [Values("nothing", "an increase", "a delete", "a batch's increase", "a batch's delete")] string then, [Values] bool isValue, [Values] bool undeclared, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        if (isValue && !undeclared)
            Assert.Ignore("a tree of counters takes no plain value");
        var it = undeclared ? new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = true } : new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0);
        await it.OpenAsync();
        var there = Guid.NewGuid();
        var prepared = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var record = BuildPreparedSet(there, it.Key, HeldAs(it, 2)) with { Timestamp = prepared, ShardIndex = 1, PrepareStampOriginal = true };
        Log(it.Leaf, 1, isValue ? record : record with { Delta = GCounterDeltaBytes("r2", 2), Mode = LatticeMergeMode.GCounter });
        Log(it.Leaf, 1, BuildTerminal(there, committed: true) with { ShardIndex = 1 });
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = LwwValue<byte[]>.Create(HeldAs(it, 2), prepared with { Counter = prepared.Counter + 1 }) }, isCrossShardMigration: true);
        var here = Guid.NewGuid();
        switch (then)
        {
            case "an increase":
                await it.WriteAsync(it.Key, 3);
                break;
            case "a delete":
                await it.Leaf.Grain.DeleteAsync(it.Key);
                break;
            case "a batch's increase":
                await PrepareAsync(it, here, await StageAsync(it, 3));
                await it.CommitAsync(here);
                break;
            case "a batch's delete":
                await PrepareDeleteAsync(it, here);
                await it.CommitAsync(here);
                break;
        }

        await it.PadAsync();
        int? expected = then switch { "nothing" => 2, "an increase" or "a batch's increase" => 5, _ => null };
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "precondition: the open leaf");

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected));
    }

    /// <summary>
    /// The shard that had the key before deleted it in a batch and wrote it again, and the copy that came here has the write. The batch's end is read after
    /// the copy, and removes nothing.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_from_before_the_key_came_here_does_not_remove_the_copy(
        [Values] bool isCounter, [Values] bool ofAnotherCluster, [Values(1, 2)] int shard, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = isCounter ? new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = true } : new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, 0, 0);
        await it.OpenAsync();
        var there = Guid.NewGuid();
        var prepared = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        // Every batch is marked but one of another cluster, which has the stamp it got there.
        Log(it.Leaf, 1, BuildDelete(it.Key, treeId: MaterialiserTreeId) with
        {
            Timestamp = prepared, ShardIndex = shard, IsPrepared = true, TransactionId = there, PrepareStampOriginal = !ofAnotherCluster, OriginClusterId = ofAnotherCluster ? "elsewhere" : null,
        });
        Log(it.Leaf, 1, BuildTerminal(there, committed: true) with { ShardIndex = shard });
        it.Decide(there);
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = LwwValue<byte[]>.Create(HeldAs(it, 2), prepared with { Counter = prepared.Counter + 1 }) }, isCrossShardMigration: true);
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(2));
        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(2), "a backup");
    }

    /// <summary>
    /// The increase was made when the leaf had not read the other shard's newer value yet, and its stamp is below that. It is acknowledged, and goes on top.
    /// </summary>
    [Test]
    public async Task An_increase_from_a_clock_behind_another_shards_value_counts_after_an_opening_and_in_a_backup([Values] bool inABatch, [Values] bool copyTells)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = true };
        await it.OpenAsync();
        var copied = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var late = copied with { WallClockTicks = copied.WallClockTicks + TimeSpan.FromMinutes(1).Ticks };
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = LwwValue<byte[]>.Create(HeldAs(it, 2), copied) }, isCrossShardMigration: true);
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, HeldAs(it, 9)) with
        {
            Timestamp = late, ShardIndex = 1, IsMerge = true, IsMigrated = true,
            JoinedAs = copyTells ? LatticeMergeMode.LwwRegister : null, KnowsDeletes = copyTells, BuildsOnDelete = copyTells ? late : null,
        });
        if (inABatch)
        {
            var batch = Guid.NewGuid();
            await PrepareAsync(it, batch, await StageAsync(it, 3));
            await it.CommitAsync(batch);
        }
        else
        {
            await it.WriteAsync(it.Key, 3);
        }

        await it.PadAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(5), "precondition: the leaf has not read the value");

        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(12), "a backup");
        Assert.That(await ReadAfterAsync(it, "opens from the log", it.Key), Is.EqualTo(12), "an opening");
    }

    /// <summary>
    /// The batch is still open when the key is copied here, and a newer change is in the copy: the row is above the prepare and lacks its change. A move
    /// first passes on every prepare that is open, so this shard has logged it too, and the end counts wherever it is read.
    /// </summary>
    [Test]
    public async Task What_a_batch_did_that_was_open_when_the_key_came_here_is_not_lost(
        [Values] bool copyNamesIt, [Values] bool isToldHere, [Values("before", "after")] string prepareOfOtherShardIsRead, [Values] bool changedHere, [Values] bool undeclared, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = undeclared ? new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = true } : new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0);
        await it.OpenAsync();
        var there = Guid.NewGuid();
        var prepared = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var record = BuildPreparedSet(there, it.Key, HeldAs(it, 2)) with
        {
            Timestamp = prepared, ShardIndex = 1, PrepareStampOriginal = true, Delta = GCounterDeltaBytes("r2", 2), Mode = LatticeMergeMode.GCounter,
        };
        if (prepareOfOtherShardIsRead == "before")
            Log(it.Leaf, 1, record);

        using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
        using (LatticeOriginalPrepareStampContext.With(new() { [it.Key] = prepared }))
        using (LatticeDeltaContext.With(GCounterDeltaBytes("r2", 2)))
        using (LatticeStagedKindContext.With(it.Key, LatticeMergeMode.GCounter))
            await PrepareAsync(it.Leaf.Grain, there, HeldAs(it, 2), it.Key);
        var copy = new LwwEntry(it.Key, LwwValue<byte[]>.Create(HeldAs(it, 4), prepared with { Counter = prepared.Counter + 1 }), LatticeMergeMode.GCounter)
        {
            DeletedUpTo = copyNamesIt ? default(HybridLogicalClock) : null, OpenChanges = copyNamesIt ? [there] : null,
        };
        await CopyBatch.SendAsync([copy], int.MaxValue, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        if (changedHere)
            await it.WriteAsync(it.Key, 3);
        if (prepareOfOtherShardIsRead == "after")
            Log(it.Leaf, 1, record);
        it.Decide(there);
        Log(it.Leaf, 1, BuildTerminal(there, committed: true) with { ShardIndex = 1 });
        if (isToldHere)
            await it.CommitAsync(there);
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(changedHere ? 9 : 6));
    }

    /// <summary>
    /// The copy says itself that the batch was open when it was made, so what that has prepared is not in it. The end counts, also if only the other shard has
    /// logged the prepare.
    /// </summary>
    [Test]
    public async Task What_a_batch_did_that_the_copy_names_as_open_is_not_lost([Values] bool isDelete, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        if (how == "reads on")
            Assert.Ignore("a leaf that is open is told of the end");
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = true };
        await it.OpenAsync();
        var there = Guid.NewGuid();
        var prepared = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        Log(it.Leaf, 1, isDelete
            ? BuildDelete(it.Key, treeId: MaterialiserTreeId) with { Timestamp = prepared, ShardIndex = 1, IsPrepared = true, TransactionId = there, PrepareStampOriginal = true }
            : BuildPreparedSet(there, it.Key, HeldAs(it, 2)) with
            {
                Timestamp = prepared, ShardIndex = 1, PrepareStampOriginal = true, Delta = GCounterDeltaBytes("r2", 2), Mode = LatticeMergeMode.GCounter,
            });
        var at = isDelete ? prepared with { Counter = prepared.Counter - 1 } : prepared with { Counter = prepared.Counter + 1 };
        var copy = new LwwEntry(it.Key, LwwValue<byte[]>.Create(HeldAs(it, 4), at), LatticeMergeMode.LwwRegister) { DeletedUpTo = at, OpenChanges = [there] };
        await CopyBatch.SendAsync([copy], int.MaxValue, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        it.Decide(there);
        Log(it.Leaf, 1, BuildTerminal(there, committed: true) with { ShardIndex = 1 });
        await it.PadAsync();

        int? right = isDelete ? null : 6;
        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(right), "a backup");
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(right));
    }

    /// <summary>
    /// A batch wrote a plain value into a tree that declares a counter, and the slot came here twice. The second copy finds the same row and names its stamp, as
    /// that of the plain value the counter began with. It is that row, and takes nothing away.
    /// </summary>
    [Test]
    public async Task A_copy_that_names_the_stamp_of_the_same_row_does_not_remove_it([ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        if (how == "reads on")
            Assert.Ignore("the copies are only in the log here");
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0);
        await it.OpenAsync();
        var there = Guid.NewGuid();
        var at = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        Log(it.Leaf, 1, BuildPreparedSet(there, it.Key, HeldAs(it, 2)) with { Timestamp = at, ShardIndex = 1, PrepareStampOriginal = true });
        var copy = BuildCommittedSet(it.Key, HeldAs(it, 2)) with
        {
            Timestamp = at, ShardIndex = 0, IsMerge = true, IsMigrated = true, JoinedAs = LatticeMergeMode.GCounter, KnowsDeletes = true,
        };
        Log(it.Leaf, 1, copy);
        Log(it.Leaf, 1, copy with { ShardIndex = 1 });
        Log(it.Leaf, 1, copy with { BuildsOnDelete = at, DeleteScope = new() { SparedKeys = [it.Key] } });
        Log(it.Leaf, 1, BuildTerminal(there, committed: true) with { ShardIndex = 1 });
        it.Decide(there);
        await it.PadAsync();

        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(2), "a backup");
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(2));
    }

    /// <summary>
    /// This shard changed the key in a batch, gave the slot away and got it back. The batch is in the row that came back, or what the other shard did has replaced it.
    /// A leaf reads the batch's end after everything else, and it does nothing more.
    /// <para>
    /// The other shard can log a delete late, a copy from the first move. It is older than what came back: the last page of a move is read once the slot is sealed, so the other shard had all of
    /// it, and everything that it did itself is newer. No sender brings one that is newer than the row that came back.
    /// </para>
    /// </summary>
    [Test]
    public async Task What_a_batch_did_here_before_the_slot_went_away_is_not_done_again(
        [Values("adds", "adds, as v10.6.0 prepared it", "writes", "deletes")] string prepares, [Values("nothing", "deletes", "writes", "adds")] string there, [Values("nothing", "a delete")] string late,
        [Values] bool undeclared, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        if (how == "reads on")
            Assert.Ignore("the records are only in the log here");
        if (there == "writes" && !undeclared)
            Assert.Ignore("a tree that declares a counter refuses a plain value");
        var batch = prepares.Split(',')[0];
        var it = undeclared ? new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = true } : new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0);
        await it.OpenAsync();
        var id = Guid.NewGuid();
        var start = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var (prepared, changed) = (At(10), At(20));
        if (batch == "deletes")
            Log(it.Leaf, 1, Change(7) with { Timestamp = start, ShardIndex = 0 });
        Log(it.Leaf, 1, batch switch
        {
            // This build's change says that it was made on nothing.
            "adds" => BuildPreparedSet(id, it.Key, HeldAs(it, 2)) with
            {
                Delta = GCounterDeltaBytes("r2", 2), Mode = LatticeMergeMode.GCounter, Timestamp = prepared, ShardIndex = 0, PrepareStampOriginal = true,
                BuildsOnDelete = prepares == batch ? HybridLogicalClock.Zero : null,
            },
            "writes" => BuildPreparedSet(id, it.Key, HeldAs(it, 2)) with { Timestamp = prepared, ShardIndex = 0, PrepareStampOriginal = true },
            _ => BuildDelete(it.Key, treeId: MaterialiserTreeId) with { Timestamp = prepared, ShardIndex = 0, IsPrepared = true, TransactionId = id, PrepareStampOriginal = true },
        });
        Log(it.Leaf, 1, BuildTerminal(id, committed: true) with { ShardIndex = 0, Timestamp = At(11) });
        it.Decide(id);
        var (left, isPlain) = (batch == "deletes" ? (int?)null : 2, batch == "writes");
        Log(it.Leaf, 1, Copy(left, prepared, isPlain) with { ShardIndex = 1 });
        var (now, at) = (left, prepared);
        if (there != "nothing")
        {
            (now, at) = (there switch { "deletes" => null, "writes" => 9, _ => (left ?? 0) + 3 }, changed);
            Log(it.Leaf, 1, (there switch
            {
                "deletes" => BuildDelete(it.Key, treeId: MaterialiserTreeId) with { DeleteScope = DeleteScope.NoneOpen },
                "writes" => BuildCommittedSet(it.Key, HeldAs(it, 9)),
                _ => Change(3) with { BuildsOnDelete = batch == "deletes" ? prepared : null },
            }) with { Timestamp = changed, ShardIndex = 1 });
        }

        Log(it.Leaf, 1, Copy(now, at, there == "writes" || (isPlain && there == "nothing")) with { ShardIndex = 0 });
        if (late == "a delete")
            Log(it.Leaf, 1, Copy(null, At(5), isPlain: false) with { ShardIndex = 1 });

        await it.PadAsync();

        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(now), "a backup");
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(now), "the leaf");

        HybridLogicalClock At(int later) => start with { Counter = start.Counter + later };

        LatticeMutation Change(int amount) => BuildCommittedSet(it.Key, []) with { Value = null, Delta = GCounterDeltaBytes($"r{amount}", amount), Mode = LatticeMergeMode.GCounter, KnowsDeletes = true };

        byte[] State(int amount)
        {
            if (amount != 5)
                return HeldAs(it, amount);
            var shape = CrdtShape.ForGCounter();
            var state = shape.DeserializeState(HeldAs(it, 2));
            shape.MergeDelta(state, shape.DeserializeDelta(GCounterDeltaBytes("r3", 3)));
            return shape.SerializeState(state);
        }

        LatticeMutation Copy(int? amount, HybridLogicalClock stamp, bool isPlain) => (amount is not { } held ? BuildDelete(it.Key, treeId: MaterialiserTreeId)
            : BuildCommittedSet(it.Key, State(held)) with
            {
                JoinedAs = isPlain && undeclared ? LatticeMergeMode.LwwRegister : LatticeMergeMode.GCounter, KnowsDeletes = true,
                BuildsOnDelete = isPlain ? stamp : batch == "deletes" && there == "adds" ? prepared : null,
            }) with
            {
                Timestamp = stamp, IsMerge = true, IsMigrated = true,
                // As the leaf logs it: a copied delete over a counter, and a copied plain value, say which batches are open.
                DeleteScope = amount is null || isPlain ? DeleteScope.NoneOpen : null,
            };
    }

    /// <summary>
    /// The same, but the batch was open all the time: it was passed on ahead of the rows, and ends once the slot is back. It counts once,
    /// on top of what the other shard did, whether the copies name it as open or say nothing, as those of v10.6.0.
    /// </summary>
    [Test]
    public async Task A_batch_that_is_open_while_the_slot_goes_and_comes_back_counts_once(
        [Values("adds", "adds, undeclared", "writes")] string batch, [Values("nothing", "deletes", "adds")] string there, [Values] bool named, [Values] bool loggedAgain,
        [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        if (how == "reads on")
            Assert.Ignore("the records are only in the log here");
        var (adds, undeclared) = (batch != "writes", batch == "adds, undeclared");
        var it = undeclared ? new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = true } : new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0);
        await it.OpenAsync();
        var id = Guid.NewGuid();
        var start = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var prepare = BuildPreparedSet(id, it.Key, HeldAs(it, 2)) with
        {
            Delta = adds ? GCounterDeltaBytes("r2", 2) : null, Mode = adds ? LatticeMergeMode.GCounter : LatticeMergeMode.LwwRegister,
            Timestamp = At(10), PrepareStampOriginal = true,
        };
        Log(it.Leaf, 1, Change("r4", 4) with { Timestamp = start, ShardIndex = 0 });
        Log(it.Leaf, 1, prepare with { ShardIndex = 0 });
        // Newer than the prepare, so the stamps do not say that the batch is not in the copy.
        Log(it.Leaf, 1, Change("r4", 5) with { Timestamp = At(15), ShardIndex = 0 });
        Log(it.Leaf, 1, prepare with { ShardIndex = 1, IsMigrated = true });
        Log(it.Leaf, 1, Copy(5, At(15)) with { ShardIndex = 1 });
        var (now, at) = ((int?)5, At(15));
        if (there != "nothing")
        {
            (now, at) = (there == "deletes" ? null : 8, At(20));
            Log(it.Leaf, 1, (there == "deletes" ? BuildDelete(it.Key, treeId: MaterialiserTreeId) with { DeleteScope = named ? new() { OpenBatches = [id] } : DeleteScope.NoneOpen }
                : Change("r4", 8)) with { Timestamp = at, ShardIndex = 1 });
        }

        // Not by a leaf that holds it still.
        if (loggedAgain)
            Log(it.Leaf, 1, prepare with { ShardIndex = 0, IsMigrated = true });
        Log(it.Leaf, 1, Copy(now, at) with { ShardIndex = 0 });
        Log(it.Leaf, 0, BuildTerminal(id, committed: true) with { ShardIndex = 0, Timestamp = At(30) });
        it.Decide(id);
        await it.PadAsync();

        // A batch's plain value keeps the stamp of its prepare, so it is older than what the other shard did.
        var expected = adds ? (now ?? 0) + 2 : now;
        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null, declared: it.Leaf.MergeMode) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(expected), "a backup");
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected), "the leaf");

        HybridLogicalClock At(int later) => start with { Counter = start.Counter + later };

        LatticeMutation Change(string replica, int amount) =>
            BuildCommittedSet(it.Key, []) with { Value = null, Delta = GCounterDeltaBytes(replica, amount), Mode = LatticeMergeMode.GCounter, KnowsDeletes = true };

        LatticeMutation Copy(int? amount, HybridLogicalClock stamp) => (amount is not { } held ? BuildDelete(it.Key, treeId: MaterialiserTreeId)
            : BuildCommittedSet(it.Key, StateOf(held)) with { JoinedAs = LatticeMergeMode.GCounter, KnowsDeletes = named }) with
            {
                Timestamp = stamp, IsMerge = true, IsMigrated = true, DeleteScope = named ? new() { OpenBatches = [id] } : null,
            };

        static byte[] StateOf(int amount)
        {
            var shape = CrdtShape.ForGCounter();
            var state = shape.CreateEmpty();
            shape.MergeDelta(state, shape.DeserializeDelta(GCounterDeltaBytes("r4", amount)));
            return shape.SerializeState(state);
        }
    }

    /// <summary>
    /// The key was here before and has come back: the newer copy had replaced the first one when this shard changed it as a counter. A leaf that has
    /// run all the time reads the first copy again.
    /// </summary>
    [Test]
    public async Task A_copy_that_a_newer_one_had_replaced_is_not_added_when_it_is_read_again([Values] bool saysWhatWasDeleted)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = true };
        await it.OpenAsync();
        var first = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var newer = first with { Counter = first.Counter + 1 };
        foreach (var (amount, at) in new[] { (2, first), (4, newer) })
            await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = LwwValue<byte[]>.Create(HeldAs(it, amount), at) }, isCrossShardMigration: true);
        await it.WriteAsync(it.Key, 3);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(7), "precondition");

        ((ILeafProjection)it.Leaf.Grain).Apply(BuildCommittedSet(it.Key, HeldAs(it, 2)) with
        {
            Timestamp = first, ShardIndex = 0, IsMerge = true, IsMigrated = true, JoinedAs = LatticeMergeMode.LwwRegister, KnowsDeletes = saysWhatWasDeleted,
        });

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(7));
    }

    /// <summary>What a reader gets for the key once the leaf has read its log in this way, with the <paramref name="map"/>, or one that gives all to this shard.</summary>
    private static async Task<int?> ReadAfterAsync(DeletedBatchLeaf it, string how, string key, ShardMap? map = null) =>
        await ReadBytesAfterAsync(it, how, key, map) is { } value ? it.Decode(value) : null;

    /// <summary>The same as it is stored.</summary>
    private static async Task<byte[]?> ReadBytesAfterAsync(DeletedBatchLeaf it, string how, string key, ShardMap? map = null)
    {
        switch (how)
        {
            case "reads on":
                await it.Leaf.Grain.DriveStarvedCheckpointAsync();
                // As a leaf does: changes first, then what it has to hold back until it has all of them.
                List<LatticeMutation> others = [.. (await LogOfAsync(it, 0)).Concat(await LogOfAsync(it, 1)).Where(static record => record.ShardIndex != 0)];
                foreach (var record in others.OrderBy(static record => record.Kind switch { MutationKind.Set => 0, MutationKind.DeleteRange when record.DeleteScope is not null => 1, _ => 2 }))
                    ((ILeafProjection)it.Leaf.Grain).Apply(record);


                break;
            case "online snapshot":
                it.Leaf.Map = ShardMap.CreateDefault(1, 1);
                it.Leaf.Factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(Arg.Any<string>()).Returns(_ => Task.FromResult<ShardMap?>(it.Leaf.Map));
                var frozen = await it.Leaf.Grain.FreezeProjectionAsync(CancellationToken.None);
                frozen.FrontierPerPartition = [-1, -1];
                var rows = await it.Leaf.Grain.FoldTailOntoFrozenAsync(frozen, [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset + 1)], CancellationToken.None);
                return rows.FirstOrDefault(row => row.Key == key).Value is { IsTombstone: false, Value: { } value } copy && !copy.IsExpired(DateTimeOffset.UtcNow.Ticks) ? value : null;
            default:
                if (how.Contains("snapshot"))
                    await StoreSnapshotAsync(it);
                if (how.EndsWith("less"))
                    it.Leaf.Stored!.SnapshotOffset = (it.Leaf.Stored.SnapshotOffsetsByPartition = [-1, -1])[0];
                it.Leaf.Crash();
                it.Leaf.Map = map ?? ShardMap.CreateDefault(1, 1);
                await it.Leaf.ActivateAsync();
                break;
        }

        return await it.Leaf.Grain.GetAsync(key);
    }

    [Test]
    public async Task What_this_shard_acknowledged_stays_under_a_range_delete_that_another_shard_logged(
        [Values("a write after it", "a batch committed after it", "a batch committed before it", "a copied row", "a deleted key")] string what,
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode,
        [ValueSource(nameof(WaysToReadTheLog))] string how, [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast, [Values] bool scoped)
    {
        if (what == "a copied row" && mode != LatticeMergeMode.LwwRegister)
            Assert.Ignore("a copied counter is left to the delete of the shard it came from");
        var it = new DeletedBatchLeaf(mode, range: true, rangeIn, readLast);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        switch (what)
        {
            case "a write after it":
            case "a deleted key":
                await it.WriteAsync(it.Key, 3);
                break;
            case "a copied row":
                await it.Leaf.Grain.MergeManyAsync(
                    new() { [it.Key] = LwwValue<byte[]>.Create([3], HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync())) }, isCrossShardMigration: true);
                break;
            default:
                await it.PrepareAsync(batch, 3);
                break;
        }

        if (what.EndsWith("committed before it"))
            await it.CommitAsync(batch);
        await LogDeleteOfAnotherShardAsync(it, rangeIn, scoped);
        if (what.EndsWith("committed after it"))
            await it.CommitAsync(batch);
        if (what == "a deleted key")
            await it.Leaf.Grain.DeleteAsync(it.Key);
        await it.PadAsync();
        int? expected = what == "a deleted key" ? null : 3;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "precondition: the open leaf");

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected));

        if (how != "online snapshot")
        {
            await it.WriteAsync(it.Key, 5);
            var written = expected is null || it.IsPlain ? 5 : 8;
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(written), "a write after that counts");
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(written), "after another opening");
        }
    }

    /// <summary>
    /// The key came here from shard 1, and the leaf also reads what that shard had logged for it. What
    /// shard 1 deleted is not brought back by those records, whichever of them a batch had prepared.
    /// </summary>
    [Test]
    public async Task What_the_old_shard_deleted_stays_deleted_when_the_leaf_reads_its_records(
        [Values] bool inABatch, [ValueSource(nameof(WaysToReadTheLog))] string how, [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast,
        [Values] bool scoped, [Values] bool copiedAgainLater)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, rangeIn, readLast);
        await it.OpenAsync();
        var stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        if (inABatch)
        {
            var batch = Guid.NewGuid();
            Log(it.Leaf, 1, BuildPreparedSet(batch, it.Key, [3]) with { Timestamp = stamp, ShardIndex = 1, PrepareStampOriginal = true });
            Log(it.Leaf, 0, BuildTerminal(batch, committed: true) with { ShardIndex = 1 });
        }
        else
        {
            Log(it.Leaf, 1, BuildCommittedSet(it.Key, [3]) with { Timestamp = stamp, ShardIndex = 1 });
        }

        await LogDeleteOfAnotherShardAsync(it, rangeIn, scoped);
        await it.PadAsync();
        // Without a scope a delete does not say whether the batch had been settled, and the log partition decides.
        if (inABatch && !scoped && rangeIn != 0)
            Assert.Ignore("a record from an older silo is applied as before");

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.Null);

        if (copiedAgainLater && how != "online snapshot")
        {
            await it.Leaf.Grain.MergeManyAsync(
                new() { [it.Key] = LwwValue<byte[]>.Create([9], HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync())) }, isCrossShardMigration: true);
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(9), "the old shard's newer value is taken");
        }
    }

    /// <summary>The copy of the row stands behind the delete in the log, which the leaf applied while it read.</summary>
    [Test]
    public async Task A_copy_that_is_read_after_another_shards_delete_is_there([Values(0, 1)] int rangeIn, [Values] bool scoped)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, rangeIn, 1);
        await it.OpenAsync();
        var stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, [3]) with { Timestamp = stamp, ShardIndex = 1 });
        await LogDeleteOfAnotherShardAsync(it, rangeIn, scoped);
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = LwwValue<byte[]>.Create([3], stamp) }, isCrossShardMigration: true);
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, "opens from the log", it.Key), Is.EqualTo(3));
    }

    /// <summary>
    /// A leaf from before v4.0.0 has no shard index, nor has a leaf that divided from one. It logs as
    /// shard 0, so what shard 0 logged counts as its own, and what any other shard logged does not.
    /// </summary>
    [Test]
    public async Task A_leaf_without_a_shard_index_keeps_what_it_wrote_under_another_shards_range_delete(
        [Values] bool ownDelete, [ValueSource(nameof(WaysToReadTheLog))] string how, [Values(0, 1)] int rangeIn, [Values] bool scoped)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, rangeIn, 1);
        await it.OpenAsync();
        it.Leaf.EditRow(static row => row.ShardIndex = null);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        await it.WriteAsync(it.Key, 3);
        if (ownDelete)
            await it.DeleteAsync();
        await LogDeleteOfAnotherShardAsync(it, rangeIn, scoped);
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(ownDelete ? null : (int?)3));
    }

    /// <summary>A snapshot stored between the old shard's write and its delete still knows whose row it is.</summary>
    [Test]
    public async Task A_snapshot_remembers_which_rows_came_from_another_shard([Values(0, 1)] int rangeIn, [Values] bool scoped)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, rangeIn, 1);
        await it.OpenAsync();
        var stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, [3]) with { Timestamp = stamp, ShardIndex = 1 });
        Assert.That(await ReadAfterAsync(it, "opens from the log", it.Key), Is.EqualTo(3), "precondition: read from the old shard's record");
        await StoreSnapshotAsync(it);
        await LogDeleteOfAnotherShardAsync(it, rangeIn, scoped);
        it.Leaf.Crash();

        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.Null);
    }

    /// <summary>
    /// A split does not send the old shard's range delete along. While the slot is still moving, a copied counter that this shard has
    /// not changed is deleted by it too, or the next copy would be added to the deleted amount. Once the map gives the slot to this shard the last copy
    /// has come, and a range delete that the old shard logs later says nothing here.
    /// </summary>
    [Test]
    public async Task A_copied_counter_is_deleted_by_the_other_shard_only_while_the_slot_moves(
        [Values("moves", "is here", "is here, and increased")] string slot, [Values(0, 1)] int rangeIn, [Values] bool scoped)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, rangeIn, 1);
        await it.OpenAsync();
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = await RowOfAnotherShardAsync(it, 2) }, isCrossShardMigration: true);
        if (slot.EndsWith("increased"))
            await it.WriteAsync(it.Key, 5);
        await it.PadAsync();
        // While shard 1 is merged into this one the map still routes to it, and notes the merge.
        it.Leaf.Map = RoutedToShard(it.Key, slot == "moves" ? 1 : 0);
        it.Leaf.Map.FoldNotes = slot == "moves" ? [new(1, 0)] : null;
        await OpenAgainAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(slot.EndsWith("increased") ? 7 : 2), "precondition: the copy is read");
        await LogDeleteOfAnotherShardAsync(it, rangeIn, scoped);

        // A range delete that lists its keys does not even get here: the key is still the other shard's by the map.
        int? right = slot switch { "moves" => scoped ? 2 : null, "is here" => 2, _ => 7 };
        for (var i = 0; i < 3; i++)
        {
            await OpenAgainAsync();
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(right), $"opening {i}");
        }

        if (slot != "moves")
        {
            Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(right), "a backup");
            return;
        }

        // The last copy has the delete, and the map changes after it.
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = LwwValue<byte[]>.Tombstone(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync())) }, isCrossShardMigration: true);
        await it.PadAsync();
        it.Leaf.Map = RoutedToShard(it.Key, 0);
        for (var i = 0; i < 3; i++)
        {
            await OpenAgainAsync();
            Assert.That(await it.ReadAsync(it.Key), Is.Null, $"moved, opening {i}");
        }

        Task OpenAgainAsync()
        {
            it.Leaf.Crash();
            return it.Leaf.ActivateAsync();
        }
    }

    /// <summary>
    /// The other shard gives a late counter the next stamp above its own row, and this shard's clock goes on from the same one. The two can be equal, and are not
    /// the same row all the same.
    /// </summary>
    [Test]
    public async Task A_late_counter_with_the_stamp_of_an_own_write_is_not_that_write([Values] bool isDelete, [Values] bool copyTells)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = true };
        await it.OpenAsync();
        var copied = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = LwwValue<byte[]>.Create(HeldAs(it, 2), copied) }, isCrossShardMigration: true);
        if (isDelete)
            await it.Leaf.Grain.DeleteAsync(it.Key);
        else
            await it.Leaf.Grain.SetAsync(it.Key, HeldAs(it, 9));
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, HeldAs(it, 2)) with
        {
            Timestamp = await it.Leaf.Grain.GetClockAsync(), ShardIndex = 1, IsMerge = true, IsMigrated = true, JoinedAs = LatticeMergeMode.GCounter, KnowsDeletes = copyTells,
        });
        await it.PadAsync();

        int? right = isDelete ? null : 9;
        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(right), "a backup");
        Assert.That(await ReadAfterAsync(it, "opens from the log", it.Key), Is.EqualTo(right), "an opening");
    }
}
