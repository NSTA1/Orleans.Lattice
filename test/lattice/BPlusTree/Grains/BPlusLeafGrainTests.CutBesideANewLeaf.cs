using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A leaf that a division has made beside an open batch knows its name and has not read its prepare. A consistent snapshot of the shard
    /// has the batch's value all the same: whether the batch is decided when the cut is made and its end is not there yet, or the end is in the tail.
    /// </summary>
    [Test]
    public Task A_consistent_snapshot_has_what_a_batch_wrote_that_was_open_when_a_leaf_was_born(
        [Values("value", "delete", "change")] string wrote, [Values] bool existed, [Values("decided", "end in the tail", "undecided")] string batch, [Values(0, 1)] int partition) => OneTurnAtATimeAsync(async () =>
    {
        const LatticeMergeMode mode = LatticeMergeMode.GCounter;
        var shard = new StoryShard(maxLeafKeys: 6, null) { RowInterval = static () => TimeSpan.Zero };
        await shard.OpenRootAsync();
        string Key(char first) => Enumerable.Range(10, 90).Select(i => $"{first}{i}").First(key => WalPartitionHash.Compute(key, 2) == partition);
        var (stays, moves) = (Key('0'), Key('q'));
        await shard.Root.SetAsync("a10", [1]);
        await shard.Root.SetAsync("z20", [1]);
        foreach (var key in existed ? new[] { stays, moves } : [])
            await shard.Root.SetAsync(key, await PlainAsync(mode, 8));

        var open = new StoryBatch(4);
        foreach (var key in new[] { stays, moves })
        {
            open.Values[key] = wrote == "delete" ? [] : await PlainAsync(mode, wrote == "change" && existed ? 12 : 4);
            if (wrote == "delete")
                open.Deletes.Add(key);
            if (wrote == "change")
                open.Changes[key] = (GCounterDeltaBytes("r4", 4), mode);
        }

        Assert.That(await shard.PrepareAsync(open), Is.True);
        for (var filler = 0; shard.Leaves.Count == 1; filler++)
            await shard.Root.SetAsync($"a{filler:D2}", [1]);
        var leaves = new[] { stays, moves }.Select(async key => shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value)).Select(static leaf => leaf.Result).ToArray();
        Assert.That(leaves[0], Is.Not.SameAs(leaves[1]), "precondition: divided between the two");

        if (batch == "decided")
            await shard.DecideAsync(open, committed: true);
        var gate = new SnapshotDecisionGate(Guid.NewGuid(), MaterialiserTreeId);
        await shard.Registry.AcquireCaptureGateAsync(gate.Token, TxRegistryCaptureGateMode.Gate, TimeSpan.FromMinutes(5));
        List<LeafBaselineFreeze> frozen = [];
        foreach (var leaf in leaves)
            frozen.Add(await leaf.Grain.FreezeProjectionAsync(CancellationToken.None));
        if (batch == "end in the tail")
        {
            // The new leaf has the prepare in a snapshot of its own when the end comes, and logs no row.
            await leaves[1].Grain.CaptureSnapshotAsync();
            leaves[1].Crash();
            await shard.ReopenAsync(leaves[1]);
            await shard.Registry.ReleaseCaptureGateAsync(gate.Token);
            await shard.DecideAsync(open, committed: true);
            await shard.EndAsync(open, logs: true);
            await shard.Registry.AcquireCaptureGateAsync(gate.Token, TxRegistryCaptureGateMode.Gate, TimeSpan.FromMinutes(5));
        }

        long[] head = [.. shard.Wal.Select(static wal => wal.NewestOffset + 1)];
        List<object?> read = [];
        Dictionary<string, (LwwValue<byte[]> Value, LatticeMergeMode? Mode)> joined = [];
        for (var i = 0; i < 2; i++)
        {
            var rows = await leaves[i].Grain.FoldTailOntoFrozenGatedAsync(frozen[i], head, gate, CancellationToken.None);
            var row = rows.FirstOrDefault(row => row.Key == (i == 0 ? stays : moves));
            read.Add(row.Key is null || row.Value.IsTombstone ? null : CounterLeaf(mode, undeclared: true).Decode(row.Value.Value!));
            ShardRootGrain.FoldRowsIntoUnion(rows, joined);
        }

        // As the shard root joins them. The old leaf still holds the prepare of the key that has moved.
        foreach (var key in new[] { stays, moves })
            read.Add(joined.GetValueOrDefault(key).Value is { IsTombstone: false, Value: { } value } ? CounterLeaf(mode, undeclared: true).Decode(value) : null);

        await shard.Registry.ReleaseCaptureGateAsync(gate.Token);
        object? before = existed ? 8L : null;
        object? after = wrote switch { "value" => 4L, "delete" => null, _ => existed ? 12L : 4L };
        var expected = batch == "undecided" ? before : after;
        Assert.That(read.Select(static one => one is null ? null : (object)Convert.ToInt64(one)), Is.EqualTo(new[] { expected, expected, expected, expected }), "the key that stays, the key that moves, and both once the leaves are joined");
    });

    /// <summary>
    /// The earlier leaf has added the batch's 2 to nothing. On the same stamp the later leaf has it too, whatever the writers are called, and its row counts: also a delete.
    /// On an older stamp the later leaf lacks the 2, and it is added there: to what was increased meanwhile too, and to nothing if that is a delete.
    /// </summary>
    [TestCase("same stamp", 10, 10)]
    [TestCase("same stamp", null, null)]
    [TestCase("older stamp", 8, 10)]
    [TestCase("older stamp", 40, 42)]
    [TestCase("older stamp", null, 2)]
    [TestCase("newer stamp", 42, 42)]
    [TestCase("newer stamp", null, null)]
    public void The_leaf_that_has_the_key_counts_when_a_shards_leaves_are_joined(string later, int? has, int? expected)
    {
        foreach (var first in new[] { "A", "z" })
        {
            byte[] State(int sum, bool withBatch)
            {
                var state = new GCounter();
                if (sum > 2)
                    state.Increment(first, withBatch ? sum - 2 : sum);
                if (withBatch)
                    state.Increment("b", 2);
                return JsonLatticeSerializer<GCounter>.Default.Serialize(state);
            }

            HybridLogicalClock At(long time) => new() { WallClockTicks = time };
            var stamp = At(later switch { "older stamp" => 90, "same stamp" => 100, _ => 110 });
            var row = has is { } sum ? LwwValue<byte[]>.Create(State(sum, withBatch: later != "older stamp"), stamp) with { ExpiresAtTicks = 500 } : LwwValue<byte[]>.Tombstone(stamp);
            Dictionary<string, (LwwValue<byte[]> Value, LatticeMergeMode? Mode)> joined = [];
            var kinds = new SnapshotProjectionFolder(MaterialiserTreeId, new CrdtShapeRegistry());

            ShardRootGrain.FoldRowsIntoUnion([new("k", LwwValue<byte[]>.Create(State(2, withBatch: true), At(100)), LatticeMergeMode.GCounter)], joined, kinds);
            ShardRootGrain.FoldRowsIntoUnion([new("k", row, LatticeMergeMode.GCounter)], joined, kinds);

            var read = joined["k"].Value;
            Assert.That(read.IsTombstone ? null : (long?)JsonLatticeSerializer<GCounter>.Default.Deserialize(read.Value!).Value, Is.EqualTo(expected), first);
            Assert.That(read.ExpiresAtTicks, Is.EqualTo(has is null ? 0 : 500), "the expiry of what was there");
            Assert.That(read.Timestamp, Is.EqualTo(later == "newer stamp" ? stamp : At(100)));
        }
    }

    /// <summary>
    /// The later leaf's counter had expired when the batch prepared its 2, and that leaf lacks the 2. As on a leaf: the counter starts from nothing, and in a tree that declares its kind it lives again.
    /// </summary>
    [TestCase(null, 2)]
    [TestCase(LatticeMergeMode.GCounter, 10)]
    public void A_change_to_an_expired_counter_counts_as_on_a_leaf_when_a_shards_leaves_are_joined(LatticeMergeMode? declared, int expected)
    {
        Dictionary<string, (LwwValue<byte[]> Value, LatticeMergeMode? Mode)> joined = [];
        var expired = LwwValue<byte[]>.Create(GCounterState(("A", 8)), new() { WallClockTicks = 40 }) with { ExpiresAtTicks = 50 };
        foreach (var value in new[] { LwwValue<byte[]>.Create(GCounterState(("b", 2)), new() { WallClockTicks = 100 }), expired })
            ShardRootGrain.FoldRowsIntoUnion([new("k", value, LatticeMergeMode.GCounter)], joined, new(MaterialiserTreeId, new()) { DeclaredKind = declared });
        var read = joined["k"].Value;
        Assert.That((JsonLatticeSerializer<GCounter>.Default.Deserialize(read.Value!).Value, read.ExpiresAtTicks), Is.EqualTo(((long)expected, 0L)));
    }

    /// <summary>The earlier leaf holds what two batches prepared, and the later one has the first of them already. Each counts once.</summary>
    [Test]
    public void A_change_that_both_leaves_have_counts_once_when_a_shards_leaves_are_joined()
    {
        Dictionary<string, (LwwValue<byte[]> Value, LatticeMergeMode? Mode)> joined = [];
        foreach (var (time, state) in new[] { (110L, GCounterState(("b", 2), ("c", 3))), (100L, GCounterState(("A", 8), ("b", 2))) })
            ShardRootGrain.FoldRowsIntoUnion([new("k", LwwValue<byte[]>.Create(state, new() { WallClockTicks = time }), LatticeMergeMode.GCounter)], joined, new(MaterialiserTreeId, new()));
        Assert.That(JsonLatticeSerializer<GCounter>.Default.Deserialize(joined["k"].Value.Value!).Value, Is.EqualTo(13));
    }

    /// <summary>A whole value is not added to anything: the newer one counts, and the later leaf's on the same stamp. Also if the bytes are those of a counter.</summary>
    [Test]
    public void The_newer_whole_value_counts_when_a_shards_leaves_are_joined([Values(90, 100, 110)] long later, [Values(LatticeMergeMode.LwwRegister, null)] LatticeMergeMode? mode)
    {
        Dictionary<string, (LwwValue<byte[]> Value, LatticeMergeMode? Mode)> joined = [];
        foreach (var (time, state) in new[] { (100L, GCounterState(("z", 1))), (later, GCounterState(("A", 2))) })
            ShardRootGrain.FoldRowsIntoUnion([new("k", LwwValue<byte[]>.Create(state, new() { WallClockTicks = time }), mode)], joined, new(MaterialiserTreeId, new()));
        Assert.That(JsonLatticeSerializer<GCounter>.Default.Deserialize(joined["k"].Value.Value!).Value, Is.EqualTo(later < 100 ? 1 : 2));
    }

    /// <summary>A write runs beside the cut while that reads the log for the batch's prepare. What the cut has in its rows lies below where the tail begins, so it is not counted once more.</summary>
    [Test]
    public Task A_write_beside_a_cut_that_reads_the_log_is_in_its_rows_or_in_the_tail([Values(0, 1)] int partition) => OneTurnAtATimeAsync(async () =>
    {
        var (shard, born, key) = await LeafBornBesideABatchAsync(partition, records: 0);
        var beside = Enumerable.Range(10, 90).Select(static i => $"r{i}").First(other => WalPartitionHash.Compute(other, 2) == partition);
        shard.Wal[partition].OnRead = async () =>
        {
            shard.Wal[partition].OnRead = null;
            await born.Grain.SetAsync(beside, [7]);
        };

        var frozen = await born.Grain.FreezeProjectionAsync(CancellationToken.None);

        var written = shard.Wal[partition].Entries.Last(entry => entry.Mutation.Key == beside).Offset;
        Assert.That(frozen.Rows.Any(row => row.Key == beside), Is.EqualTo(frozen.FrontierPerPartition[partition] >= written));
        Assert.That(frozen.Pending.Select(static entry => entry.Key), Is.EqualTo(new[] { key }));
    });

    /// <summary>A bulk write is in the log when the cut is made, and the leaf has not stored its rows yet. The cut waits for it, as what comes after the cut is read from above its record. If the write does not end, there is no cut.</summary>
    [Test]
    public Task A_cut_has_a_write_that_is_logged_and_not_stored_yet([Values] bool isConfirmed) => OneTurnAtATimeAsync(async () =>
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true };
        await leaf.ActivateAsync();
        leaf.Grain.SetMutationDrainDeadlineForTest(isConfirmed ? TimeSpan.FromSeconds(30) : TimeSpan.FromMilliseconds(50));
        var onItsWay = leaf.Writer!.HoldReplies = new TaskCompletionSource();
        var write = leaf.Grain.SetManyAsync([new("k1", [7])]);
        var record = leaf.Wal.SelectMany(static (log, partition) => log.Entries.Select(entry => (Partition: partition, entry.Offset, entry.Mutation.Key))).Single(static one => one.Key == "k1");
        Assert.That(write.IsCompleted, Is.False, "precondition: logged and not confirmed");

        var cut = leaf.Grain.FreezeProjectionAsync(CancellationToken.None);
        if (!isConfirmed)
            Assert.That(await cut.ContinueWith(static ended => ended.Exception?.InnerException, TaskScheduler.Current), Is.TypeOf<TimeoutException>());
        leaf.Writer.HoldReplies = null;
        onItsWay.SetResult();
        await write;
        if (!isConfirmed)
            return;

        var frozen = await cut;
        Assert.That(frozen.FrontierPerPartition[record.Partition], Is.GreaterThanOrEqualTo(record.Offset), "precondition: the tail begins above it");
        Assert.That(frozen.Rows.Select(static row => row.Key), Is.EqualTo(new[] { "k1" }));
    });

    /// <summary>
    /// The cut waits for a write, and a delete, a plain value or a batch's prepare of another key lands meanwhile. It is in the cut's rows and is read in the tail once more.
    /// What comes after it in the tail, an increase or the batch's end, still counts once.
    /// </summary>
    [Test]
    public Task What_lands_while_a_cut_waits_counts_once([Values("delete", "value", "change")] string lands) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 0, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var onItsWay = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
        var write = it.Leaf.Grain.SetManyAsync([new(it.RangeStart, [7])]);
        var cut = it.Leaf.Grain.FreezeProjectionAsync(CancellationToken.None);
        for (var i = 0; i < 20; i++)
            await Task.Yield();
        it.Leaf.Writer.HoldReplies = null;
        var batch = Guid.NewGuid();
        if (lands == "delete")
            await it.Leaf.Grain.DeleteAsync(it.Key);
        else if (lands == "value")
            await it.Leaf.Grain.SetAsync(it.Key, HeldAs(it, 2));
        else
            await PrepareAsync(it, batch, await StageAsync(it, 3));
        Assert.That(cut.IsCompleted, Is.False, "precondition: the cut waits");
        onItsWay.SetResult();
        await write;
        var frozen = await cut;
        Assert.That(it.Leaf.Wal[1].NewestOffset, Is.GreaterThan(frozen.FrontierPerPartition[1]), "precondition: it is read in the tail too");

        if (lands == "change")
            await it.CommitAsync(batch);
        else
            await it.WriteAsync(it.Key, 3);
        var rows = await it.Leaf.Grain.FoldTailOntoFrozenAsync(frozen, [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset + 1)], CancellationToken.None);

        var right = lands switch { "delete" => 3, "value" => 5, _ => 11 };
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(right), "the leaf");
        Assert.That(it.Decode(rows.Single(row => row.Key == it.Key).Value.Value!), Is.EqualTo(right), "the cut");
    });

    /// <summary>The batch was prepared a short while ago, so a cut reads little of a long log, and only the first one does. If the log has the prepare no more, all of it is read, and that only once.</summary>
    [Test]
    public Task A_cut_beside_a_new_leaf_reads_little_of_a_long_log_and_reads_it_once([Values] bool isTrimmed) => OneTurnAtATimeAsync(async () =>
    {
        var (shard, born, key) = await LeafBornBesideABatchAsync(partition: 1, records: 100_000);
        if (isTrimmed)
            shard.Wal[1].Rewrite(record => record.IsPrepared ? BuildCommittedSet("a00", [1]) : record);
        var reads = 0;
        foreach (var wal in shard.Wal)
            wal.OnRead = () => Task.FromResult(reads++);

        var first = await born.Grain.FreezeProjectionAsync(CancellationToken.None);
        var readsOfFirst = reads;
        var second = await born.Grain.FreezeProjectionAsync(CancellationToken.None);

        TestContext.Out.WriteLine($"{readsOfFirst} reads of a log of {shard.Wal[1].NewestOffset + 1} records");
        Assert.That(readsOfFirst, isTrimmed ? Is.GreaterThan(10) : Is.InRange(1, 10));
        Assert.That(reads, Is.EqualTo(readsOfFirst), "the second cut");
        foreach (var cut in new[] { first, second })
            Assert.That(cut.Pending.Select(static entry => entry.Key), Is.EqualTo(isTrimmed ? [] : new[] { key }));
    });

    private static async Task<(StoryShard Shard, DeferredWorkLeaf Born, string Key)> LeafBornBesideABatchAsync(int partition, int records)
    {
        var shard = new StoryShard(maxLeafKeys: 6, null) { RowInterval = static () => TimeSpan.Zero };
        await shard.OpenRootAsync();
        var key = Enumerable.Range(10, 90).Select(static i => $"q{i}").First(key => WalPartitionHash.Compute(key, 2) == partition);
        await shard.Root.SetAsync("a10", [1]);
        await shard.Root.SetAsync("z20", [1]);
        shard.Wal[partition].GrowTo(shard.Wal[partition].NewestOffset + records, static _ => BuildCommittedSet("a00", [1]));
        var open = new StoryBatch(4);
        open.Values[key] = await PlainAsync(LatticeMergeMode.GCounter, 4);
        Assert.That(await shard.PrepareAsync(open), Is.True);
        for (var filler = 0; shard.Leaves.Count == 1; filler++)
            await shard.Root.SetAsync($"a{filler:D2}", [1]);
        return (shard, shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value), key);
    }
}
