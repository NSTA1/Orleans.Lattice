using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Testing;
using Orleans.Serialization;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// Commits wait for deletes only as long as they must (#7006). A leaf with a long backlog of
    /// batches still gets further with every opening that is cut off, and its row stays small.
    /// </summary>
    [Test]
    public async Task A_leaf_with_thousands_of_batches_to_read_opens_although_every_opening_is_cut_off(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode,
        [Values(1, 4)] int partitions,
        [Values] bool withRangeDeletes)
    {
        const int Batches = 3_000;
        const int ReadsPerOpening = 6;
        var leaf = new DeferredWorkLeaf { MergeMode = mode, Wal = [.. Enumerable.Range(0, partitions).Select(_ => new GrowingWal())] };
        leaf.EditRow(row => row.ShardIndex = 0);
        var keys = Enumerable.Range(0, 5).Select(n => DeferredWorkKey(0, n, partitions)).ToArray();
        var expected = new Dictionary<string, int>();
        List<LatticeMutation>[] log = [.. Enumerable.Range(0, partitions).Select(_ => new List<LatticeMutation>())];
        var clock = 1_000L;
        for (var i = 0; i < Batches; i++)
        {
            var (batch, key) = (Guid.NewGuid(), keys[i % keys.Length]);
            var prepare = BuildPreparedSet(batch, key, [(byte)(i % 100)], hlcPhysical: ++clock) with { PrepareStampOriginal = true };
            if (mode == LatticeMergeMode.GCounter)
                prepare = prepare with { Delta = GCounterDeltaBytes($"r{i}", 1), Mode = mode };
            log[0].Add(prepare);
            log[0].Add(BuildTerminal(batch, committed: true));
            expected[key] = mode == LatticeMergeMode.GCounter ? expected.GetValueOrDefault(key) + 1 : i % 100;
            if (withRangeDeletes && i % 500 == 250)
            {
                log[^1].Add(BuildDeleteRange(keys[0], keys[0] + "\0", hlcPhysical: ++clock, treeId: MaterialiserTreeId) with { DeleteScope = new(), MatchedKeys = [keys[0]] });
                expected[keys[0]] = 0;
            }
        }

        for (var p = 0; p < log.Length; p++)
        {
            var records = log[p];
            leaf.Wal[p].GrowTo(records.Count, o => records[(int)o - 1]);
            leaf.Wal[p].MaxRecordsPerSlice = 100;
        }

        var (openings, largest, reads) = (0, 0, 0);
        foreach (var wal in leaf.Wal)
            wal.OnRead = () => ++reads > ReadsPerOpening ? throw new OperationCanceledException("cut short") : Task.CompletedTask;
        for (var open = false; !open && openings < 200; openings++)
        {
            reads = 0;
            try
            {
                await leaf.ActivateAsync();
                open = true;
            }
            catch (OperationCanceledException)
            {
                leaf.Crash();
            }

            largest = Math.Max(largest, leaf.Row.UnresolvedReplayWork?.Count ?? 0);
        }

        Assert.That(openings, Is.LessThanOrEqualTo(25), "every opening gets further");
        Assert.That(largest, Is.LessThanOrEqualTo(300), "records kept in the leaf's row");
        reads = int.MinValue;
        foreach (var key in keys)
        {
            var value = await leaf.Grain.GetAsync(key);
            var held = mode == LatticeMergeMode.GCounter
                ? value is null ? 0 : (int)((GCounter)CrdtShape.ForGCounter().DeserializeState(value)).Value
                : value![0];
            Assert.That(held, Is.EqualTo(expected[key]), key);
        }
    }

    /// <summary>
    /// As above, with the batches' outcomes in another log partition than their values, read first (#7030).
    /// Nothing can be done with an outcome until its value has been read, so each is kept in the row, and
    /// once the row was full no opening got further than the one before. A leaf whose row is full
    /// therefore reads the outcomes last.
    /// </summary>
    [Test]
    public async Task A_leaf_opens_when_the_outcomes_of_its_batches_are_read_before_their_values(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode,
        [Values(6, 40)] int readsPerOpening)
    {
        const int Batches = 3_000;
        var leaf = new DeferredWorkLeaf { MergeMode = mode, Wal = [new GrowingWal(), new GrowingWal()] };
        leaf.EditRow(row => row.ShardIndex = 0); // so partition 0 holds the outcomes
        var keys = Enumerable.Range(0, 5).Select(n => DeferredWorkKey(1, n, 2)).ToArray();
        var expected = new Dictionary<string, int>();
        var (values, outcomes) = (new List<LatticeMutation>(), new List<LatticeMutation>());
        for (var i = 0; i < Batches; i++)
        {
            var (batch, key) = (Guid.NewGuid(), keys[i % keys.Length]);
            var prepare = BuildPreparedSet(batch, key, [(byte)(i % 100)], hlcPhysical: 1_000 + i) with { PrepareStampOriginal = true };
            if (mode == LatticeMergeMode.GCounter)
                prepare = prepare with { Delta = GCounterDeltaBytes($"r{i}", 1), Mode = mode };
            values.Add(prepare);
            values.Add(BuildSet(DeferredWorkKey(1, 9, 2), [1], hlcPhysical: 1_000 + i)); // the longer part is read last
            outcomes.Add(BuildTerminal(batch, committed: true));
            expected[key] = mode == LatticeMergeMode.GCounter ? expected.GetValueOrDefault(key) + 1 : i % 100;
        }

        leaf.Wal[0].GrowTo(outcomes.Count, o => outcomes[(int)o - 1]);
        leaf.Wal[1].GrowTo(values.Count, o => values[(int)o - 1]);
        var (openings, largest, reads) = (0, 0, 0);
        foreach (var wal in leaf.Wal)
        {
            wal.MaxRecordsPerSlice = 100;
            wal.OnRead = () => ++reads > readsPerOpening ? throw new OperationCanceledException("cut short") : Task.CompletedTask;
        }

        for (var open = false; !open && openings < 200; openings++)
        {
            reads = 0;
            try
            {
                await leaf.ActivateAsync();
                open = true;
            }
            catch (OperationCanceledException)
            {
                leaf.Crash();
            }

            largest = Math.Max(largest, leaf.Row.UnresolvedReplayWork?.Count ?? 0);
        }

        TestContext.Out.WriteLine($"OPENINGS {openings} largest={largest}");
        Assert.That(openings, Is.LessThanOrEqualTo(40), "every opening gets further");
        Assert.That(
            leaf.Logs.Warnings,
            Has.Some.Contains($"{leaf.Id}").And.Contains($"MaxDurableUnresolvedReplayWork of {leaf.Cap}"),
            "a log line names the leaf and the limit that cost it progress");
        reads = int.MinValue;
        foreach (var key in keys)
        {
            var value = await leaf.Grain.GetAsync(key);
            var held = mode == LatticeMergeMode.GCounter ? (int)((GCounter)CrdtShape.ForGCounter().DeserializeState(value!)).Value : value![0];
            Assert.That(held, Is.EqualTo(expected[key]), key);
        }
    }

    /// <summary>
    /// Records that must wait until every partition is read, far more than the row may hold, and an
    /// activation whose attempts are all cut short (#7014). Each attempt has to keep what it read.
    /// </summary>
    [Test]
    public async Task An_attempt_after_one_cut_short_at_the_limit_keeps_what_it_reads([Values] bool rangeDeletes)
    {
        const int Records = 600;
        var (first, second) = (DeferredWorkKey(1, 0), DeferredWorkKey(1, 1));
        var batch = Guid.NewGuid();
        var leaf = new DeferredWorkLeaf { Cap = 50, RoutedTo = 1 };
        leaf.EditRow(row => row.ShardIndex = 1); // so the partition read last cannot be the one with these records

        // With a shard map, another shard's outcome may settle a prepare that moved here with its key.
        leaf.Wal[0].GrowTo(Records, o => rangeDeletes
            ? BuildDeleteRange(first, first + "\0", hlcPhysical: 300, hlcLogical: o, treeId: MaterialiserTreeId)
            : BuildTerminal(o == 1 ? batch : Guid.NewGuid(), committed: true) with { Key = "2", ShardIndex = 2 });
        leaf.Wal[1].GrowTo(Records + 1, o => o == 1
            ? BuildPreparedSet(batch, first, [7], hlcPhysical: 100) with { PrepareStampOriginal = true, ShardIndex = 2 }
            : BuildCommittedSet(second, [1], hlcPhysical: 100));
        var (attempts, reads) = (0, 0);
        foreach (var wal in leaf.Wal)
        {
            wal.MaxRecordsPerSlice = 10;
            wal.OnRead = () => ++reads > 6 ? throw new OperationCanceledException("cut short") : Task.CompletedTask;
        }

        Assert.That(async () => await leaf.ActivateAsync(), Throws.InstanceOf<OperationCanceledException>());
        var activation = leaf.Grain;
        for (var open = false; !open && attempts < 100; attempts++)
        {
            reads = 0;
            try
            {
                await leaf.Grain.GetAsync(second);
                open = true;
            }
            catch (LatticeSaturatedException)
            {
                // Reported once; the next call starts another attempt.
            }
        }

        Assert.That(attempts, Is.LessThanOrEqualTo(60), "every attempt gets further");
        Assert.That(leaf.Grain, Is.SameAs(activation));
        reads = int.MinValue;
        Assert.That(await leaf.Grain.GetAsync(first), Is.EqualTo(rangeDeletes ? null : new byte[] { 7 }), "what waited in the row was applied");
    }

    /// <summary>
    /// The room past the limit is limited by size: a store refuses a row that is too large, and an
    /// opening would then keep nothing at all (#7014). The warning says when it is used up.
    /// </summary>
    [Test]
    public async Task The_room_past_the_limit_ends_below_what_a_store_accepts()
    {
        const int Records = 600;
        var (first, second) = (DeferredWorkKey(1, 0), DeferredWorkKey(1, 1));
        var leaf = new DeferredWorkLeaf { Cap = 50 };
        leaf.EditRow(row => row.ShardIndex = 1);
        leaf.Wal[0].GrowTo(Records, o => BuildDeleteRange(first, first + "\0", hlcPhysical: 300, hlcLogical: o, treeId: MaterialiserTreeId)
            with { ShardIndex = 1, Principal = new string('p', 1_000) });
        leaf.Wal[1].GrowTo(Records + 1, o => BuildCommittedSet(o == 1 ? first : second, [1], hlcPhysical: 100) with { ShardIndex = 1 });
        var reads = 0;
        foreach (var wal in leaf.Wal)
        {
            wal.MaxRecordsPerSlice = 10;
            wal.OnRead = () => ++reads > 6 ? throw new OperationCanceledException("cut short") : Task.CompletedTask;
        }

        Assert.That(async () => await leaf.ActivateAsync(), Throws.InstanceOf<OperationCanceledException>());
        for (var attempt = 0; attempt < 20; attempt++)
        {
            reads = 0;
            Assert.That(async () => await leaf.Grain.GetAsync(second), Throws.InstanceOf<LatticeSaturatedException>());
        }

        using var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        var stored = services.GetRequiredService<Serializer>().SerializeToArray(leaf.Row).Length;
        Assert.That(stored, Is.InRange(BPlusLeafGrain.MaxReplayWorkBytesPastLimit * 3 / 4, BPlusLeafGrain.MaxReplayWorkBytesPastLimit * 5 / 4), "the row used its room and stopped there");
        Assert.That(leaf.Logs.Warnings[0], Does.Contain("may keep more records"));
        Assert.That(leaf.Logs.Warnings[^1], Does.Contain("has also used the room past the limit"));

        reads = int.MinValue;
        await TestPoll.UntilAsync(async () => await ReadAsync() is not null, "the leaf to open", timeout: TimeSpan.FromMinutes(1));

        Assert.That(await leaf.Grain.GetAsync(first), Is.Null, "every delete was applied");

        async Task<byte[]?> ReadAsync()
        {
            try
            {
                return await leaf.Grain.GetAsync(second);
            }
            catch (LatticeSaturatedException)
            {
                return null; // the last attempt's failure, reported once
            }
        }
    }

    /// <summary>
    /// Another shard's outcome seems of no use to a leaf of a tree without a shard map, which refuses that
    /// shard's prepares. It is kept all the same (#7014): before the next attempt a fold may bring the
    /// prepare's key to this shard, and write the tree's first map. By then the registry may have
    /// forgotten the batch, so nothing else would settle the prepare.
    /// </summary>
    [Test]
    public async Task Outcome_of_another_shard_settles_a_prepare_that_a_later_shard_map_brings()
    {
        var (key, other, batch) = (DeferredWorkKey(1, 0), DeferredWorkKey(1, 1), Guid.NewGuid());
        var leaf = new DeferredWorkLeaf();
        leaf.EditRow(row => row.ShardIndex = 1);
        leaf.Wal[0].GrowTo(1, _ => BuildTerminal(batch, committed: true) with { Key = "2", ShardIndex = 2 });
        leaf.Wal[1].GrowTo(2, o => o == 1
            ? BuildPreparedSet(batch, key, [7], hlcPhysical: 100) with { PrepareStampOriginal = true, ShardIndex = 2 }
            : BuildCommittedSet(other, [1], hlcPhysical: 100));
        leaf.Wal[1].OnRead = () => throw new OperationCanceledException("cut short");
        Assert.That(async () => await leaf.ActivateAsync(), Throws.InstanceOf<OperationCanceledException>());

        leaf.Crash();
        leaf.Wal[1].OnRead = null;
        leaf.Map = new ShardMap { Slots = [.. Enumerable.Repeat(1, LatticeConstants.DefaultVirtualShardCount)] };
        await leaf.ActivateAsync();

        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(new byte[] { 7 }));
    }
}
