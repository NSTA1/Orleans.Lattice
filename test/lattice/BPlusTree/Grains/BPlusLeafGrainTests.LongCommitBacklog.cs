using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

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
                log[^1].Add(BuildDeleteRange(keys[0], keys[0] + "\0", hlcPhysical: ++clock, treeId: MaterialiserTreeId) with { DeleteScope = new() });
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
}
