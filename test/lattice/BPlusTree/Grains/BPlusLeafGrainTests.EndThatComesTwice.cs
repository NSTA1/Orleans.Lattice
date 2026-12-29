using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The end of an atomic batch comes twice, as when its first answer was lost, and the batch wrote a plain value or a delete over a counter or a
/// set. In a tree that declares its kind an end does not say that its value is a plain one. The second end must not add it to what is there.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// a adds. V prepares a plain value, X a delete, A a plain value that is aborted, and v, x or n ends that batch. W is a later batch with a plain value,
    /// D one that deletes, both with an end that comes twice. o opens the leaf, s after storing a snapshot. r is what a leaf of v10.6.0 logs for the
    /// second end of V, and O opens a log that says no more than one of v10.6.0.
    /// </summary>
    private static async Task<string?> TellOfEndsThatComeTwiceAsync(string story, LatticeMergeMode mode, bool undeclared, string how)
    {
        var it = undeclared ? CounterLeaf(mode, undeclared: true) : new DeletedBatchLeaf(mode, false, 1, 1) { ClusterId = "here" };
        await it.OpenAsync();
        Dictionary<char, (Guid Batch, byte[]? Value, HybridLogicalClock At, int? Amount)> open = [];
        HashSet<char> ended = [];
        int? want = null;
        var amount = 1;
        foreach (var step in story)
        {
            switch (step)
            {
                case 'a':
                    await it.WriteAsync(it.Key, amount);
                    want = (want ?? 0) + amount;
                    break;
                case 'V' or 'X' or 'A':
                    await StageAsync(step);
                    break;
                case 'v' or 'x' or 'n':
                    await EndAsync(char.ToUpperInvariant(step == 'n' ? 'A' : step));
                    break;
                case 'W' or 'D':
                    await StageAsync(step);
                    await EndAsync(step);
                    await EndAsync(step);
                    break;
                case 'r':
                    var brought = open['V'];
                    Land(it, new()
                    {
                        TreeId = MaterialiserTreeId, Kind = MutationKind.Set, Key = it.Key, ShardIndex = 0, Value = brought.Value, TransactionId = brought.Batch, IsBackstop = true,
                        Mode = mode, Timestamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()),
                    });
                    break;
                default:
                    if (step == 'O')
                    {
                        foreach (var wal in it.Leaf.Wal)
                            wal.Rewrite(static record => record with { KnowsDeletes = false, BuildsOnDelete = null, DeleteScope = null, MatchedKeys = null, StagedAs = null });
                    }

                    if (step == 's')
                        await StoreSnapshotAsync(it);
                    it.Leaf.Crash();
                    it.Leaf.Map = ShardMap.CreateDefault(1, 1);
                    await it.Leaf.ActivateAsync();
                    break;
            }

            amount *= 2;
        }

        await it.PadAsync();
        var now = await it.ReadAsync(it.Key);
        var folded = await FoldFromStartAsync(it);
        var after = await ReadAfterAsync(it, how, it.Key);
        return now == want && folded == want && after == want ? null : $"{story}: expected {want}, open {now}, folded {folded}, after {after}";

        async Task StageAsync(char name)
        {
            var batch = Guid.NewGuid();
            var value = name is 'X' or 'D' ? null : await PlainAsync(mode, amount);
            using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
            if (value is not null)
                await PrepareAsync(it.Leaf.Grain, batch, value, it.Key);
            else
            {
                LatticeTransactionContext.Set(batch);
                using (LatticePreparedContext.BeginScope())
                    await it.Leaf.Grain.DeleteAsync(it.Key);
                LatticeTransactionContext.Set(Guid.Empty);
            }

            open[name] = (batch, value, it.Leaf.Writer!.Appended[^1].Timestamp, value is null ? null : amount);
        }

        async Task EndAsync(char name)
        {
            var (batch, value, at, staged) = open[name];
            var commits = name != 'A';
            var isFirst = ended.Add(name);
            if (commits && isFirst)
                it.LogCommit(batch);
            else if (isFirst)
                it.LogEnd(batch, committed: false);
            using (LatticeOriginalPrepareStampContext.With(commits ? new() { [it.Key] = at } : null))
            using (LatticeTerminalDeleteContext.With(value is null ? new Dictionary<string, bool> { [it.Key] = true } : null))
                await it.Leaf.Grain.ApplyTxTerminalAsync(batch, commits, commits ? new Dictionary<string, byte[]> { [it.Key] = value ?? [] } : null);
            if (commits && isFirst)
                want = staged;
        }
    }

    [Test]
    public async Task An_end_that_comes_twice_leaves_what_it_left_the_first_time(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool undeclared, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        string[] stories =
        [
            "Vvv", "Vvva", "aVvv", "aVvva", "aVvvva", "aVvvaa", "aVvav", "aVvov", "aVvova", "aVvvo", "aVvvoa", "aVvvao", "aVvvas", "aVvvsa", "aVsvva",
            // What came later stays above it.
            "aVvvD", "aVvvDa", "aVvvDo", "aVvDv", "aVvDva", "aVvDsv", "aVvDsva", "aVvvW", "aVvvWa", "aVvWv", "aVvWva", "aVvWsv", "aVvWsva", "aVvvWsa",
            // An aborted value, and deletes.
            "aAnn", "aAnna", "aXxx", "aXxxa", "aXxxao", "aXxax", "aXxsxa",
        ];
        List<string> wrong = [];
        foreach (var story in stories)
        {
            if (await TellOfEndsThatComeTwiceAsync(story, mode, undeclared, how) is { } fault)
                wrong.Add(fault);
        }

        Assert.That(wrong, Is.Empty, string.Join('\n', wrong));
    }

    /// <summary>A leaf of v10.6.0 logs the value of the second end once more, as a change, and none of its increases says what it was made on.</summary>
    [Test]
    public async Task An_end_that_came_twice_to_a_leaf_of_v10_6_0_is_read_right(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        List<string> wrong = [];
        foreach (var story in new[] { "VvrO", "VvraO", "aVvrO", "aVvraO", "aVvraOa", "aVvrOa", "aVvrOao", "aVvrOv", "aVvraOva", "aVsvraO" })
        {
            if (await TellOfEndsThatComeTwiceAsync(story, mode, undeclared: false, how) is { } fault)
                wrong.Add(fault);
        }

        Assert.That(wrong, Is.Empty, string.Join('\n', wrong));
    }

    /// <summary>The digest that the leaf has kept up to date is the one it makes anew from its stored rows.</summary>
    [Test]
    public async Task An_end_that_comes_twice_leaves_the_digest_of_the_rows([Values] bool increased)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 1) { ClusterId = "here" };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 1);
        var batch = Guid.NewGuid();
        await StagePlainAsync(it, batch, LatticeMergeMode.GCounter, 2);
        var at = it.Leaf.Writer!.Appended[^1].Timestamp;
        it.LogCommit(batch);
        for (var i = 0; i < 2; i++)
        {
            using var stamps = LatticeOriginalPrepareStampContext.With(new() { [it.Key] = at });
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [it.Key] = await PlainAsync(LatticeMergeMode.GCounter, 2) });
        }

        if (increased)
            await it.WriteAsync(it.Key, 4);
        await it.PadAsync();
        await it.Leaf.Grain.GetProjectionDigestAsync();
        var open = it.Leaf.Grain.PersistedProjectionHash!.ToArray();
        await StoreSnapshotAsync(it);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();

        await it.Leaf.Grain.GetProjectionDigestAsync();
        Assert.That(it.Leaf.Grain.PersistedProjectionHash, Is.EqualTo(open));
    }
}
