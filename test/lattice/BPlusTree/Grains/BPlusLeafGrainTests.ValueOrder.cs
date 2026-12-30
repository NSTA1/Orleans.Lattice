using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A prepare says by which order its value replaces the changes of other batches (issue #7131), because the answer of the
/// tree can change while the log is kept. The leaf asks the prepare first, wherever it has it from.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static async Task<DeferredWorkLeaf> OpenLeafOfAsync(LatticeMergeMode? declared)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, MergeMode = declared };
        leaf.EditRow(static row => row.ShardIndex = 0);
        await leaf.ActivateAsync();
        return leaf;
    }

    private static LatticeMutation LoggedPrepareOf(DeferredWorkLeaf leaf, string key) =>
        leaf.Wal.SelectMany(static wal => wal.Records).Single(record => record.IsPrepared && record.Key == key);

    [TestCase(null, true)]
    [TestCase(LatticeMergeMode.LwwRegister, true)]
    [TestCase(LatticeMergeMode.GCounter, false)]
    public async Task Prepare_of_a_value_says_its_order_only_where_no_crdt_kind_is_declared(LatticeMergeMode? declared, bool says)
    {
        var leaf = await OpenLeafOfAsync(declared);
        var (alone, first, second, changed, deleted) = (DeferredWorkKey(1), DeferredWorkKey(1, 1), DeferredWorkKey(1, 2), DeferredWorkKey(1, 3), DeferredWorkKey(1, 4));
        var batch = Guid.NewGuid();
        await PrepareAsync(leaf.Grain, batch, alone);
        await PrepareAsync(leaf.Grain, batch, first, second);
        using (LatticeDeltaContext.With(GCounterDeltaBytes("r1", 1)))
        using (LatticeStagedKindContext.With(changed, LatticeMergeMode.GCounter))
            await PrepareAsync(leaf.Grain, batch, changed);
        LatticeTransactionContext.Set(batch);
        using (LatticePreparedContext.BeginScope())
            await leaf.Grain.DeleteAsync(deleted);
        LatticeTransactionContext.Set(Guid.Empty);

        BatchValueOrder? said = says ? BatchValueOrder.ByPrepares : null;
        Assert.Multiple(() =>
        {
            foreach (var key in new[] { alone, first, second })
                Assert.That(LoggedPrepareOf(leaf, key).ValueOrder, Is.EqualTo(said), key);
            Assert.That(LoggedPrepareOf(leaf, changed).ValueOrder, Is.Null, "a change replaces nothing");
            Assert.That(LoggedPrepareOf(leaf, deleted).ValueOrder, Is.Null, "a delete always goes by the prepares");
            Assert.That(leaf.Grain.OrderOfValue(batch, first), Is.EqualTo(says ? BatchValueOrder.ByPrepares : BatchValueOrder.ByEnds));
        });
    }

    [Test]
    public async Task Order_of_a_value_is_what_its_prepare_says_after_the_tree_has_declared_another_kind([Values] bool prepareSaysIt)
    {
        var leaf = await OpenLeafOfAsync(null);
        var (batch, key) = (Guid.NewGuid(), DeferredWorkKey(1));
        await PrepareAsync(leaf.Grain, batch, key);
        if (!prepareSaysIt)
            leaf.Wal[1].Rewrite(static record => record with { ValueOrder = null });

        leaf.MergeMode = LatticeMergeMode.GCounter;
        await leaf.RestartAsync(cleanly: false);

        // A prepare of v10.6.0 says nothing, and the tree answers.
        Assert.That(leaf.Grain.OrderOfValue(batch, key), Is.EqualTo(prepareSaysIt ? BatchValueOrder.ByPrepares : BatchValueOrder.ByEnds));
    }

    /// <summary>
    /// The log of a tree that has declared a counter since: one value's prepare says that it goes by the prepares, the other's says nothing, as from v10.6.0.
    /// In the first the older change of the other batch is gone, although it ends later, and in the second it counts on top.
    /// </summary>
    [Test]
    public Task A_value_replaces_what_its_prepare_says_after_the_tree_has_declared_a_counter([Values] bool endsBeforeThat, [Values] bool divides) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1) };
        await shard.OpenRootAsync();
        var want = new Dictionary<string, int> { ["m1"] = 4, ["m2"] = 5 };
        var (change, value) = (new StoryBatch(1), new StoryBatch(2));
        foreach (var key in want.Keys)
        {
            change.Values[key] = await PlainAsync(LatticeMergeMode.GCounter, 1);
            change.Changes[key] = (GCounterDeltaBytes("r1", 1), LatticeMergeMode.GCounter);
            value.Values[key] = await PlainAsync(LatticeMergeMode.GCounter, 4);
        }

        Assert.That(await shard.PrepareAsync(change), Is.True);
        Assert.That(await shard.PrepareAsync(value), Is.True);
        foreach (var log in shard.Wal)
            log.Rewrite(static record => record.Key == "m2" ? record with { ValueOrder = null } : record);
        if (!endsBeforeThat)
            await shard.DeclareAsync(LatticeMergeMode.GCounter);
        await EndAsync(value);
        if (endsBeforeThat)
            await shard.DeclareAsync(LatticeMergeMode.GCounter);
        for (var i = 0; divides && shard.Leaves.Count == 1; i++)
            await shard.Root.ApplyCrdtDeltaAsync($"a{i}", LatticeMergeMode.GCounter, GCounterDeltaBytes("r1", 1));
        await EndAsync(change);
        await AssertReadsAsync("as it ended");

        foreach (var leaf in shard.Leaves.Values.ToArray())
        {
            leaf.Crash();
            await shard.ReopenAsync(leaf);
        }

        await AssertReadsAsync("after an opening");
        foreach (var (key, amount) in want)
            Assert.That(Decode(FoldOf(shard.Wal, key, "here")), Is.EqualTo(amount), $"{key} in a backup");

        async Task EndAsync(StoryBatch batch)
        {
            await shard.DecideAsync(batch, committed: true);
            await shard.EndAsync(batch, logs: true);
        }

        async Task AssertReadsAsync(string when)
        {
            foreach (var (key, amount) in want)
                Assert.That(Decode((await shard.Root.GetAsync(key))!), Is.EqualTo(amount), $"{key} {when}");
        }

        static int Decode(byte[]? row) => CounterLeaf(LatticeMergeMode.GCounter, undeclared: false).Decode(row!);
    });

    [Test]
    public async Task Order_of_a_value_goes_with_what_the_leaf_hands_on_of_its_prepare([Values] bool says)
    {
        var leaf = await OpenLeafOfAsync(says ? null : LatticeMergeMode.GCounter);
        var (batch, key) = (Guid.NewGuid(), DeferredWorkKey(1));
        await PrepareAsync(leaf.Grain, batch, key);

        BatchValueOrder? said = says ? BatchValueOrder.ByPrepares : null;
        var swept = (await leaf.Grain.GetPendingMutationsForSlotsAsync([0], 1)).Single();
        Assert.That(swept.ValueOrder, Is.EqualTo(said), "the sweep");
        var frozen = (await leaf.Grain.FreezeProjectionAndNextSiblingAsync(CancellationToken.None)).Freeze.Pending.Single();
        Assert.That(frozen.ValueOrder, Is.EqualTo(said), "the frozen base");
    }

    [Test]
    public async Task Prepare_that_is_copied_says_what_the_original_says([Values] bool byPrepares)
    {
        var original = byPrepares ? BatchValueOrder.ByPrepares : BatchValueOrder.ByEnds;
        // Each tree would say something else of itself.
        var leaf = await OpenLeafOfAsync(original == BatchValueOrder.ByPrepares ? LatticeMergeMode.GCounter : null);
        var (batch, alone, first, second) = (Guid.NewGuid(), DeferredWorkKey(1), DeferredWorkKey(1, 1), DeferredWorkKey(1, 2));
        using (LatticeValueOrderContext.With(alone, original))
            await PrepareAsync(leaf.Grain, batch, alone);
        using (LatticeValueOrderContext.With(new Dictionary<string, BatchValueOrder> { [first] = original, [second] = original }))
            await PrepareAsync(leaf.Grain, batch, first, second);

        foreach (var key in new[] { alone, first, second })
        {
            Assert.That(LoggedPrepareOf(leaf, key).ValueOrder, Is.EqualTo(original), key);
            Assert.That(leaf.Grain.OrderOfValue(batch, key), Is.EqualTo(original), key);
        }

        await leaf.RestartAsync(cleanly: false);
        Assert.That(leaf.Grain.OrderOfValue(batch, alone), Is.EqualTo(original), "after an opening");
    }

    [Test]
    public async Task Prepare_that_an_opening_puts_aside_is_logged_again_with_its_order()
    {
        var leaf = await OpenLeafOfAsync(LatticeMergeMode.GCounter);
        var (batch, key) = (Guid.NewGuid(), DeferredWorkKey(1));
        await leaf.Grain.ApplyPreparedReplayCommitAsync(
            batch,
            [new() { TransactionId = batch, Key = key, Value = [1], Timestamp = HybridLogicalClock.Tick(default), StampIsOriginal = true, ValueOrder = BatchValueOrder.ByPrepares }],
            HybridLogicalClock.Tick(default));

        Assert.That(LoggedPrepareOf(leaf, key).ValueOrder, Is.EqualTo(BatchValueOrder.ByPrepares));
    }

    [Test]
    public async Task New_leaf_is_told_the_order_of_a_value_whose_prepare_it_need_not_have([Values] bool opensAgain)
    {
        var pair = new DividingPair();
        await pair.WriteAsync();
        var batch = Guid.NewGuid();
        await PrepareAsync(pair.Donor.Grain, batch, "m06");
        await pair.Donor.RestartAsync(cleanly: true);
        await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(pair.Born.Row.LowKeyInclusive, "m06"), Is.LessThanOrEqualTo(0), "precondition: the key moved");
        Assert.That(pair.Born.Row.BatchesOpenAtBirth!.Single(open => open.Batch == batch).ValueOrder, Is.EqualTo(BatchValueOrder.ByPrepares));

        // It has only the word of the old leaf, and its tree would say something else.
        pair.Born.MergeMode = LatticeMergeMode.GCounter;
        foreach (var wal in pair.Born.Wal)
            wal.Rewrite(record => record.IsPrepared && record.TransactionId == batch ? record with { Key = "a, not here" } : record);
        await pair.Born.RestartAsync(cleanly: opensAgain);
        if (opensAgain)
            await pair.Born.RestartAsync(cleanly: false);
        Assert.That(pair.Born.Grain.OrderOfValue(batch, "m06"), Is.EqualTo(BatchValueOrder.ByPrepares));
        Assert.That(pair.Born.Grain.OrderOfValue(Guid.NewGuid(), "m06"), Is.EqualTo(BatchValueOrder.ByEnds), "of another batch it was told nothing");
    }

    [Test]
    public async Task Order_of_a_value_that_the_end_of_its_batch_brings_is_the_one_the_call_says()
    {
        var leaf = await OpenLeafOfAsync(LatticeMergeMode.GCounter);
        var (batch, key) = (Guid.NewGuid(), DeferredWorkKey(1));
        using (LatticeValueOrderContext.With(key, BatchValueOrder.ByPrepares))
            Assert.That(leaf.Grain.OrderOfDeliveredValue(batch, key), Is.EqualTo(BatchValueOrder.ByPrepares));
        Assert.That(leaf.Grain.OrderOfDeliveredValue(batch, key), Is.EqualTo(BatchValueOrder.ByEnds));
    }

    [Test]
    public async Task Order_of_a_value_is_forgotten_with_its_batch()
    {
        var leaf = await OpenLeafOfAsync(null);
        var (batch, key) = (Guid.NewGuid(), DeferredWorkKey(1));
        using (LatticeValueOrderContext.With(key, BatchValueOrder.ByEnds))
            await PrepareAsync(leaf.Grain, batch, key);
        Assert.That(leaf.Grain.OrderOfValue(batch, key), Is.EqualTo(BatchValueOrder.ByEnds));

        await leaf.Grain.ApplyTxTerminalAsync(batch, committed: false);
        Assert.That(leaf.Grain.OrderOfValue(batch, key), Is.EqualTo(BatchValueOrder.ByPrepares));
    }
}
