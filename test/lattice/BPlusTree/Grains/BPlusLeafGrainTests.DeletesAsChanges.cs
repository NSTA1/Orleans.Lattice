using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A batch deletes a counter, set or map of a replicated tree. The leaf stages the change that takes away what the key shows, instead of a delete that the other clusters
/// cannot follow (issue #7192).
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static DeletedBatchLeaf ReplicatedSetLeaf() => new(LatticeMergeMode.OrSet, false, 1, 0) { ClusterId = "here" };

    /// <summary>As the coordinator of a batch sends it, <paramref name="asks"/> as one of this build does.</summary>
    private static Task StageDeleteInBatchAsync(DeletedBatchLeaf it, Guid batch, bool asks = true, bool alone = false, params string[] others) =>
        StageDeletesAsync([it.Key, .. others], batch, asks, entries => alone ? it.Leaf.Grain.SetAsync(it.Key, []) : it.Leaf.Grain.SetManyAsync(entries));

    private static async Task StageDeletesAsync(string[] keys, Guid batch, bool asks, Func<List<KeyValuePair<string, byte[]>>, Task> stage)
    {
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
        LatticeTransactionContext.Set(batch);
        try
        {
            using var prepared = LatticePreparedContext.BeginScope();
            using var deletes = LatticeAtomicBatchContext.With((keys.Length, 0), null, null, new HashSet<string>(keys));
            using var asked = asks ? LatticeDeletesAsChangesContext.Ask() : null;
            await stage([.. keys.Select(static key => new KeyValuePair<string, byte[]>(key, []))]);
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }
    }

    private static Task<PendingMutationSnapshot> StagedAsync(DeletedBatchLeaf it, Guid batch) => StagedAsync(it.Leaf.Grain, it.Key, batch);

    private static async Task<PendingMutationSnapshot> StagedAsync(BPlusLeafGrain leaf, string key, Guid batch) =>
        (await leaf.GetPendingMutationsForSlotsAsync([ShardMap.GetVirtualSlot(key, ConsolidationVirtualShardCount)], ConsolidationVirtualShardCount)).Single(staged => staged.TransactionId == batch && staged.Key == key);

    /// <summary>
    /// The shard is moving, or the tree is being resized, and the other side has nothing of the key yet. A delete that it turned into a change of its own would take nothing away there, and one that stayed
    /// a delete would not be what the other clusters get.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_goes_on_to_another_shard_or_copy_as_the_very_change([Values("a move", "a resize")] string during, [Values] bool alone)
    {
        const string key = "m11";
        int[] slots = [.. Enumerable.Range(0, ConsolidationVirtualShardCount)];
        var (from, to) = (new StoryShard(maxLeafKeys: 64, LatticeMergeMode.OrSet) { ClusterId = "here" }, new StoryShard(maxLeafKeys: 64, LatticeMergeMode.OrSet, index: during == "a resize" ? 0 : 1) { ClusterId = "here" });
        from.CopiesTo(to);
        await to.OpenRootAsync();
        await from.OpenRootAsync();
        await from.Root.ApplyCrdtDeltaAsync(key, LatticeMergeMode.OrSet, SingleAddOrSetDelta("8"));
        await (during == "a resize" ? from.Root.BeginShadowForwardAsync("copy", "resize", MaterialiserTreeId) : from.Root.BeginSplitAsync(1, slots, slots.Length));
        var batch = Guid.NewGuid();

        await StageDeletesAsync([key], batch, asks: true, entries => alone ? from.Root.SetAsync(key, []) : from.Root.SetManyAsync(entries));

        var (here, there) = (await StagedAsync(await LeafAsync(from), key, batch), await StagedAsync(await LeafAsync(to), key, batch));
        Assert.That((here.Delta, there.IsTombstone, there.Mode, there.Delta), Is.EqualTo((here.Delta, false, LatticeMergeMode.OrSet, here.Delta)));
        Assert.That(((OrSet)CrdtShape.ForOrSet().DeserializeState(there.Value!)).Tombstones, Is.Not.Empty, "precondition: something was taken away");

        async Task<BPlusLeafGrain> LeafAsync(StoryShard shard) => shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value).Grain;
    }

    /// <summary>The key stays and shows nothing. What is written while the batch is open stays, as the delete had not seen it.</summary>
    [Test]
    public async Task A_batchs_delete_in_a_replicated_tree_takes_away_what_the_key_shows_and_no_more(
        [Values] bool alone, [Values("nothing", "before the end", "after the end")] string isWritten, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = ReplicatedSetLeaf();
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var batch = Guid.NewGuid();

        await StageDeleteInBatchAsync(it, batch, alone: alone);

        var staged = await StagedAsync(it, batch);
        Assert.That((staged.IsTombstone, staged.Mode, staged.Delta is not null), Is.EqualTo((false, LatticeMergeMode.OrSet, true)));
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(8), "the batch is open");
        if (isWritten == "before the end")
            await it.WriteAsync(it.Key, 32);
        await it.CommitAsync(batch);
        if (isWritten == "after the end")
            await it.WriteAsync(it.Key, 32);

        await HoldsAsync(it, isWritten == "nothing" ? 0 : 32, how);
        Assert.That(await it.Leaf.Grain.GetAsync(it.Key), Is.Not.Null, "the key stays: the other clusters need to hear of what was taken away");
    }

    /// <summary>The leaf opens after the batch is decided and before its end comes. What callers wrote meanwhile stays, whether or not the end brings the change along.</summary>
    [Test]
    public async Task A_batchs_delete_takes_nothing_written_since_when_the_leaf_opens_before_its_end(
        [Values] bool hadValue, [Values] bool isWrittenBefore, [Values] bool bringsChange, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = ReplicatedSetLeaf();
        await it.OpenAsync();
        if (hadValue)
            await it.WriteAsync(it.Key, 8);
        var batch = Guid.NewGuid();
        await StageDeleteInBatchAsync(it, batch);
        var staged = await StagedAsync(it, batch);
        it.Decide(batch);
        if (isWrittenBefore)
            await it.WriteAsync(it.Key, 32);

        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        if (!isWrittenBefore)
            await it.WriteAsync(it.Key, 32);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(32), "before the end");
        it.LogCommit(batch);
        using (LatticeTerminalChangeContext.With(bringsChange ? new() { [it.Key] = (staged.Delta!, staged.Mode) } : null))
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, bringsChange ? new Dictionary<string, byte[]> { [it.Key] = staged.Value! } : null);

        await HoldsAsync(it, 32, how);
    }

    /// <summary>
    /// The leaf has divided, and the decided change of another batch is still on the old one. A reader is refused until it comes, and so is the delete: it would take away only what is here, and the change would stay for
    /// good (issue #7131). One that was staged before is the same when it is staged again.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_waits_for_a_decided_change_that_is_still_on_its_way_from_the_leaf_before([Values] bool alone, [Values] bool isStagedBefore, [Values] bool isCarriedOutAhead, [Values] bool opensAgain)
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided, new(mode: LatticeMergeMode.OrSet, clusterId: "here"));
        await pair.Donor.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.OrSet, SingleAddOrSetDelta("8"));
        var (change, deletes) = (Guid.NewGuid(), Guid.NewGuid());
        using (LatticeDeltaContext.With(SingleAddOrSetDelta("2")))
            await PrepareAsync(pair.Donor.Grain, change, "staged"u8.ToArray(), key);
        await pair.DivideAsync();
        var born = pair.Born;
        if (isStagedBefore)
            await StageAsync();
        decided.Add(change);

        if (isStagedBefore)
        {
            var staged = (await StagedAsync(born.Grain, key, deletes)).Delta;
            await StageAsync();
            Assert.That((await StagedAsync(born.Grain, key, deletes)).Delta, Is.EqualTo(staged));
        }
        else
        {
            var logged = born.Wal.Sum(static wal => wal.NewestOffset);
            await Assert.ThatAsync(StageAsync, Throws.InstanceOf<StaleShardRoutingException>());
            Assert.That(born.Wal.Sum(static wal => wal.NewestOffset), Is.EqualTo(logged), "nothing is staged");
        }

        if (isCarriedOutAhead)
            await CarryOutAsync(pair, change);
        else
            await pair.Donor.Grain.ApplyTxTerminalAsync(change, committed: true);
        if (!isStagedBefore)
            await StageAsync();
        decided.Add(deletes);
        await born.Grain.ApplyTxTerminalAsync(deletes, committed: true);

        string[] left = isStagedBefore ? ["2"] : [];
        Assert.That(await ElementsAsync(), Is.EqualTo(left));
        if (opensAgain)
        {
            born.Crash();
            await born.ActivateAsync();
            Assert.That(await ElementsAsync(), Is.EqualTo(left), "opened again");
        }

        Task StageAsync() => StageDeletesAsync([key], deletes, asks: true, entries => alone ? born.Grain.SetAsync(key, []) : born.Grain.SetManyAsync(entries));

        async Task<string[]> ElementsAsync() =>
            [.. ((OrSet)CrdtShape.ForOrSet().DeserializeState((await born.Grain.GetAsync(key))!)).Elements().Select(static element => System.Text.Encoding.UTF8.GetString(element))];
    }

    /// <summary>A reader sees a decided batch's change before its end is here, so the delete has to take it away. One that is open still is not seen, and stays.</summary>
    [Test]
    public async Task A_batchs_delete_takes_away_a_decided_change_and_leaves_an_open_one([Values] bool isDecided, [Values] bool alone, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = ReplicatedSetLeaf();
        await it.OpenAsync();
        var (changes, deletes) = (Guid.NewGuid(), Guid.NewGuid());
        await it.PrepareAsync(changes, 4);
        if (isDecided)
            it.Decide(changes);

        await StageDeleteInBatchAsync(it, deletes, alone: alone);
        await it.CommitAsync(deletes);
        await it.CommitAsync(changes);

        await HoldsAsync(it, isDecided ? 0 : 4, how);
    }

    /// <summary>The coordinator does not know whether the first call arrived. What came in between must not be taken away by the second one.</summary>
    [Test]
    public async Task A_batchs_delete_that_is_staged_twice_is_the_same_change()
    {
        var it = ReplicatedSetLeaf();
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var batch = Guid.NewGuid();
        await StageDeleteInBatchAsync(it, batch);
        var first = await StagedAsync(it, batch);
        await it.WriteAsync(it.Key, 32);

        await StageDeleteInBatchAsync(it, batch);

        Assert.That((await StagedAsync(it, batch)).Delta, Is.EqualTo(first.Delta));
        await it.CommitAsync(batch);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(32));
    }

    /// <summary>The tree was enabled for replication between the two calls, or a v10.6.0 coordinator made the first one.</summary>
    [Test]
    public async Task A_batchs_delete_that_was_staged_as_one_stays_one_when_it_is_staged_again([Values] bool alone)
    {
        var it = ReplicatedSetLeaf();
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var batch = Guid.NewGuid();
        await StageDeleteInBatchAsync(it, batch, asks: false, alone);

        await StageDeleteInBatchAsync(it, batch, alone: alone);

        Assert.That((await StagedAsync(it, batch)).IsTombstone, Is.True);
        await it.CommitAsync(batch);
        Assert.That(await it.ReadAsync(it.Key), Is.Null);
    }

    [Test]
    public async Task An_aborted_batchs_delete_takes_nothing_away([ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = ReplicatedSetLeaf();
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var batch = Guid.NewGuid();
        await StageDeleteInBatchAsync(it, batch);
        await it.AbortAsync(batch);

        await HoldsAsync(it, 8, how);
    }

    /// <summary>
    /// A coordinator of v10.6.0 would not ask for the change, and its end could delete the key on a leaf that has no prepare. A tree that is not replicated keeps its real deletes, and another cluster's or
    /// shard's delete has been staged as one there.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_stays_one([Values("not asked", "no cluster id", "no declared kind", "another cluster's", "another shard's")] string because, [Values] bool alone)
    {
        var it = because switch
        {
            "no cluster id" => new(LatticeMergeMode.OrSet, false, 1, 0) { ClusterId = "" },
            "no declared kind" => new(LatticeMergeMode.OrSet, false, 1, 0) { UndeclaredIn = "here" },
            _ => ReplicatedSetLeaf(),
        };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var batch = Guid.NewGuid();
        using (because == "another cluster's" ? LatticeOriginContext.With("there") : null)
        using (because == "another shard's" ? LatticeOriginalPrepareStampContext.With(new() { [it.Key] = await NextStampAsync(it) }) : null)
            await StageDeleteInBatchAsync(it, batch, asks: because != "not asked", alone);

        Assert.That((await StagedAsync(it, batch)).IsTombstone, Is.True);
        await it.CommitAsync(batch);
        Assert.That(await it.ReadAsync(it.Key), Is.Null);
    }

    /// <summary>The other keys of the batch are staged as they are, also a delete of a key that shows nothing.</summary>
    [Test]
    public async Task A_batchs_delete_of_a_key_that_shows_nothing_can_be_undone_by_any_change([ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = ReplicatedSetLeaf();
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        await StageDeleteInBatchAsync(it, batch, others: it.Neighbour);
        await it.CommitAsync(batch);
        Assert.That(await it.ReadAsync(it.Neighbour), Is.Zero, "precondition: the batch's other delete took something away");
        await it.WriteAsync(it.Key, 4);

        await HoldsAsync(it, 4, how);
    }
}
