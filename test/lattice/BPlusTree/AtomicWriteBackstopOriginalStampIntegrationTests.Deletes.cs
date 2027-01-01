using System.Text;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree;

public sealed partial class AtomicWriteBackstopOriginalStampIntegrationTests
{
    /// <summary>
    /// Issue #6990. The leaf that holds a prepared delete divides before the commit, so the key
    /// belongs to a leaf that holds no prepare. The delete must reach it however the commit
    /// comes, whether or not the first leaf restarts before it, and outlast a restart of the owner.
    /// </summary>
    [Test]
    public async Task An_atomic_delete_survives_a_division_of_its_leaf_before_the_commit([Values] CommitDelivery delivery, [Values] bool restartFirstLeaf)
    {
        const string Origin = "cluster-remote";
        var (tree, router, shard) = await CreateTreeAsync("backstop-delete-division", maxLeafKeys: 4);
        await router.SetAsync("m", Encoding.UTF8.GetBytes("old"));
        await router.SetAsync("z", Encoding.UTF8.GetBytes("old"));
        var apply = _cluster.GrainFactory.GetGrain<IReplicationApplyGrain>(tree);
        var stamp = new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.AddSeconds(1).Ticks };
        var tx = Guid.NewGuid();
        var firstLeaf = (await shard.GetLeafIdForKeyAsync("m"))!.Value;
        Task? write = null;
        if (delivery == CommitDelivery.ByReceiver)
        {
            await apply.ApplyPreparedDeleteAsync("m", stamp, Origin, sourceVectorClock: null, tx, atomicBatchSize: 1, atomicBatchIndex: 0);
        }
        else
        {
            write = await StartHeldDeleteAsync(router, "z", "saga", "m", async () => tx = await PreparedTransactionAsync(shard));
        }

        try
        {
            await DivideBelowAsync(router, shard, "m");
            if (restartFirstLeaf)
                await RestartAsync(firstLeaf);
            if (delivery == CommitDelivery.WithoutValues)
                await shard.AppendTxTerminalAsync(tx, committed: true, committedValues: null).WaitAsync(TimeSpan.FromSeconds(60));
            else if (delivery == CommitDelivery.ByReceiver)
                await apply.ApplyTxTerminalAsync(tx, committed: true, shardIndex: 0, stamp with { WallClockTicks = stamp.WallClockTicks + 1 }, Origin)
                    .WaitAsync(TimeSpan.FromSeconds(60));
            if (delivery == CommitDelivery.WithoutValues)
                Assert.That(await router.GetAsync("m"), Is.Null, "after the commit without values");
        }
        finally
        {
            CoordinatorHold.Release();
        }

        if (write is not null)
            await write.WaitAsync(TimeSpan.FromSeconds(60));
        await AssertDeletedAsync(router, "m", "after the commit");
        await RestartAsync((await shard.GetLeafIdForKeyAsync("m"))!.Value);
        await AssertDeletedAsync(router, "m", "after the owner restarted");
        Assert.That(await ReadAsync(router, "z"), Is.EqualTo(delivery == CommitDelivery.ByReceiver ? "old" : "saga"));
    }

    /// <summary>A batch may write an empty value, which looks like the placeholder of a delete.</summary>
    [Test]
    public async Task An_empty_value_of_an_atomic_batch_survives_a_division_of_its_leaf_before_the_commit()
    {
        var (_, router, shard) = await CreateTreeAsync("backstop-empty-division", maxLeafKeys: 4);
        await router.SetAsync("m", Encoding.UTF8.GetBytes("old"));
        await router.SetAsync("z", Encoding.UTF8.GetBytes("old"));
        var write = await StartHeldDeleteAsync(router, "m", "", "z");
        try
        {
            await DivideBelowAsync(router, shard, "m");
        }
        finally
        {
            CoordinatorHold.Release();
        }

        await write.WaitAsync(TimeSpan.FromSeconds(60));

        Assert.That(await router.GetAsync("m"), Is.Empty);
        await AssertDeletedAsync(router, "z", "after the commit");
    }

    /// <summary>
    /// A leaf of a merge's receiving shard restarts while the merge runs. The batch commits once the
    /// shard owns the key.
    /// </summary>
    /// <param name="losesThePrepare">
    /// Whether the leaf has lost the prepare it was given. It keeps it by the merge's note on the map, and a registry of
    /// v10.6.0 takes no such note.
    /// </param>
    [Test]
    public async Task An_atomic_delete_survives_a_restart_of_the_receiving_leaf_during_a_merge_of_two_shards([Values] bool losesThePrepare)
    {
        var (tree, router, _) = await CreateTreeAsync(SlowFoldPrefix, maxLeafKeys: 4, shardCount: 2);
        for (var i = 0; i < 160; i++)
            await router.SetAsync($"k-{i:D3}", Encoding.UTF8.GetBytes("old"));
        var map = (await router.GetRoutingAsync(forceRefresh: true)).Map;
        var donated = Enumerable.Range(0, 160).Select(i => $"k-{i:D3}").Where(k => map.Resolve(k) == 1).ToArray();
        var (deleted, written) = (donated[^1], donated[^2]);
        HasWaitedForBatches.In(tree);
        var fold = _cluster.GrainFactory.GetGrain<ITreeShardConsolidationGrain>($"{tree}/1");
        var survivor = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{tree}/0");
        s_registryTakesNoMergeNotes = losesThePrepare;
        DecisionHold.Arm();
        var write = router.SetManyAtomicAsync([new(written, Encoding.UTF8.GetBytes("saga"))], [deleted], Guid.NewGuid().ToString("N"));
        try
        {
            var reached = await Task.WhenAny(DecisionHold.Reached, write, Task.Delay(TimeSpan.FromSeconds(30)));
            Assert.That(reached, Is.SameAs(DecisionHold.Reached), "PRECONDITION: the batch is prepared and undecided");
            await fold.StartAsync(0).WaitAsync(TimeSpan.FromSeconds(60));
            var leaf = (await survivor.GetLeafIdForKeyAsync(deleted))!.Value;
            Assert.That(await HoldsPrepareAsync(leaf, deleted), Is.True, "PRECONDITION: the merge brought the prepare");
            await RestartAsync(leaf);
            Assert.That(await HoldsPrepareAsync(leaf, deleted), Is.EqualTo(!losesThePrepare), "PRECONDITION: whether the restarted leaf has it");
            for (var pass = 0; pass < 300 && !await fold.IsIdleAsync(); pass++)
                await fold.RunConsolidationPassAsync();
            Assert.That((await router.GetRoutingAsync(forceRefresh: true)).Map.Resolve(deleted), Is.Zero, "PRECONDITION: the merge finished");
        }
        finally
        {
            DecisionHold.Release();
        }

        await write.WaitAsync(TimeSpan.FromSeconds(60));

        await AssertDeletedAsync(router, deleted, "after the commit");
        Assert.That(await ReadAsync(router, written), Is.EqualTo("saga"));
    }

    /// <summary>Whether a merge's note is refused as by a registry of v10.6.0.</summary>
    private static volatile bool s_registryTakesNoMergeNotes;

    private async Task<bool> HoldsPrepareAsync(Orleans.Runtime.GrainId leaf, string key) =>
        (await _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(leaf).GetPendingMutationsForSlotsAsync([0], 1)).Any(p => p.Key == key);

    /// <summary>Starts a batch that sets one key and deletes another, and holds its commit.</summary>
    private static Task<Task> StartHeldDeleteAsync(ILattice router, string key, string value, string deleted, Func<Task>? beforeDecision = null) =>
        StartHeldAsync(() => router.SetManyAtomicAsync([new(key, Encoding.UTF8.GetBytes(value))], [deleted], Guid.NewGuid().ToString("N")), beforeDecision);

    private static async Task DivideBelowAsync(ILattice router, IShardRootGrain shard, string key)
    {
        var donor = (await shard.GetLeafIdForKeyAsync(key))!.Value;
        for (var i = 0; i < 12; i++)
            await router.SetAsync($"a-{i:D2}", Encoding.UTF8.GetBytes("filler")).WaitAsync(TimeSpan.FromSeconds(30));
        Assert.That((await shard.GetLeafIdForKeyAsync(key))!.Value, Is.Not.EqualTo(donor), "PRECONDITION: the division moved the key");
    }

    private static async Task AssertDeletedAsync(ILattice router, string key, string when)
    {
        var read = await router.GetAsync(key);
        var scan = await ScanAsync(router);
        Assert.Multiple(() =>
        {
            Assert.That(read, Is.Null, $"read by key, {when}");
            Assert.That(scan.Keys, Does.Not.Contain(key), $"in a scan, {when}");
        });
    }

    private static async Task<Dictionary<string, string>> ScanAsync(ILattice router)
    {
        var rows = new Dictionary<string, string>();
        await foreach (var entry in router.ScanEntriesAsync())
            rows[entry.Key] = Encoding.UTF8.GetString(entry.Value);
        return rows;
    }
}
