using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A key that an atomic batch deletes while its shard is giving it to another one is a delete on both shards.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class BatchDeleteBesideAShardMoveIntegrationTests
{
    private const int Shards = 4;
    private ConsolidationSlowPumpClusterFixture _fixture = null!;
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        _fixture = new ConsolidationSlowPumpClusterFixture();
        await _fixture.InitializeAsync();
        _cluster = _fixture.Cluster;
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown() => await _fixture.DisposeAsync();

    /// <summary>A shard of v10.6.0 passes a batch's delete on as a write of an empty value. The names of the deleted keys come with it.</summary>
    [Test]
    public async Task A_batchs_delete_that_arrives_as_a_write_is_staged_as_a_delete()
    {
        var treeId = $"batch-delete-{Guid.NewGuid():N}";
        await (await _fixture.CreateTreeAsync(treeId)).SetAsync("k", [1]);
        var map = await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(treeId)
            ?? ShardMap.CreateDefault(LatticeConstants.DefaultVirtualShardCount, Shards);
        var shard = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/{map.Resolve("k")}");
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        LatticeTransactionContext.Set(Guid.NewGuid());
        try
        {
            using var prepared = LatticePreparedContext.BeginScope();
            using var batch = LatticeAtomicBatchContext.With((1, 0), null, null, new HashSet<string> { "k" });
            await shard.SetAsync("k", []);
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }

        var leaf = _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>((await shard.GetLeafIdForKeyAsync("k"))!.Value);
        Assert.That((await leaf.GetPendingMutationsForSlotsAsync([0], 1)).Single().IsTombstone, Is.True);
    }

    [Test]
    public async Task Deleted_key_is_a_delete_on_both_shards([Values("merge", "merge back", "split")] string move)
    {
        var treeId = $"batch-delete-{Guid.NewGuid():N}";
        var tree = await _fixture.CreateTreeAsync(treeId);
        await tree.SetManyAsync(Enumerable.Range(0, 120).Select(i => KeyValuePair.Create($"k-{i:D4}", new byte[] { 1 })).ToList());
        var (from, to) = move == "merge" ? (2, 3) : (3, Shards);
        ITreeShardSplitGrain? split = null;
        if (move is "split" or "merge back")
        {
            split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{treeId}/{from}");
            await split.SplitAsync(from);
        }

        if (move == "merge back")
        {
            await split!.RunSplitPassAsync();
            (from, to) = (to, from);
        }

        if (move != "split")
            await _cluster.GrainFactory.GetGrain<ITreeShardConsolidationGrain>($"{treeId}/{from}").StartAsync(to);

        var (deleted, kept) = ("", "");
        (deleted, kept) = await TwoMovingKeysAsync();

        await tree.SetManyAtomicAsync([new(kept, [2])], [deleted], Guid.NewGuid().ToString("N"));

        var read = await tree.GetAsync(deleted);
        var rows = $"{await RowAsync(from)}, {await RowAsync(to)}";
        if (split is not null && move == "split")
        {
            await split.RunSplitPassAsync();
        }
        else
        {
            var fold = _cluster.GrainFactory.GetGrain<ITreeShardConsolidationGrain>($"{treeId}/{from}");
            for (var i = 0; i < 256 && !await fold.IsIdleAsync(); i++)
                await fold.RunConsolidationPassAsync();
        }

        var after = await tree.GetAsync(deleted);
        var text = $"read {Say(read)}; rows {rows}; read after the move {Say(after)}";
        TestContext.Out.WriteLine(text);
        Assert.That(text, Is.EqualTo("read absent; rows delete, delete; read after the move absent"));

        static string Say(byte[]? value) => value is null ? "absent" : $"{value.Length} bytes";

        async Task<(string Deleted, string Kept)> TwoMovingKeysAsync()
        {
            var map = await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(treeId)
                ?? ShardMap.CreateDefault(LatticeConstants.DefaultVirtualShardCount, Shards);
            using var origin = LatticeAccessGateContext.EnterSystemOrigin();
            var source = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/{from}");
            var owned = Enumerable.Range(0, 120).Select(i => $"k-{i:D4}").Where(k => map.Resolve(k) == from).ToList();
            var report = await source.GetSplitForwardTargetsAsync();
            Assert.That(report, Does.Contain(to), "precondition: the move is open");
            if (move != "split")
                return (owned[^1], owned[^2]);

            // A split moves a part of the slots only.
            var moving = new List<string>();
            foreach (var key in owned)
            {
                await tree.SetAsync(key, [3]);
                if (await RowAsync(to, key) != "none")
                    moving.Add(key);
            }

            return (moving[^1], moving[^2]);
        }

        async Task<string> RowAsync(int shard, string? key = null)
        {
            key ??= deleted;
            using var origin = LatticeAccessGateContext.EnterSystemOrigin();
            var root = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/{shard}");
            if (await root.GetLeafIdForKeyAsync(key) is not { } leaf)
                return "none";
            return await _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(leaf).GetRawEntryAsync(key) is not { } row ? "none"
                : row.IsTombstone ? "delete" : $"{row.Value?.Length} bytes";
        }
    }
}
