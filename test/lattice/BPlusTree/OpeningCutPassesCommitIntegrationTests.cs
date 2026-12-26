using System.Collections.Concurrent;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A leaf that opens with a long backlog moves each log partition to its consistent cut before it reads
/// anything. A cut leaves the commit records of atomic batches out of its bounds, because no
/// advance passes one while its prepare is pending. The opening leaf has not read its prepares yet,
/// so it passes the partition its commits are in only where it passes every other one (#7005).
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class OpeningCutPassesCommitIntegrationTests
{
    private const int Partitions = 2;
    private TestCluster _cluster = null!;

    /// <summary>What the registry still knows of the batch when the leaf opens.</summary>
    public enum Decision
    {
        /// <summary>The default: the batch ended less than a minute ago.</summary>
        Kept,

        /// <summary>Its time is over, and a later batch has dropped it.</summary>
        Expired,

        /// <summary>It is dropped as the batch ends.</summary>
        Dropped,
    }

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [TearDown]
    public void TearDown() => RefusingStorage.RefuseSnapshots = false;

    [Test]
    public async Task A_committed_batch_survives_a_leaf_that_opens_with_a_long_backlog(
        [Values] Decision decision, [Values] bool longBacklog)
    {
        var scene = await OpenSceneAsync($"{decision}-{longBacklog}");
        await scene.Tree.SetManyAtomicAsync([.. scene.Keys.Select(k => KeyValuePair.Create(k, Bytes("new")))]);
        Assert.That(await ReadAsync(scene.Tree, scene.Keys), Is.All.EqualTo("new"), "precondition: the batch is acknowledged and visible");

        if (decision == Decision.Expired)
        {
            await Task.Delay(1500);
            await CommitOtherBatchesAsync(scene);
        }

        if (longBacklog)
        {
            await AppendBacklogAsync(scene);
        }

        await ReopenAsync(scene);
        Assert.That(await ReadAsync(scene.Tree, scene.Keys), Is.All.EqualTo("new"));
    }

    [Test]
    public async Task A_batch_whose_prepares_the_row_already_holds_survives_a_leaf_that_opens_with_a_long_backlog()
    {
        // The prepares lie below every partition's start, so no partition holds an unread one.
        // Only the row says that the unread commit matters.
        var scene = await OpenSceneAsync("stored-prepares");
        var shard = _cluster.Client.GetGrain<IShardRootGrain>($"{scene.Id}/0");
        var txid = Guid.NewGuid();
        var registry = TxRegistryRouting.GetRegistry(_cluster.Client, scene.Id, txid);
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            await registry.RegisterParticipantsAsync(txid, [0]);
            LatticeTransactionContext.Set(txid);
            using (LatticePreparedContext.BeginScope())
            {
                foreach (var key in scene.Keys)
                    await shard.SetAsync(key, Bytes("new"));
            }

            LatticeTransactionContext.Set(Guid.Empty);
        }

        RefusingStorage.RefuseSnapshots = false;
        await ReopenAsync(scene);
        Assert.That(await ReadAsync(scene.Tree, scene.Keys), Is.All.EqualTo("old"), "precondition: the batch is undecided");
        await scene.Leaf.CaptureSnapshotAsync();
        RefusingStorage.RefuseSnapshots = true;

        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            await registry.MarkCommittedAsync(txid);
            await shard.AppendTxTerminalAsync(txid, committed: true);
            await registry.ForgetAsync(txid);
            Assert.That(await registry.GetStatusForSettlementAsync(txid), Is.EqualTo(TxStatus.InFlight), "precondition: only the log knows the commit");
        }

        Assert.That(await ReadAsync(scene.Tree, scene.Keys), Is.All.EqualTo("new"), "precondition: the batch is visible");
        await AppendBacklogAsync(scene);
        await ReopenAsync(scene, () => Assert.That(
            RefusingStorage.StoredPrepares.GetValueOrDefault(scene.LeafId), Is.EqualTo(scene.Keys.Length), "precondition: the row holds the prepares"));
        Assert.That(await ReadAsync(scene.Tree, scene.Keys), Is.All.EqualTo("new"));
    }

    [TestCase(0)]
    [TestCase(1)]
    public async Task A_range_delete_survives_a_leaf_that_opens_with_a_long_backlog(int partition)
    {
        // A range delete is deferred as a commit is, but the cut's bounds name it, and so do the
        // close heads its fence leaves. Either alone holds the leaf.
        var scene = await OpenSceneAsync($"range-{partition}", partition);
        foreach (var key in scene.Keys)
            await scene.Tree.DeleteRangeAsync(key, key + "\0");
        Assert.That(await ReadAsync(scene.Tree, scene.Keys), Is.All.EqualTo("absent"), "precondition: the keys are deleted");
        await AppendBacklogAsync(scene);

        await ReopenAsync(scene);

        Assert.That(await ReadAsync(scene.Tree, scene.Keys), Is.All.EqualTo("absent"));
    }

    [Test]
    public async Task A_leaf_with_nothing_unread_still_opens_without_reading_the_log()
    {
        // What #6170 won: other shards' batches in the partition of its own commits do not matter.
        var scene = await OpenSceneAsync("idle");
        await CommitOtherBatchesAsync(scene);
        await AppendBacklogAsync(scene);

        var reads = await CountReadsAsync(scene, () => ReopenAsync(scene));

        Assert.That(reads, Is.EqualTo(new[] { 0, 0 }));
    }

    [Test]
    public async Task A_leaf_with_unread_writes_but_no_prepare_does_not_read_the_partition_of_its_commits()
    {
        var scene = await OpenSceneAsync("unread");
        await scene.Tree.SetManyAsync([.. scene.Keys.Select(k => KeyValuePair.Create(k, Bytes("new")))]);
        await CommitOtherBatchesAsync(scene);
        await AppendBacklogAsync(scene);

        var reads = await CountReadsAsync(scene, () => ReopenAsync(scene));

        Assert.Multiple(async () =>
        {
            Assert.That(reads[0], Is.Zero, "the partition of its commits was read");
            Assert.That(reads[1], Is.Positive, "precondition: its writes were read");
            Assert.That(await ReadAsync(scene.Tree, scene.Keys), Is.All.EqualTo("new"));
        });
    }

    private sealed record Scene(string Id, ILattice Tree, string[] Keys, string[] Others, GrainId LeafId, IBPlusLeafGrain Leaf);

    /// <summary>
    /// A tree whose shard 0 has one leaf with a stored snapshot and two keys logged in
    /// <paramref name="partition"/>. Shard 0 commits to partition 0. Later snapshots are refused,
    /// as when the silo is lost or a save fails.
    /// </summary>
    private async Task<Scene> OpenSceneAsync(string id, int partition = 1)
    {
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 4, MaxLeafKeys = 4096 });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        var candidates = Enumerable.Range(0, 20_000).Select(i => $"k-{i:D5}").ToArray();
        var keys = candidates.Where(k => map.Resolve(k) == 0 && WalPartitionHash.Compute(k, Partitions) == partition).Take(2).ToArray();

        // Shard 2 commits to partition 0 as well.
        var others = candidates.Where(k => map.Resolve(k) == 2).ToArray();
        await tree.SetManyAsync([.. keys.Select(k => KeyValuePair.Create(k, Bytes("old")))]);
        await tree.SetManyAsync([.. others[..20].Select(k => KeyValuePair.Create(k, Bytes("seed")))]);

        var leafId = (await _cluster.Client.GetGrain<IShardRootGrain>($"{id}/0").GetLeftmostLeafIdAsync())!.Value;
        var leaf = _cluster.Client.GetGrain<IBPlusLeafGrain>(leafId);
        await leaf.SetCheckpointOffsetHintsAsync([await HeadAsync(id, 0) - 1, await HeadAsync(id, 1) - 1]);
        await leaf.CaptureSnapshotAsync();
        RefusingStorage.RefuseSnapshots = true;
        return new Scene(id, tree, keys, others, leafId, leaf);
    }

    private static async Task CommitOtherBatchesAsync(Scene scene)
    {
        for (var i = 0; i < 40; i++)
            await scene.Tree.SetManyAtomicAsync([KeyValuePair.Create(scene.Others[i], Bytes("later"))]);
    }

    private static async Task AppendBacklogAsync(Scene scene)
    {
        for (var i = 100; i < 3100; i += 100)
            await scene.Tree.SetManyAsync([.. scene.Others[i..(i + 100)].Select(k => KeyValuePair.Create(k, Bytes("other")))]);
    }

    private static async Task ReopenAsync(Scene scene, Action? whileClosed = null)
    {
        await scene.Leaf.ForceDeactivateAsync();
        await Task.Delay(500);
        whileClosed?.Invoke();
        await scene.Leaf.CountAsync();
    }

    private static async Task<int[]> CountReadsAsync(Scene scene, Func<Task> action)
    {
        LogReads.ByPartition.Clear();
        await action();
        return [.. Enumerable.Range(0, Partitions).Select(p => LogReads.ByPartition.GetValueOrDefault($"{scene.Id}/{p}"))];
    }

    private Task<long> HeadAsync(string id, int partition) =>
        _cluster.Client.GetGrain<ILeafReplayCoordinatorGrain>($"{id}/{partition}").GetHeadOffsetAsync(CancellationToken.None);

    private static byte[] Bytes(string value) => Encoding.UTF8.GetBytes(value);

    private static async Task<string[]> ReadAsync(ILattice tree, string[] keys)
    {
        var values = new List<string>();
        foreach (var key in keys)
            values.Add(await tree.GetAsync(key) is { } value ? Encoding.UTF8.GetString(value) : "absent");
        return [.. values];
    }

    private sealed class RefusingStorage : IGrainStorage
    {
        private readonly EnumerableMemoryGrainStorage _inner = new();

        public static volatile bool RefuseSnapshots;

        /// <summary>How many prepares each leaf's stored row holds.</summary>
        public static readonly ConcurrentDictionary<GrainId, int> StoredPrepares = new();

        public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
            _inner.ReadStateAsync(stateName, grainId, grainState);

        public async Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            if (RefuseSnapshots && stateName == "leaf-snapshot")
                throw new InvalidOperationException("The row is too large.");

            await _inner.WriteStateAsync(stateName, grainId, grainState);
            if (grainState.State is LeafNodeState leaf)
                StoredPrepares[grainId] = leaf.UnresolvedReplayWork?.Count(w => w.Mutation.IsPrepared) ?? 0;
        }

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
            _inner.ClearStateAsync(stateName, grainId, grainState);
    }

    /// <summary>Counts the reads of log records that opening leaves make, by partition.</summary>
    private sealed class LogReads : IIncomingGrainCallFilter
    {
        public static readonly ConcurrentDictionary<string, int> ByPartition = new();

        public Task Invoke(IIncomingGrainCallContext context)
        {
            if (context.Grain is ILeafReplayCoordinatorGrain or IWalShardGrain
                && context.ImplementationMethod.Name.StartsWith("Read", StringComparison.Ordinal)
                && context.ImplementationMethod.Name != nameof(IWalShardGrain.ReadLeafReportAsync))
            {
                ByPartition.AddOrUpdate(context.TargetId.Key.ToString()!, 1, (_, n) => n + 1);
            }

            return context.Invoke();
        }
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.Services.AddKeyedSingleton<IGrainStorage>(name, (_, _) => new RefusingStorage()));
            siloBuilder.AddWalCursorRegistry();
            siloBuilder.ConfigureLattice(Common);
            foreach (var longBacklog in new[] { true, false })
            {
                siloBuilder.ConfigureLattice($"{Decision.Expired}-{longBacklog}", o => { Common(o); o.TxDecisionRetention = TimeSpan.FromSeconds(1); });
                siloBuilder.ConfigureLattice($"{Decision.Dropped}-{longBacklog}", o => { Common(o); o.TxDecisionRetention = TimeSpan.Zero; });
            }

            siloBuilder.ConfigureLattice("stored-prepares", o => { Common(o); o.TxDecisionRetention = TimeSpan.Zero; });
            siloBuilder.AddIncomingGrainCallFilter<LogReads>();
            siloBuilder.UseInMemoryReminderService();
        }

        private static void Common(LatticeOptions options)
        {
            options.WalPartitions = Partitions;
            options.DigestCoalescingWindowMs = 0;
            options.MaterialiserCheckpointInterval = TimeSpan.Zero;
            options.WalGcInterval = TimeSpan.Zero;
            options.LeafSnapshotMaxCoverageLagSeconds = 0;
        }
    }
}
