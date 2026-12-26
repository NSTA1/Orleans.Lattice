using System.Collections.Concurrent;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.Runtime;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A shard splits while a trim pass runs that has read its pins before (issue #7008). The
/// first leaf of the new shard has no donor, so the pass knows nothing below it.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class TrimDuringShardSplitIntegrationTests
{
    private const int Partitions = 2;
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(40);
    private static GatedLog s_log = new();
    private TestCluster _cluster = null!;

    [SetUp]
    public async Task SetUp()
    {
        s_log = new GatedLog();
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [TearDown]
    public async Task TearDown()
    {
        s_log.Release();
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [Test]
    public async Task No_trim_passes_a_pin_that_is_stored_while_it_runs([Values] bool withBatch)
    {
        var treeId = $"trim-split-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(treeId, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 8, WalPartitions = Partitions });
        var tree = _cluster.Client.GetGrain<ILattice>(treeId);
        var expected = new Dictionary<string, string>();
        for (var i = 0; i < 160; i++)
        {
            var key = $"key-{i % 80:D3}";
            expected[key] = $"value-{i}";
            await tree.SetAsync(key, Encoding.UTF8.GetBytes(expected[key]));
        }

        var batch = withBatch ? Guid.NewGuid() : Guid.Empty;
        var batchKeys = Enumerable.Range(0, 12).Select(i => $"key-{i * 6:D3}").ToArray();
        if (withBatch)
        {
            await PrepareAsync(treeId, batch, batchKeys);
        }

        await UntilTrimmableAsync(treeId);
        var gc = Services.GetRequiredService<ILatticeWalGc>();
        s_log.Arm(treeId);
        var pass = Task.Run(() => gc.RunOnceAsync(treeId));
        await s_log.Reached.WaitAsync(Limit);

        var known = await PinsAsync(treeId);
        var split = _cluster.Client.GetGrain<ITreeShardSplitGrain>($"{treeId}/0");
        var splitting = Task.Run(async () =>
        {
            await split.SplitAsync(sourceShardIndex: 0);
            await split.RunSplitPassAsync();
        });

        // The new shard's first leaf has bound itself and has no position yet. It may get one soon after,
        // so this looks at the pins as they are stored, not at those that are stored now.
        await TestPoll.UntilAsync(
            () => PinsAsBorn.Of(treeId).Any(c => !known.ContainsKey(c)),
            "a leaf without a position to be born during the pass (precondition)", Limit);
        var storedMeanwhile = PinsAsBorn.Of(treeId).Where(c => !known.ContainsKey(c)).ToList();

        // A leaf may store a position before the pass asks, and the pass may then trim up to
        // it. Positions only rise, so those at the moment of the trim are the ones to compare.
        var passed = new List<string>();
        s_log.BeforeTrim = async (partition, through) =>
        {
            var now = await PinsAsync(treeId);
            foreach (var consumer in storedMeanwhile.Where(c => Partition(c) == partition))
            {
                // A pin that is gone from the list has been released and holds nothing.
                if (now.TryGetValue(consumer, out var position) && position < through)
                {
                    passed.Add($"partition {partition} was trimmed to {through}, past a stored pin at {position}");
                }
            }
        };
        s_log.Release();
        var report = await pass.WaitAsync(Limit);
        s_log.BeforeTrim = null;
        TestContext.Out.WriteLine($"trimmed {report.EntriesTrimmed}; new pins in partitions {string.Join(", ", storedMeanwhile.Select(Partition))}");

        Assert.That(passed, Is.Empty);
        await splitting.WaitAsync(Limit);
        Assert.That(await split.IsIdleAsync(), Is.True, "precondition: the shard is split");
        await UntilTrimmableAsync(treeId);
        await TestPoll.UntilAsync(
            async () => report.EntriesTrimmed + (await gc.RunOnceAsync(treeId)).EntriesTrimmed > 0, "a later pass to get through", Limit);
        await ReopenAsync(tree);
        if (withBatch)
        {
            foreach (var key in batchKeys)
            {
                expected[key] = "batch";
            }

            // The end goes to the old shard only, so a leaf of the new shard learns it from the log when it
            // opens. That is why the leaves have to be seen closed: one that is still open shows the old value.
            await _cluster.Client.GetGrain<IShardRootGrain>($"{treeId}/0").AppendTxTerminalAsync(batch, committed: true);
            await ReopenAsync(tree);
        }

        foreach (var (key, value) in expected)
        {
            Assert.That(await tree.GetAsync(key) is { } read ? Encoding.UTF8.GetString(read) : "absent", Is.EqualTo(value), key);
        }
    }

    private IServiceProvider Services => ((InProcessSiloHandle)_cluster.Primary!).SiloHost.Services;

    private static int Partition(string consumerId) => int.Parse(consumerId.AsSpan(consumerId.LastIndexOf('_') + 1), provider: null);

    private async Task ReopenAsync(ILattice tree)
    {
        var treeId = tree.GetPrimaryKeyString();
        foreach (var shard in (await tree.GetRoutingAsync(forceRefresh: true)).Map.GetPhysicalShardIndices())
        {
            await _cluster.Client.GetGrain<IShardRootGrain>($"{treeId}/{shard}").ReopenLeavesAsync(_cluster.GrainFactory);
        }
    }

    /// <summary>Every pin's position; <c>-1</c> for one that holds its whole partition.</summary>
    private async Task<Dictionary<string, long>> PinsAsync(string treeId)
    {
        var pins = new Dictionary<string, long>();
        foreach (var key in WalMaterialiserPinRouting.EnumerateReadKeys(treeId, LatticeOptions.DefaultWalMaterialiserPinShards))
        {
            var grain = Services.GetRequiredService<IGrainFactory>().GetGrain<IWalMaterialiserPinGrain>(key);
            var positions = await grain.GetPinOffsetsAsync();
            var frontiers = await grain.GetPinsAsync();
            foreach (var (consumer, position) in positions)
            {
                if (position >= 0 || frontiers[consumer] <= HybridLogicalClock.Zero)
                {
                    pins[consumer] = position;
                }
            }
        }

        return pins;
    }

    /// <summary>No leaf holds a whole partition any more, so a pass has something to delete.</summary>
    private Task UntilTrimmableAsync(string treeId) => TestPoll.UntilAsync(
        async () => await PinsAsync(treeId) is { Count: > 0 } pins && pins.Values.All(static p => p >= 1),
        "every leaf to have a position (precondition)", Limit, TimeSpan.FromMilliseconds(200));

    private async Task PrepareAsync(string treeId, Guid batch, string[] keys)
    {
        using (LatticePreparedContext.BeginScope())
        {
            LatticeTransactionContext.Set(batch);
            try
            {
                await _cluster.Client.GetGrain<IShardRootGrain>($"{treeId}/0")
                    .SetManyAsync([.. keys.Select(k => new KeyValuePair<string, byte[]>(k, Encoding.UTF8.GetBytes("batch")))]);
            }
            finally
            {
                LatticeTransactionContext.Set(Guid.Empty);
            }
        }
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.Services.AddSingleton<IWalStorageProvider>(s_log);
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.AddWalCursorRegistry();
            siloBuilder.AddLatticeWalGc();
            siloBuilder.ConfigureLattice(o =>
            {
                o.LeafSnapshotMaxCoverageLagSeconds = 1;
                o.MaterialiserCheckpointInterval = TimeSpan.Zero;
                o.WalGcInterval = TimeSpan.Zero;
            });
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddIncomingGrainCallFilter<PinsAsBorn>();
        }
    }

    /// <summary>Every pin that was stored for a leaf that had no position yet.</summary>
    private sealed class PinsAsBorn : IIncomingGrainCallFilter
    {
        private static readonly ConcurrentDictionary<string, bool> Born = new();

        internal static IEnumerable<string> Of(string treeId) => Born.Keys.Where(c => c.Contains(treeId, StringComparison.Ordinal));

        public async Task Invoke(IIncomingGrainCallContext context)
        {
            await context.Invoke();
            if (context.InterfaceMethod.DeclaringType != typeof(IWalMaterialiserPinGrain) || context.Request.GetArgumentCount() == 0
                || context.Request.GetArgument(0) is not IReadOnlyList<MaterialiserPinReport> reports)
            {
                return;
            }

            foreach (var report in reports.Where(static r => r.CheckpointOffset < 0 && r.Frontier <= HybridLogicalClock.Zero))
            {
                Born[report.ConsumerId] = true;
            }
        }
    }

    /// <summary>An in-memory log that holds the first page a trim pass reads of one tree.</summary>
    private sealed class GatedLog : IWalStorageProvider
    {
        private readonly IWalStorageProvider _inner = new InMemoryWalStorageProvider();
        private readonly TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private string? _tree;

        public Task Reached => _reached.Task;

        /// <summary>Called with the partition and the offset of every trim, before it happens.</summary>
        public Func<int, long, Task>? BeforeTrim { get; set; }

        public void Arm(string tree) => Volatile.Write(ref _tree, tree);

        public void Release() => _release.TrySetResult();

        public async IAsyncEnumerable<WalEntry> ReadAsync(
            string treeId, int shardIndex, long fromOffsetExclusive, int maxEntries,
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
        {
            // Only the trim pass reads from the start through this member while the gate is armed.
            if (fromOffsetExclusive == -1 && Interlocked.CompareExchange(ref _tree, null, treeId) == treeId)
            {
                _reached.TrySetResult();
                await _release.Task;
            }

            await foreach (var entry in _inner.ReadAsync(treeId, shardIndex, fromOffsetExclusive, maxEntries, cancellationToken))
            {
                yield return entry;
            }
        }

        public Task AppendBatchAsync(string treeId, int shardIndex, IReadOnlyList<WalEntry> entries, CancellationToken cancellationToken) =>
            _inner.AppendBatchAsync(treeId, shardIndex, entries, cancellationToken);

        public Task<long> GetHighestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken) =>
            _inner.GetHighestOffsetAsync(treeId, shardIndex, cancellationToken);

        public Task<long> GetLowestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken) =>
            _inner.GetLowestOffsetAsync(treeId, shardIndex, cancellationToken);

        public async Task TrimAsync(string treeId, int shardIndex, long throughOffsetInclusive, CancellationToken cancellationToken)
        {
            if (BeforeTrim is { } look)
            {
                await look(shardIndex, throughOffsetInclusive);
            }

            await _inner.TrimAsync(treeId, shardIndex, throughOffsetInclusive, cancellationToken);
        }

        public Task<long?> GetTrimWatermarkAsync(string treeId, int shardIndex, CancellationToken cancellationToken) =>
            _inner.GetTrimWatermarkAsync(treeId, shardIndex, cancellationToken);
    }
}
