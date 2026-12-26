using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// The log acknowledges each flush on its own, but shows a reader only the offsets below the
/// oldest flush still in flight. A leaf that restarted then replayed up to that flush and opened
/// for reads, although its own acknowledged write lay above it (issue #6979). A write behind a flush in
/// flight is acknowledged above it when it fills a flush of its own, or when fewer than
/// <see cref="LatticeOptions.WalAppendCoalescingInFlightThreshold"/> are in flight. With
/// <see cref="LatticeOptions.WalMaxPendingBatches"/> at 1 it always waits.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed partial class LeafRestartBelowInFlightAppendIntegrationTests
{
    private const string Original = "original";
    private const string Fresh = "fresh";
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(20);

    private TestCluster _cluster = null!;

    /// <summary>How the acknowledged write above the held flush is made.</summary>
    public enum Write
    {
        /// <summary>Two single writes.</summary>
        TwoWrites,

        /// <summary>One batch that fills a flush.</summary>
        FullFlush,
    }

    /// <summary>What decides whether a write may pass a flush in flight.</summary>
    public enum Limit
    {
        /// <summary>v10.6.0's default: fewer than four flushes in flight.</summary>
        FourInFlight,

        /// <summary>Only a full flush passes: the default since #6896.</summary>
        FullOnly,

        /// <summary>One flush at a time.</summary>
        OneFlush,
    }

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(1);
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
    public void TearDown() => HoldingWal.Release();

    [Test]
    public async Task An_acknowledged_write_survives_a_leaf_restart_while_an_earlier_append_is_in_flight(
        [Values] Write write, [Values] Limit limit, [Values] bool restart)
    {
        var id = $"{write}-{limit}-{restart}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 2 });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        var keys = Enumerable.Range(0, 1000).Select(i => $"k-{i:D4}").ToArray();
        var held = keys.First(key => map.Resolve(key) == 1);
        var own = keys.Where(key => map.Resolve(key) == 0).Take(write == Write.TwoWrites ? 3 : LatticeOptions.DefaultWalMaxBatchEntries + 1).ToArray();

        // Both leaves are up, and shard 0's leaf has a row in the log below the held append.
        await tree.SetAsync(own[^1], Encoding.UTF8.GetBytes(Original));
        await tree.SetAsync(held, Encoding.UTF8.GetBytes(Original));

        var reached = HoldingWal.Hold(id, held);
        var pending = tree.SetAsync(held, Encoding.UTF8.GetBytes(Fresh));
        await reached.WaitAsync(Patience);

        var acknowledged = own[..^1];
        var writes = write == Write.TwoWrites
            ? Task.WhenAll(acknowledged.Select(key => tree.SetAsync(key, Encoding.UTF8.GetBytes(Original))))
            : tree.SetManyAsync([.. acknowledged.Select(key => KeyValuePair.Create(key, Encoding.UTF8.GetBytes(Original)))]);
        await Task.WhenAny(writes, Task.Delay(TimeSpan.FromSeconds(5)));
        if (!writes.IsCompletedSuccessfully)
        {
            HoldingWal.Release();
            await Task.WhenAll(writes, pending).WaitAsync(Patience);
            Assert.That(await ReadAsync(tree, acknowledged), Is.All.EqualTo(Original));
            TestContext.Out.WriteLine($"{write}, {limit}: the writes waited for the held flush");
            return;
        }

        if (restart)
        {
            var leafId = await _cluster.Client.GetGrain<IShardRootGrain>($"{id}/0").GetLeftmostLeafIdAsync();
            await _cluster.Client.GetGrain<IBPlusLeafGrain>(leafId!.Value).ForceDeactivateAsync();
            await Task.Delay(500);
        }

        var during = await ReadAsync(tree, acknowledged);
        var versioned = (await tree.GetWithVersionAsync(acknowledged[0]).WaitAsync(Patience)).Value is { } raw ? Encoding.UTF8.GetString(raw) : "absent";
        var getOrSet = tree.GetOrSetAsync(acknowledged[0], Encoding.UTF8.GetBytes(Fresh));
        var createOnly = tree.SetIfVersionAsync(acknowledged[1], Encoding.UTF8.GetBytes(Fresh), HybridLogicalClock.Zero);
        await Task.Delay(1000);

        HoldingWal.Release();
        await pending.WaitAsync(Patience);
        var existing = await getOrSet.WaitAsync(Patience) is { } found ? Encoding.UTF8.GetString(found) : "nothing";
        var wrote = await createOnly.WaitAsync(Patience);
        await Task.Delay(2000);
        var after = await ReadAsync(tree, acknowledged);
        TestContext.Out.WriteLine(
            $"{write}, {limit}, restart {restart}: {acknowledged.Length} acknowledged above the held flush; "
            + $"during, {during.Count(v => v == "absent")} absent, with version {versioned}; "
            + $"GetOrSet found {existing}; create-only wrote {wrote}; "
            + $"after, {after.Count(v => v == "absent")} absent and {after.Count(v => v == Fresh)} overwritten");
        Assert.Multiple(() =>
        {
            Assert.That(during, Is.All.EqualTo(Original), "read while the earlier append is in flight");
            Assert.That(versioned, Is.EqualTo(Original), "read with its version");
            Assert.That(after, Is.All.EqualTo(Original), "once the earlier append has landed");
        });
    }

    private static async Task<string[]> ReadAsync(ILattice tree, string[] keys)
    {
        var values = new List<string>();
        foreach (var key in keys)
        {
            values.Add(await tree.GetAsync(key).WaitAsync(Patience) is { } value ? Encoding.UTF8.GetString(value) : "absent");
        }

        return [.. values];
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.AddWalCursorRegistry();
            siloBuilder.AddLatticeWalGc();
            siloBuilder.ConfigureLattice(options =>
            {
                options.WalPartitions = 1;
                options.WalAppendCoalescingInFlightThreshold = 4;
                options.WalGcInterval = TimeSpan.Zero;
                options.LeafSnapshotMaxCoverageLagSeconds = 0;
            });
            foreach (var write in Enum.GetValues<Write>())
            {
                foreach (var limit in Enum.GetValues<Limit>())
                {
                    foreach (var restart in new[] { true, false })
                    {
                        siloBuilder.ConfigureLattice(
                            $"{write}-{limit}-{restart}",
                            options =>
                            {
                                options.WalPartitions = 1;
                                options.WalAppendCoalescingInFlightThreshold = limit == Limit.FourInFlight ? 4 : 1;
                                options.WalMaxPendingBatches = limit == Limit.OneFlush ? 1 : LatticeOptions.DefaultWalMaxPendingBatches;
                            });
                    }
                }
            }

            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddWalStorage(_ => new HoldingWal());
        }
    }

    /// <summary>
    /// An in-memory log that holds the flush of one named key. Static because the silo runs in
    /// this process.
    /// </summary>
    private sealed class HoldingWal : IWalStorageProvider
    {
        private static readonly TaskCompletionSource Open = Completed();
        private static string? _tree;
        private static string? _key;
        private static TaskCompletionSource _gate = Open;
        private static TaskCompletionSource _reached = Open;
        private readonly InMemoryWalStorageProvider _inner = new();

        public static Task Hold(string tree, string key)
        {
            _gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
            _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
            _key = key;
            _tree = tree;
            return _reached.Task;
        }

        public static void Release()
        {
            _tree = _key = null;
            _gate.TrySetResult();
        }

        public async Task AppendBatchAsync(string treeId, int shardIndex, IReadOnlyList<WalEntry> entries, CancellationToken cancellationToken)
        {
            if (treeId == _tree && entries.Any(entry => entry.Mutation.Key == _key))
            {
                _reached.TrySetResult();
                await _gate.Task.WaitAsync(cancellationToken);
            }

            await _inner.AppendBatchAsync(treeId, shardIndex, entries, cancellationToken);
        }

        public IAsyncEnumerable<WalEntry> ReadAsync(string treeId, int shardIndex, long fromOffsetExclusive, int maxEntries, CancellationToken cancellationToken)
            => _inner.ReadAsync(treeId, shardIndex, fromOffsetExclusive, maxEntries, cancellationToken);

        public Task<long> GetHighestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
            => _inner.GetHighestOffsetAsync(treeId, shardIndex, cancellationToken);

        public Task<long> GetLowestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
            => _inner.GetLowestOffsetAsync(treeId, shardIndex, cancellationToken);

        public Task TrimAsync(string treeId, int shardIndex, long throughOffsetInclusive, CancellationToken cancellationToken)
            => _inner.TrimAsync(treeId, shardIndex, throughOffsetInclusive, cancellationToken);

        private static TaskCompletionSource Completed()
        {
            var source = new TaskCompletionSource();
            source.SetResult();
            return source;
        }
    }
}
