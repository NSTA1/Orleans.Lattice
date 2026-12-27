using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #7068 through the public interface, with a log that holds every append: a shard takes
/// <see cref="LatticeOptions.MaxConcurrentBatchWritesPerShard"/> batches and refuses the next
/// before it reaches the log, while an atomic batch is let in.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class BatchWriteLimitIntegrationTests
{
    private const int Limit = 2;
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(25);

    private TestCluster _cluster = null!;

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
    public void TearDown() => HeldLog.Release();

    [Test]
    public async Task A_full_shard_refuses_a_batch_before_its_log_sees_it()
    {
        var (tree, open) = await FillAsync("refused");

        var refused = Assert.ThrowsAsync<LatticeSaturatedException>(() => tree.SetManyAsync(Batch("late")).WaitAsync(Patience))!;

        Assert.That(refused.SaturationSource, Is.EqualTo(LatticeSaturationSource.ShardBatchWrites));
        Assert.That(refused.UnappliedKeys, Is.Null, "one shard: the whole batch has to be sent again");
        HeldLog.Release();
        await Task.WhenAll(open).WaitAsync(Patience);
        Assert.That(HeldLog.Saw("late"), Is.False);
        Assert.That(await tree.GetAsync("late"), Is.Null);

        await tree.SetManyAsync(Batch("late")).WaitAsync(Patience);
        Assert.That(await tree.GetAsync("late"), Is.EqualTo(new byte[] { 1 }));
    }

    [Test]
    public async Task An_atomic_batch_is_written_although_the_shard_is_full()
    {
        var (tree, open) = await FillAsync("atomic");
        var atomic = tree.SetManyAtomicAsync(Batch("late"), "op");
        for (var start = DateTime.UtcNow; ShardBatches.Count <= Limit; await Task.Delay(50))
        {
            Assert.That(DateTime.UtcNow - start, Is.LessThan(Patience), "the atomic batch never reached the shard");
        }

        Assert.ThrowsAsync<LatticeSaturatedException>(() => tree.SetManyAsync(Batch("plain")).WaitAsync(Patience));
        Assert.That(atomic.IsFaulted, Is.False);

        HeldLog.Release();
        await atomic.WaitAsync(Patience);
        await Task.WhenAll(open).WaitAsync(Patience);
        Assert.That(await tree.GetAsync("late"), Is.EqualTo(new byte[] { 1 }));
        Assert.That(await tree.GetAsync("plain"), Is.Null);
    }

    /// <summary>A tree of one shard with as many batches held in its log as the shard takes.</summary>
    private async Task<(ILattice Tree, Task[] Open)> FillAsync(string id)
    {
        var tree = await CreateAsync(id);
        HeldLog.Hold(id);
        ShardBatches.Count = 0;
        var open = Enumerable.Range(0, Limit).Select(i => tree.SetManyAsync(Batch($"open-{i}"))).ToArray();
        for (var start = DateTime.UtcNow; ShardBatches.Count < Limit; await Task.Delay(50))
        {
            Assert.That(DateTime.UtcNow - start, Is.LessThan(Patience), "the batches never reached the shard");
        }

        return (tree, open);
    }

    private async Task<ILattice> CreateAsync(string id)
    {
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1 });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        await tree.SetAsync("first", [0]);
        return tree;
    }

    private static List<KeyValuePair<string, byte[]>> Batch(string key) => [new(key, [1])];

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(options =>
            {
                options.WalPartitions = 1;
                options.MaxConcurrentBatchWritesPerShard = Limit;
            });
            siloBuilder.AddLatticeAtomicAction(_ => { });
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddWalStorage(_ => new HeldLog());
            siloBuilder.Services.AddSingleton<IIncomingGrainCallFilter, ShardBatches>();
        }
    }

    /// <summary>Counts the batches that have reached a shard. Static because the silo runs in this process.</summary>
    private sealed class ShardBatches : IIncomingGrainCallFilter
    {
        private static int _count;

        public static int Count
        {
            get => Volatile.Read(ref _count);
            set => Volatile.Write(ref _count, value);
        }

        public Task Invoke(IIncomingGrainCallContext context)
        {
            if (context.Grain is ShardRootGrain && context.MethodName is nameof(IShardRootGrain.SetManyAsync) or nameof(IShardRootGrain.SetManyPreparedAsync))
                Interlocked.Increment(ref _count);
            return context.Invoke();
        }
    }

    /// <summary>An in-memory log that holds every append of one tree and remembers the keys it was given.</summary>
    private sealed class HeldLog : IWalStorageProvider
    {
        private static readonly ConcurrentDictionary<string, bool> Seen = new();
        private static volatile TaskCompletionSource _gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private static volatile string? _tree;
        private readonly InMemoryWalStorageProvider _inner = new();

        public static void Hold(string tree)
        {
            Seen.Clear();
            _gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
            _tree = tree;
        }

        public static void Release()
        {
            _tree = null;
            _gate.TrySetResult();
        }

        public static bool Saw(string key) => Seen.ContainsKey(key);

        public async Task AppendBatchAsync(string treeId, int shardIndex, IReadOnlyList<WalEntry> entries, CancellationToken cancellationToken)
        {
            foreach (var entry in entries) Seen.TryAdd(entry.Mutation.Key, true);
            if (treeId == _tree) await _gate.Task.WaitAsync(cancellationToken);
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
    }
}
