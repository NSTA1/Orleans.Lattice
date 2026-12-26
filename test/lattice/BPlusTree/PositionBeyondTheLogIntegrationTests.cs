using System.Collections.Concurrent;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #7037: trees that v10.3.0 to v10.6.0 resized online can have leaves whose stored position lies beyond the end of
/// their log (#7034). Such a leaf skips everything that is written below it.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class PositionBeyondTheLogIntegrationTests
{
    private const long Beyond = 300;
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);
    private static Storage s_storage = new();
    private static InMemoryWalStorageProvider s_wal = new();
    private static readonly ConcurrentQueue<string> Warnings = new();

    [SetUp]
    public void SetUp()
    {
        (s_storage, s_wal) = (new(), new());
        Warnings.Clear();
    }

    [Test]
    public async Task Every_write_survives_a_trim_and_a_crash_after_the_leaf_has_opened([Values] bool snapshot, [Values(1, 8)] int partitions)
    {
        var (treeId, leafId) = await FirstAsync(partitions, snapshot);
        await PlaceBeyondTheLogAsync(leafId, partitions, snapshot);
        await using (var second = await DeployAsync())
        {
            var services = ((InProcessSiloHandle)second.Primary!).SiloHost.Services;
            await PlacePinsBeyondTheLogAsync(services, treeId, leafId);
            await WriteAsync(second.Client.GetGrain<ILattice>(treeId), "late");
            await services.GetRequiredService<ILatticeWalGc>().RunOnceAsync(treeId);
            await second.KillSiloAsync(second.Primary!);
        }

        await using var third = await DeployAsync();
        await ExpectAsync(third.Client.GetGrain<ILattice>(treeId), snapshot ? ["early", "unseen", "late"] : ["early", "late"]);
        await third.StopAllSilosAsync();
        Assert.That(Warnings.Count(IsCorrection), Is.EqualTo(partitions), "one line per partition, and only by the first opening");
    }

    /// <summary>
    /// #7034 put the records of CRDT changes into another log, so only the snapshot can have such a value. A change that the
    /// snapshot has as well is read again.
    /// </summary>
    [Test]
    public async Task A_value_that_no_log_has_stays([Values(1, 8)] int partitions)
    {
        var (treeId, leafId) = await FirstAsync(partitions, snapshot: true, async tree =>
        {
            for (var i = 0; i < 5; i++)
                await tree.GCounter("counter").IncrementAsync("replica");
        });
        await PlaceBeyondTheLogAsync(leafId, partitions, snapshot: true, elsewhere: "elsewhere");
        for (var opening = 0; opening < 2; opening++)
        {
            await using var cluster = await DeployAsync();
            var tree = cluster.Client.GetGrain<ILattice>(treeId);
            Assert.That(await tree.GetAsync("elsewhere"), Is.EqualTo("only here"u8.ToArray()), $"opening {opening}");
            Assert.That(await tree.GCounter("counter").ValueAsync(), Is.EqualTo(5), $"opening {opening}");
            await ExpectAsync(tree, "early", "unseen");
            await cluster.KillSiloAsync(cluster.Primary!);
        }

        Assert.That(Warnings.Count(IsCorrection), Is.EqualTo(partitions), "precondition: the first opening found the positions");
    }

    [Test]
    public async Task A_correction_that_breaks_off_is_made_again([Values("pin", "leaf-snapshot", TopologySeedPersist.LeafStateName)] string failsToStore)
    {
        const int partitions = 2;
        var (treeId, leafId) = await FirstAsync(partitions, snapshot: true);
        await PlaceBeyondTheLogAsync(leafId, partitions, snapshot: true);
        await using (var second = await DeployAsync())
        {
            var services = ((InProcessSiloHandle)second.Primary!).SiloHost.Services;
            await PlacePinsBeyondTheLogAsync(services, treeId, leafId);
            s_storage.FailsOnce = failsToStore;
            var tree = second.Client.GetGrain<ILattice>(treeId);
            await TestPoll.UntilAsync(
                async () =>
                {
                    try
                    {
                        await WriteAsync(tree, "late");
                        return true;
                    }
                    catch (Exception fault)
                    {
                        // The call that met the failure; the next one opens the leaf again.
                        TestContext.Out.WriteLine(fault.Message);
                        return false;
                    }
                },
                "the leaf takes the writes after the correction that failed",
                Limit,
                TimeSpan.FromMilliseconds(100));

            Assert.That(s_storage.FailsOnce, Is.Null, "precondition: the write failed");
            await services.GetRequiredService<ILatticeWalGc>().RunOnceAsync(treeId);
            await second.KillSiloAsync(second.Primary!);
        }

        await using var third = await DeployAsync();
        await ExpectAsync(third.Client.GetGrain<ILattice>(treeId), "early", "unseen", "late");
        await third.StopAllSilosAsync();
    }

    [Test]
    public async Task A_log_that_was_trimmed_completely_is_not_taken_for_it([Values(1, 8)] int partitions)
    {
        var treeId = $"beyond-{Guid.NewGuid():N}";
        await using (var first = await DeployAsync())
        {
            var (tree, leaf) = await StartAsync(first, treeId, partitions);
            var gc = ((InProcessSiloHandle)first.Primary!).SiloHost.Services.GetRequiredService<ILatticeWalGc>();
            await TestPoll.UntilAsync(
                async () =>
                {
                    await leaf.DriveStarvedCheckpointAsync();
                    await leaf.CaptureSnapshotAsync();
                    await gc.RunOnceAsync(treeId);
                    return await RecordsAsync(treeId, partitions) == 0;
                },
                "precondition: the log is trimmed completely",
                Limit,
                TimeSpan.FromMilliseconds(100));

            await ExpectAsync(tree, "early");
            await first.KillSiloAsync(first.Primary!);
        }

        await using (var second = await DeployAsync())
        {
            var tree = second.Client.GetGrain<ILattice>(treeId);
            await ExpectAsync(tree, "early");
            await WriteAsync(tree, "late");
            await second.KillSiloAsync(second.Primary!);
        }

        await using var third = await DeployAsync();
        await ExpectAsync(third.Client.GetGrain<ILattice>(treeId), "early", "late");
        await third.StopAllSilosAsync();
        Assert.That(Warnings.Where(IsCorrection), Is.Empty);
    }

    private static bool IsCorrection(string warning) => warning.Contains("#7037", StringComparison.Ordinal);

    private static async Task<int> RecordsAsync(string treeId, int partitions)
    {
        var records = 0;
        for (var partition = 0; partition < partitions; partition++)
        {
            await foreach (var _ in s_wal.ReadAsync(treeId, partition, -1, 1000, CancellationToken.None))
                records++;
        }

        return records;
    }

    private static async Task ExpectAsync(ILattice tree, params string[] names)
    {
        var lost = new List<string>();
        foreach (var key in names.SelectMany(Keys))
        {
            if (await tree.GetAsync(key) is not { } value || Encoding.UTF8.GetString(value) != key)
                lost.Add(key);
        }

        Assert.That(lost, Is.Empty);
    }

    private static async Task<(ILattice Tree, IBPlusLeafGrain Leaf)> StartAsync(TestCluster cluster, string treeId, int partitions)
    {
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(treeId, new TreeRegistryEntry { ShardCount = 1, WalPartitions = partitions });
        var tree = cluster.Client.GetGrain<ILattice>(treeId);
        await WriteAsync(tree, "early");
        var leafId = (await cluster.Client.GetGrain<IShardRootGrain>($"{treeId}/0").GetLeftmostLeafIdAsync())!.Value;
        return (tree, cluster.Client.GetGrain<IBPlusLeafGrain>(leafId));
    }

    /// <summary>A silo that writes, saves a snapshot, writes on, and stops hard.</summary>
    private static async Task<(string TreeId, GrainId LeafId)> FirstAsync(int partitions, bool snapshot, Func<ILattice, Task>? alsoWrite = null)
    {
        var treeId = $"beyond-{Guid.NewGuid():N}";
        await using var first = await DeployAsync();
        var (tree, leaf) = await StartAsync(first, treeId, partitions);
        if (alsoWrite is not null)
            await alsoWrite(tree);
        if (snapshot)
        {
            await leaf.DriveStarvedCheckpointAsync();
            await leaf.CaptureSnapshotAsync();
            await WriteAsync(tree, "unseen");
        }

        await first.KillSiloAsync(first.Primary!);
        return (treeId, leaf.GetGrainId());
    }

    private static IEnumerable<string> Keys(string name) => Enumerable.Range(0, 20).Select(i => $"{name}{i:D2}");

    private static async Task WriteAsync(ILattice tree, string name)
    {
        foreach (var key in Keys(name))
            await tree.SetAsync(key, Encoding.UTF8.GetBytes(key));
    }

    /// <summary>What a leaf stored that took positions in another tree's longer log for its own.</summary>
    private static async Task PlaceBeyondTheLogAsync(GrainId leafId, int partitions, bool snapshot, string? elsewhere = null)
    {
        long[] beyond = [.. Enumerable.Repeat(Beyond, partitions)];
        await ChangeAsync<LeafNodeState>(TopologySeedPersist.LeafStateName, leafId, row =>
        {
            (row.ProjectionCheckpointOffset, row.ProjectionCheckpointOffsetAssigned) = (Beyond, true);
            row.ProjectionCheckpointOffsetsByPartition = beyond;
            if (snapshot)
                row.SnapshotCoveredPartitions = [.. Enumerable.Repeat(true, partitions)];
        });
        if (!snapshot)
            return;

        var stored = s_storage.GrainIds("leaf-snapshot").Single(id => id.Key == leafId.Key);
        await ChangeAsync<LeafSnapshotBlob>("leaf-snapshot", stored, blob =>
        {
            (blob.SnapshotOffset, blob.SnapshotOffsetsByPartition) = (Beyond, beyond);
            if (elsewhere is null)
                return;

            var rows = new List<LeafSnapshotRow>();
            foreach (var row in blob.EnumerateRows())
                rows.Add(row);
            rows.Add(new LeafSnapshotRow(elsewhere, LwwValue<byte[]>.Create("only here"u8.ToArray(), rows.Max(row => row.Value.Timestamp))));
            blob.EncodedRows = LeafSnapshotCodec.Encode([.. rows.OrderBy(row => row.Key, StringComparer.Ordinal)]);
        });
    }

    private static async Task ChangeAsync<T>(string name, GrainId id, Action<T> change)
    {
        var row = new GrainState<T>();
        await s_storage.ReadStateAsync(name, id, row);
        change(row.State ?? throw new InvalidOperationException($"{id} has no row {name}."));
        await s_storage.WriteStateAsync(name, id, row);
    }

    private static async Task PlacePinsBeyondTheLogAsync(IServiceProvider services, string treeId, GrainId leafId)
    {
        var placed = 0;
        foreach (var key in WalMaterialiserPinRouting.EnumerateReadKeys(treeId, LatticeOptions.DefaultWalMaterialiserPinShards))
        {
            var pins = services.GetRequiredService<IGrainFactory>().GetGrain<IWalMaterialiserPinGrain>(key);
            var reports = (await pins.GetPinOffsetsAsync()).Keys
                .Where(consumer => consumer.Contains(leafId.Key.ToString()!, StringComparison.Ordinal))
                .Select(consumer => new MaterialiserPinReport(consumer, new HybridLogicalClock { WallClockTicks = DateTimeOffset.UtcNow.UtcTicks }, Beyond))
                .ToList();
            await pins.ReportManyAsync(reports);
            placed += reports.Count;
        }

        Assert.That(placed, Is.GreaterThan(0), "precondition: the leaf has pins");
    }

    private static async Task<TestCluster> DeployAsync()
    {
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<Silo>();
        var cluster = builder.Build();
        await cluster.DeployAsync();
        return cluster;
    }

    private sealed class Silo : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.Services.AddKeyedSingleton<IGrainStorage>(name, (_, _) => s_storage));
            siloBuilder.AddWalStorage(_ => s_wal);
            siloBuilder.AddWalCursorRegistry();
            siloBuilder.AddLatticeWalGc();
            siloBuilder.ConfigureLattice(o => o.WalGcInterval = TimeSpan.Zero);
            siloBuilder.ConfigureLogging(logging => logging.AddProvider(new WarningLog()));
            siloBuilder.UseInMemoryReminderService();
        }
    }

    /// <summary>Storage that outlives a silo and refuses one write.</summary>
    private sealed class Storage : IGrainStorage
    {
        private readonly EnumerableMemoryGrainStorage _inner = new();
        private string? _failsOnce;

        /// <summary>A part of the state name whose next write fails.</summary>
        public string? FailsOnce
        {
            get => Volatile.Read(ref _failsOnce);
            set => Volatile.Write(ref _failsOnce, value);
        }

        public IReadOnlyList<GrainId> GrainIds(string stateName) => _inner.GrainIds(stateName);

        public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => _inner.ReadStateAsync(stateName, grainId, grainState);

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => _inner.ClearStateAsync(stateName, grainId, grainState);

        public Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
            FailsOnce is { } failing && stateName.Contains(failing, StringComparison.Ordinal) && Interlocked.CompareExchange(ref _failsOnce, null, failing) == failing
                ? throw new IOException("not stored")
                : _inner.WriteStateAsync(stateName, grainId, grainState);
    }

    private sealed class WarningLog : ILoggerProvider, ILogger
    {
        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel))
                Warnings.Enqueue(formatter(state, exception));
        }

        public void Dispose()
        {
        }
    }
}