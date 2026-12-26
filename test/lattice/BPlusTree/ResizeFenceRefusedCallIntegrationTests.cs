using System.Diagnostics;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A resize closes the shards of the old copy one by one and only then lets the alias name the new
/// copy. If it stops in between, some shards refuse every write and the others still take them, so a
/// batch that is retried logs its other keys again each time. The attempts must be few however long
/// that takes, and the call must succeed once the resize goes on (issue #7018).
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class ResizeFenceRefusedCallIntegrationTests
{
    private const int Shards = 4;
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        FenceHold.Release();
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    [TearDown]
    public void ReleaseHold() => FenceHold.Release();

    [Test]
    public async Task A_batch_that_meets_a_half_closed_copy_does_not_flood_the_log([Values] bool atomic)
    {
        var (tree, treeId, registry) = await CreateAsync();
        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        var batch = Enumerable.Range(0, Shards)
            .Select(s => Enumerable.Range(0, 1000).Select(i => $"tx-{i:D4}").First(k => map.Resolve(k) == s))
            .Select(k => KeyValuePair.Create(k, Bytes("new"))).ToList();
        using var system = LatticeAccessGateContext.EnterSystemOrigin();

        async Task<long> RecordsAsync()
        {
            long sum = 0;
            for (var p = 0; p < 16; p++)
                sum += await _cluster.GrainFactory.GetGrain<IWalShardGrain>($"{treeId}/{p}").GetNextSequenceAsync(CancellationToken.None);
            return sum;
        }

        await CloseAllButOneShardAsync(tree, treeId);

        var before = await RecordsAsync();
        var clock = Stopwatch.StartNew();
        var write = atomic ? tree.SetManyAtomicAsync(batch) : tree.SetManyAsync(batch);
        await Task.WhenAny(write, Task.Delay(TimeSpan.FromSeconds(3)));
        Assert.That(write.IsCompleted, Is.EqualTo(atomic), "closed shards hold a plain batch, and still take an atomic one that began on this copy (#4369)");
        var records = await RecordsAsync() - before;

        // Two attempts without a pause, seven while the pause grows to a second, then one a second. Each
        // logs one record, on the shard that is still open. An atomic batch logs a record and a terminal
        // for each key and may be sent twice.
        var attempts = 9 + (int)Math.Ceiling(clock.Elapsed.TotalSeconds);
        TestContext.Out.WriteLine($"{records} records in {clock.Elapsed.TotalSeconds:F1} s");
        Assert.That(records, Is.LessThanOrEqualTo(atomic ? 4 * Shards : attempts));

        FenceHold.Release();
        await write.WaitAsync(TimeSpan.FromSeconds(60));
        await TestPoll.UntilAsync(() => tree.IsResizeCompleteAsync(), "the resize to complete", timeout: TimeSpan.FromSeconds(60));
        Assert.That(await registry.ResolveAsync(treeId), Is.Not.EqualTo(treeId), "precondition: the tree resolves to its new copy");
        foreach (var (key, _) in batch)
            Assert.That(await tree.GetAsync(key), Is.EqualTo(Bytes("new")), key);
    }

    /// <summary>A scan logs nothing, but it must not keep the shards busy that the resize has yet to close.</summary>
    [Test]
    public async Task A_scan_that_starts_on_a_half_closed_copy_asks_a_bounded_number_of_times([Values] bool entries)
    {
        var (tree, treeId, _) = await CreateAsync();
        await CloseAllButOneShardAsync(tree, treeId);
        FenceHold.CountCalls(treeId, "GetSorted");

        var scan = Task.Run(async () =>
        {
            var seen = 0;
            if (entries) await foreach (var _ in tree.ScanEntriesAsync()) seen++;
            else await foreach (var _ in tree.ScanKeysAsync()) seen++;
            return seen;
        });
        var clock = Stopwatch.StartNew();
        await Task.WhenAny(scan, Task.Delay(TimeSpan.FromSeconds(3)));
        Assert.That(scan.IsCompleted, Is.False, "the closed shards have to hold the scan");
        var calls = FenceHold.Calls;

        TestContext.Out.WriteLine($"{calls} calls in {clock.Elapsed.TotalSeconds:F1} s");
        Assert.That(calls, Is.LessThanOrEqualTo((9 + (int)Math.Ceiling(clock.Elapsed.TotalSeconds)) * Shards));

        FenceHold.Release();
        Assert.That(await scan.WaitAsync(TimeSpan.FromSeconds(60)), Is.EqualTo(40));
    }

    public enum Count { Tree, Range, PerShard }

    /// <summary>A count failed with an internal exception after its second refusal (issue #7024).</summary>
    [Test]
    public async Task A_count_that_starts_on_a_half_closed_copy_waits_for_the_new_one([Values] Count count)
    {
        var (tree, treeId, _) = await CreateAsync();
        await CloseAllButOneShardAsync(tree, treeId);
        FenceHold.CountCalls(treeId, "Count");

        var counting = Task.Run(async () => count switch
        {
            Count.Tree => await tree.CountAsync(),
            Count.Range => await tree.CountAsync("filler-010", "filler-030"),
            _ => (await tree.CountPerShardAsync()).Sum(),
        });
        var clock = Stopwatch.StartNew();
        await Task.WhenAny(counting, Task.Delay(TimeSpan.FromSeconds(3)));
        Assert.That(counting.IsCompleted, Is.False, $"the closed shards have to hold the count: {counting.Exception?.InnerException?.Message}");
        var calls = FenceHold.Calls;

        TestContext.Out.WriteLine($"{calls} calls in {clock.Elapsed.TotalSeconds:F1} s");
        Assert.That(calls, Is.LessThanOrEqualTo((9 + (int)Math.Ceiling(clock.Elapsed.TotalSeconds)) * Shards));

        FenceHold.Release();
        Assert.That(await counting.WaitAsync(TimeSpan.FromSeconds(60)), Is.EqualTo(count == Count.Range ? 20 : 40));
    }

    private async Task<(ILattice Tree, string TreeId, ILatticeRegistry Registry)> CreateAsync()
    {
        var treeId = $"resize-fence-{Guid.NewGuid():N}";
        var registry = _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync(treeId, new TreeRegistryEntry { ShardCount = Shards });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        await tree.SetManyAsync([.. Enumerable.Range(0, 40).Select(i => KeyValuePair.Create($"filler-{i:D3}", Bytes("old")))]);
        return (tree, treeId, registry);
    }

    private async Task CloseAllButOneShardAsync(ILattice tree, string treeId)
    {
        FenceHold.Arm($"{treeId}/0");
        await tree.ResizeAsync(64, 64);
        await FenceHold.Reached.WaitAsync(TimeSpan.FromSeconds(60));
        await TestPoll.UntilAsync(async () => await RefusesAsync(treeId, 1) && await RefusesAsync(treeId, 2) && await RefusesAsync(treeId, 3),
            "the other shards to be closed", timeout: TimeSpan.FromSeconds(30));
    }

    private async Task<bool> RefusesAsync(string treeId, int shard)
    {
        try
        {
            await _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/{shard}").GetAsync("filler-000");
            return false;
        }
        catch (StaleTreeRoutingException)
        {
            return true;
        }
    }

    private static byte[] Bytes(string value) => Encoding.UTF8.GetBytes(value);

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.Services.AddSingleton<IOutgoingGrainCallFilter, FenceHoldFilter>();
        }
    }

    /// <summary>
    /// Holds the call that closes one shard. Static because the silo of the test runs in this process.
    /// </summary>
    private static class FenceHold
    {
        private static TaskCompletionSource _reached = NewSource();
        private static TaskCompletionSource _released = NewSource();
        private static string? _shard;
        private static string? _counted;
        private static string _countedMethods = "";
        private static int _calls;

        private static TaskCompletionSource NewSource() => new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal static Task Reached => _reached.Task;

        internal static void Arm(string shard)
        {
            _reached = NewSource();
            _released = NewSource();
            Volatile.Write(ref _shard, shard);
        }

        internal static int Calls => Volatile.Read(ref _calls);

        internal static void CountCalls(string treeId, string methods)
        {
            Volatile.Write(ref _calls, 0);
            Volatile.Write(ref _countedMethods, methods);
            Volatile.Write(ref _counted, treeId);
        }

        internal static void OnCall(string? method, string? shard)
        {
            if (Volatile.Read(ref _counted) is { } treeId && method?.StartsWith(Volatile.Read(ref _countedMethods), StringComparison.Ordinal) == true
                && shard?.StartsWith($"{treeId}/", StringComparison.Ordinal) == true)
                Interlocked.Increment(ref _calls);
        }

        internal static void Release()
        {
            Volatile.Write(ref _shard, null);
            _released.TrySetResult();
        }

        internal static Task WaitAsync(string? shard)
        {
            if (Volatile.Read(ref _shard) is not { } held || held != shard)
                return Task.CompletedTask;
            _reached.TrySetResult();
            return _released.Task;
        }
    }

    private sealed class FenceHoldFilter : IOutgoingGrainCallFilter
    {
        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            FenceHold.OnCall(context.InterfaceMethod?.Name, context.TargetId.Key.ToString());
            if (context.InterfaceMethod?.Name == nameof(IShardRootGrain.EnterRejectingAsync))
                await FenceHold.WaitAsync(context.TargetId.Key.ToString());
            await context.Invoke();
        }
    }
}