using System.Diagnostics;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Configuration;
using Orleans.Core.Internal;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// The cluster and the disturbance for the chaos tests that let atomic batches and direct writes overlap on a few hot keys.
/// Writers run in short rounds. The tree grows, is resized and shrinks over the rounds, its leaves divide, leaves and shard
/// roots close, and storage writes fail. Between two rounds no writer runs, and the test reads the hot keys.
/// </summary>
internal sealed class OverlappingWritesCluster
{
    private static readonly TimeSpan RoundLength = TimeSpan.FromMilliseconds(600);
    private static readonly TimeSpan WritingLimit = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan ChangesLimit = TimeSpan.FromMinutes(4);
    private static readonly TimeSpan Cadence = TimeSpan.FromMilliseconds(50);

    /// <summary>How long a check waits for the rest of a batch that is being carried out, and how often it looks.</summary>
    public static readonly TimeSpan BatchEndsWithin = TimeSpan.FromSeconds(10), BatchCadence = TimeSpan.FromMilliseconds(500);

    private TestCluster _cluster = null!;
    private int _faults;
    private int _closed;

    /// <summary>The keys that all writers share. Keys between them make their leaves divide.</summary>
    public static readonly string[] HotKeys = ["hot-1", "hot-2", "hot-3", "hot-4"];

    public IGrainFactory Grains => _cluster.GrainFactory;

    /// <summary>What a failure has to print: the seed, and what ran.</summary>
    public string Report { get; private set; } = "";

    public async Task InitializeAsync()
    {
        var builder = new TestClusterBuilder();
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
        await _cluster.WaitForAppendFenceGateAsync();
        await SharedInMemoryWal.AssertAllSilosShareOneWalAsync(_cluster);
    }

    public async Task DisposeAsync()
    {
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    /// <summary>A tree whose kind is declared. A copy whose name begins with its name has the same kind.</summary>
    public async Task<(string Id, ILattice Tree)> CreateTreeAsync(LatticeMergeMode declared)
    {
        var id = $"{declared}-{Guid.NewGuid():N}";
        await Grains.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { MaxLeafKeys = 4, MaxInternalChildren = 4, ShardCount = 2 });
        return (id, Grains.GetGrain<ILattice>(id));
    }

    /// <summary>The seed of a run: a new one, or the one given with <c>TestRunParameters.Parameter(name="seed", value="...")</c>.</summary>
    public static int NewSeed() => TestContext.Parameters.Get("seed", Environment.TickCount & int.MaxValue);

    /// <summary>
    /// Runs at least ten rounds of <paramref name="writers"/>, until the tree has grown, has been resized and has shrunk again, and calls
    /// <paramref name="check"/> after each round. A writer makes one operation for each call, and handles its faults itself.
    /// A change waits for a batch that a fault has left open, and that goes on a minute later. Nothing is written or disturbed then.
    /// </summary>
    public async Task RunAsync(string treeId, int seed, IReadOnlyList<Func<Random, Task>> writers, Func<int, Task> check)
    {
        for (var i = 0; i < 24; i++)
            await TryUntilDoneAsync(() => WriteFillerAsync(treeId, i));

        using var stop = new CancellationTokenSource();
        var changes = ChangeTreeAsync(treeId);
        var disturbance = Task.WhenAll(FailWritesAsync(treeId, new Random(seed), stop.Token), CloseGrainsAsync(treeId, new Random(seed + 1), stop.Token));
        var (round, operations, watch) = (0, 0, Stopwatch.StartNew());
        try
        {
            while (round < 10 || (!changes.IsCompleted && watch.Elapsed < WritingLimit))
            {
                var ends = Stopwatch.GetTimestamp() + (long)(RoundLength.TotalSeconds * Stopwatch.Frequency);
                await Task.WhenAll(writers.Select((write, at) => Task.Run(async () =>
                {
                    var random = new Random(HashCode.Combine(seed, round, at));
                    while (Stopwatch.GetTimestamp() < ends)
                    {
                        await write(random);
                        Interlocked.Increment(ref operations);
                        await Task.Delay(random.Next(5));
                    }
                })));
                await TryOnceAsync(() => WriteFillerAsync(treeId, 24 + round));
                await check(round++);
            }
        }
        finally
        {
            stop.Cancel();
            await disturbance;
            Report = $"seed {seed}: {round} rounds with {operations} operations in {watch.Elapsed.TotalSeconds:F0} s, {_faults} storage faults, {_closed} grains closed";
            TestContext.Out.WriteLine(Report);
        }

        await changes;
        // From here on no value changes any more.
        await TestPoll.UntilDespiteFaultsAsync(async () => (await OpenBatchesAsync(treeId)).Count == 0, "every batch to have ended", ChangesLimit, Cadence);
        TestContext.Out.WriteLine($"The tree has changed and every batch has ended after {watch.Elapsed.TotalSeconds:F0} s.");
    }

    /// <summary>Closes every leaf that has a hot key, and the shard roots.</summary>
    public async Task CloseAllAsync(string treeId)
    {
        foreach (var root in await RootsAsync(treeId))
        {
            foreach (var key in HotKeys)
                if (await root.GetLeafIdForKeyAsync(key) is { } leaf)
                    await Grains.GetGrain<IBPlusLeafGrain>(leaf).AsReference<IGrainManagementExtension>().DeactivateOnIdle();
            await root.ForceDeactivateAsync();
        }
    }

    /// <summary>Copies the tree, and returns the copy.</summary>
    public async Task<ILattice> CopyAsync(string treeId)
    {
        var tree = Grains.GetGrain<ILattice>(treeId);
        await TryUntilDoneAsync(() => tree.SnapshotAsync($"{treeId}-copy", SnapshotMode.Online));
        await TestPoll.UntilAsync(() => tree.IsSnapshotCompleteAsync(), "the copy to be done", TimeSpan.FromMinutes(1));
        return Grains.GetGrain<ILattice>($"{treeId}-copy");
    }

    /// <summary>All entries of a consistent snapshot of the tree.</summary>
    public static async Task<Dictionary<string, byte[]>> ReadSnapshotAsync(ILattice tree)
    {
        var (cursor, entries) = (await tree.OpenSnapshotEntryCursorAsync(), new Dictionary<string, byte[]>());
        for (var more = true; more;)
        {
            var page = await tree.NextEntriesAsync(cursor, 100);
            foreach (var entry in page.Entries)
                entries.Add(entry.Key, entry.Value);
            more = page.HasMore;
        }

        await tree.CloseCursorAsync(cursor);
        return entries;
    }

    /// <summary>Repeats a call that changes nothing, or the same thing again, while storage writes fail.</summary>
    public static async Task<T> TryUntilDoneAsync<T>(Func<Task<T>> call, [CallerArgumentExpression(nameof(call))] string what = "")
    {
        T result = default!;
        await TestPoll.UntilDespiteFaultsAsync(async () => { result = await call(); return true; }, $"{what} to succeed", TimeSpan.FromSeconds(30), Cadence);
        return result;
    }

    public static Task TryUntilDoneAsync(Func<Task> call, [CallerArgumentExpression(nameof(call))] string what = "") =>
        TryUntilDoneAsync(async () => { await call(); return true; }, what);

    private static async Task TryOnceAsync(Func<Task> call)
    {
        try { await call(); }
        catch (Exception) { }
    }

    private Task WriteFillerAsync(string treeId, int number)
    {
        var (tree, key) = (Grains.GetGrain<ILattice>(treeId), $"{HotKeys[number % HotKeys.Length]}-{number:D3}");
        return new KindInName().Resolve(treeId) == LatticeMergeMode.GCounter ? tree.GCounter(key).IncrementAsync("filler", 1) : tree.SetAsync(key, []);
    }

    private async Task<IReadOnlyList<IShardRootGrain>> RootsAsync(string treeId)
    {
        var physical = await Grains.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).ResolveAsync(treeId);
        return [.. (await TopologyDrivers.PhysicalShardsAsync(Grains, treeId)).Select(index => Grains.GetGrain<IShardRootGrain>($"{physical}/{index}"))];
    }

    private async Task ChangeTreeAsync(string treeId)
    {
        (string What, Func<Task> Start, Func<CancellationToken, Task<bool>> Step)[] changes =
        [
            ("grow", () => Grains.GetGrain<ILattice>(treeId).ReshardAsync(4), TopologyDrivers.ReshardStep(Grains, treeId)),
            ("resize", () => Grains.GetGrain<ITreeResizeGrain>(treeId).ResizeAsync(6, 6), ResizeStep(treeId)),
            ("shrink", () => Grains.GetGrain<ILattice>(treeId).ReshardAsync(2), TopologyDrivers.ReshardStep(Grains, treeId)),
        ];
        foreach (var (what, start, step) in changes)
        {
            await Task.Delay(500);
            await TryUntilDoneAsync(start);
            await TestPoll.UntilDespiteFaultsAsync(() => step(CancellationToken.None), $"the tree's {what} to be done", ChangesLimit, Cadence);
        }
    }

    /// <summary>
    /// As <see cref="TopologyDrivers.ResizeStep"/>, and it waits for the batches that were open when the resize ended. They end on the
    /// copy that was replaced, which a tree keeps for days. To let the tree shrink at once the test takes it away here, and a batch that still needs it never ended.
    /// </summary>
    private Func<CancellationToken, Task<bool>> ResizeStep(string treeId)
    {
        var resize = Grains.GetGrain<ITreeResizeGrain>(treeId);
        HashSet<Guid>? earlier = null;
        return async _ =>
        {
            if (!await resize.IsIdleAsync())
            {
                await resize.RunResizePassAsync();
                return false;
            }

            var open = await OpenBatchesAsync(treeId);
            earlier ??= [.. open];
            earlier.IntersectWith(open);
            if (earlier.Count > 0)
                return false;
            await ResizeMigrationHoldSeam.ReleaseAsync(Grains, treeId);
            return true;
        };
    }

    private async Task<IReadOnlyCollection<Guid>> OpenBatchesAsync(string treeId) =>
        (await TxRegistryFanOut.GetOpenBatchesAsync(Grains, treeId, [0, 1, 2, 3]))?.Keys.ToArray() ?? throw new InvalidOperationException("The registry cannot tell which batches are open.");

    private async Task FailWritesAsync(string treeId, Random random, CancellationToken stop)
    {
        var faults = Grains.GetGrain<IStorageFaultGrain>(LatticeOptions.StorageProviderName);
        while (!stop.IsCancellationRequested)
        {
            await TryOnceAsync(async () =>
            {
                var roots = await RootsAsync(treeId);
                var root = roots[random.Next(roots.Count)];
                var target = random.Next(3) == 0 ? root.GetGrainId() : await root.GetLeafIdForKeyAsync(HotKeys[random.Next(HotKeys.Length)]);
                if (target is { } grain)
                {
                    await faults.AddFaultOnWrite(grain, new InvalidOperationException("Injected chaos fault"));
                    Interlocked.Increment(ref _faults);
                }
            });
            await Task.Delay(200, CancellationToken.None);
        }
    }

    private async Task CloseGrainsAsync(string treeId, Random random, CancellationToken stop)
    {
        while (!stop.IsCancellationRequested)
        {
            await TryOnceAsync(async () =>
            {
                var roots = await RootsAsync(treeId);
                var root = roots[random.Next(roots.Count)];
                if (random.Next(4) == 0)
                    await root.ForceDeactivateAsync();
                else if (await root.GetLeafIdForKeyAsync(HotKeys[random.Next(HotKeys.Length)]) is { } leaf)
                    await Grains.GetGrain<IBPlusLeafGrain>(leaf).AsReference<IGrainManagementExtension>().DeactivateOnIdle();
                Interlocked.Increment(ref _closed);
            });
            await Task.Delay(150, CancellationToken.None);
        }
    }

    private sealed class KindInName : ILatticeMergeModeResolver
    {
        public LatticeMergeMode? Resolve(string treeId) => Enum.TryParse<LatticeMergeMode>(treeId.Split('-')[0], out var mode) ? mode : null;
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.Services.AddSingleton<ILatticeMergeModeResolver, KindInName>();
            siloBuilder.AddLattice((_, name) => siloBuilder.Services.AddFaultInjectionMemoryStorage(
                name, (MemoryGrainStorageOptions _) => { }, (FaultInjectionGrainStorageOptions _) => { }));
            siloBuilder.UseInMemoryReminderService();
        }
    }
}