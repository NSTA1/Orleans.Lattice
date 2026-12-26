using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.BPlusTree.PublicApiContract;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #7040: a leaf is interrupted in its second division and opens from a snapshot older than
/// its first. The rows the first division moved away are deleted in between, and must stay deleted.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class RowsAboveRangeIntegrationTests
{
    private static readonly InMemoryWalStorageProvider SharedWal = new();
    private static volatile bool s_refuseSnapshots;
    private static volatile bool s_failBirths;
    private static volatile int s_rowsStored;

    [OneTimeSetUp]
    public void Up() => ProcessScopeMemoryGrainStorage.Reset();

    [OneTimeTearDown]
    public void Down() => ProcessScopeMemoryGrainStorage.Reset();

    [Test]
    public async Task Rows_a_first_division_moved_away_stay_deleted_after_an_interrupted_second_one([Values] bool interrupted)
    {
        (s_refuseSnapshots, s_failBirths, s_rowsStored) = (false, false, 0);
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<Configurator>();
        await using var cluster = builder.Build();
        await cluster.DeployAsync();
        var id = $"range-{Guid.NewGuid():N}";
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 16, MaxInternalChildren = 16 });
        var tree = cluster.Client.GetGrain<ILattice>(id);
        var shard = cluster.Client.GetGrain<IShardRootGrain>($"{id}/0");

        foreach (var key in Keys(0, 160, 10)) await tree.SetAsync(key, [1]);
        var first = cluster.Client.GetGrain<IBPlusLeafGrain>((await shard.GetLeftmostLeafIdAsync())!.Value);
        for (var tries = 0; tries < 40 && s_rowsStored < 16; tries++) { await first.CaptureSnapshotAsync(); await Task.Delay(250); }
        Assert.That(s_rowsStored, Is.GreaterThanOrEqualTo(16), "precondition: a snapshot from before the first division is stored");
        s_refuseSnapshots = true;

        await tree.SetAsync("k165", [1]);
        await Report("after the first division");
        var bound = (await first.GetKeyRangeAndNextSiblingAsync()).KeyRange.HighKeyExclusive;
        Assert.That(bound, Is.Not.Null, "precondition: the first leaf has divided");
        var moved = Keys(0, 160, 10).Where(k => string.CompareOrdinal(k, bound) >= 0).ToArray();
        foreach (var key in moved) await tree.DeleteAsync(key);
        var live = moved.Select(k => k[..^1] + "5").ToArray();
        foreach (var key in live) await tree.SetAsync(key, [4]);

        s_failBirths = interrupted;
        var inFirst = Enumerable.Range(0, 160).Select(i => $"k{i:D3}").Where(k => string.CompareOrdinal(k, bound) < 0).ToArray();
        foreach (var key in inFirst.Take(24))
        {
            try { await tree.SetAsync(key, [2]).WaitAsync(TimeSpan.FromSeconds(5)); }
            catch (Exception) when (s_failBirths) { break; }
        }

        var management = cluster.Client.GetGrain<IManagementGrain>(0);
        await first.ForceDeactivateAsync();
        for (var wait = 0; wait < 200 && await management.GetActivationAddress(first) is not null; wait++) await Task.Delay(50);
        Assert.That(await management.GetActivationAddress(first), Is.Null, "precondition: the leaf is closed");
        s_failBirths = false;
        await Report("opened again"); 
        await tree.SetAsync(inFirst[0], [3]);
        await tree.SetAsync(inFirst[1], [3]);
        await Task.Delay(500);
        var outside = await Report("after the second division");

        var scanned = new List<string>();
        await foreach (var key in tree.ScanKeysAsync()) scanned.Add(key);
        var count = await tree.CountAsync();
        var before = new List<string>();
        foreach (var key in moved) if (await tree.GetAsync(key) is not null) before.Add(key);
        var resize = cluster.Client.GetGrain<ITreeResizeGrain>(id);
        await resize.ResizeAsync(64, 64);
        for (var pass = 0; pass < 100 && !await resize.IsIdleAsync(); pass++) await resize.RunResizePassAsync();
        var after = new List<string>();
        foreach (var key in moved) if (await tree.GetAsync(key) is not null) after.Add(key);
        TestContext.Out.WriteLine($"interrupted={interrupted}: live rows outside {outside}; deleted keys readable before the resize {before.Count}, after it {after.Count} of {moved.Length}; a scan returns {scanned.Intersect(moved).Count()} deleted keys and misses {live.Except(scanned).Count()} of {live.Length} live ones, count {count} for {scanned.Count} scanned");
        Assert.Multiple(() =>
        {
            Assert.That(before, Is.Empty, "before the resize");
            Assert.That(scanned.Intersect(moved), Is.Empty, "deleted keys in a scan");
            Assert.That(live.Except(scanned), Is.Empty, "live keys a scan misses");
            Assert.That(count, Is.EqualTo(scanned.Count), "the count");
            Assert.That(outside, Is.Zero, "live rows outside a leaf's range");
            Assert.That(after, Is.Empty, "deleted keys that came back with the resize");
        });
        await cluster.StopAllSilosAsync();

        async Task<int> Report(string when)
        {
            var total = 0;
            for (var next = await shard.GetLeftmostLeafIdAsync(); next is { } leafId;)
            {
                var page = await cluster.Client.GetGrain<IBPlusLeafGrain>(leafId).GetLiveRawEntriesAndNextSiblingAsync();
                var (low, high) = (page.KeyRange.LowKeyInclusive, page.KeyRange.HighKeyExclusive);
                var outsideKeys = page.Entries.Select(e => e.Key)
                    .Where(k => (low is not null && string.CompareOrdinal(k, low) < 0) || (high is not null && string.CompareOrdinal(k, high) >= 0)).ToArray();
                total += outsideKeys.Length;
                TestContext.Out.WriteLine($"{when}: [{low},{high}) {page.Entries.Count} live, outside: {string.Join(",", outsideKeys)}");
                next = page.NextSibling;
            }

            return total;
        }
    }

    private static string[] Keys(int from, int to, int step) =>
        [.. Enumerable.Range(0, (to - from) / step).Select(i => $"k{from + (i * step):D3}")];

    private sealed class Configurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) =>
                silo.Services.AddKeyedSingleton<IGrainStorage>(name, (_, _) => new Storage()));
            siloBuilder.AddWalStorage(_ => SharedWal);
            siloBuilder.ConfigureLattice(o => { o.LeafSnapshotMaxCoverageLagSeconds = 1; o.MaterialiserCheckpointInterval = TimeSpan.Zero; });
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddIncomingGrainCallFilter<Births>();
        }
    }

    /// <summary>Refuses a leaf's snapshots on demand, as a store that is busy does.</summary>
    private sealed class Storage : IGrainStorage
    {
        private readonly ProcessScopeMemoryGrainStorage _inner = new();

        public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => _inner.ReadStateAsync(stateName, grainId, grainState);

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => _inner.ClearStateAsync(stateName, grainId, grainState);

        public Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            if (grainState.State is LeafSnapshotBlob blob)
            {
                if (s_refuseSnapshots) throw new TimeoutException("the snapshot was not saved");
                var rows = 0; foreach (var _ in blob.EnumerateRows()) rows++; s_rowsStored = Math.Max(s_rowsStored, rows);
            }

            return _inner.WriteStateAsync(stateName, grainId, grainState);
        }
    }

    /// <summary>Lets the birth of a division's new leaf fail, after the division was recorded.</summary>
    private sealed class Births : IIncomingGrainCallFilter
    {
        public Task Invoke(IIncomingGrainCallContext context) =>
            s_failBirths && context.MethodName == nameof(IBPlusLeafGrain.InitializeSiblingAsync)
                ? throw new TimeoutException("the new leaf did not answer")
                : context.Invoke();
    }
}
