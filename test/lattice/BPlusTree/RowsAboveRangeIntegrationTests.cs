using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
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
    private static volatile bool s_shardRootIsSilent;

    [OneTimeSetUp]
    public void Up() => ProcessScopeMemoryGrainStorage.Reset();

    [OneTimeTearDown]
    public void Down() => ProcessScopeMemoryGrainStorage.Reset();

    [Test]
    public async Task Rows_a_first_division_moved_away_stay_deleted_after_an_interrupted_second_one([Values] bool interrupted)
    {
        (s_refuseSnapshots, s_failBirths, s_rowsStored, s_shardRootIsSilent) = (false, false, 0, false);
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

    /// <summary>
    /// A leaf divides and opens again from its older snapshot, and its shard root does not say whether the moved rows
    /// may go. A range delete that begins in this leaf goes on to the leaves that own the rest of the range.
    /// </summary>
    [Test]
    public async Task A_range_delete_goes_on_past_a_leaf_that_holds_rows_above_its_range(
        [Values("plain", "predicate", "idempotency key")] string form, [Values] bool endsBeyondTheNextLeaf)
    {
        (s_refuseSnapshots, s_failBirths, s_rowsStored, s_shardRootIsSilent) = (false, false, 0, false);
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<Configurator>();
        await using var cluster = builder.Build();
        await cluster.DeployAsync();
        var id = $"range-delete-{Guid.NewGuid():N}";
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 16, MaxInternalChildren = 16 });
        var tree = cluster.Client.GetGrain<ILattice>(id);
        var shard = cluster.Client.GetGrain<IShardRootGrain>($"{id}/0");
        var written = new SortedSet<string>(StringComparer.Ordinal);
        async Task WriteAsync(string key) { await tree.SetAsync(key, "{\"n\":1}"u8.ToArray()); written.Add(key); }

        foreach (var key in Keys(0, 160, 10)) await WriteAsync(key);
        var first = cluster.Client.GetGrain<IBPlusLeafGrain>((await shard.GetLeftmostLeafIdAsync())!.Value);
        await TestPoll.UntilAsync(
            async () => { await first.CaptureSnapshotAsync(); return s_rowsStored >= 16; },
            "a snapshot from before the division is stored", TimeSpan.FromSeconds(30));
        s_refuseSnapshots = true;
        await WriteAsync("k165");
        var link = await first.GetKeyRangeAndNextSiblingAsync();
        var bound = link.KeyRange.HighKeyExclusive;
        Assert.That(bound, Is.Not.Null, "precondition: the first leaf has divided");
        var next = cluster.Client.GetGrain<IBPlusLeafGrain>(link.NextSibling!.Value);
        foreach (var key in Keys(int.Parse(bound![1..]) + 1, int.Parse(bound[1..]) + 10, 1)) await WriteAsync(key);
        var nextBound = (await next.GetKeyRangeAndNextSiblingAsync()).KeyRange.HighKeyExclusive;
        Assert.That(nextBound, Is.Not.Null.And.LessThan("k140"), "precondition: the next leaf has divided, below a row the first one keeps");

        s_shardRootIsSilent = true;
        var management = cluster.Client.GetGrain<IManagementGrain>(0);
        await first.ForceDeactivateAsync();
        await TestPoll.UntilAsync(async () => await management.GetActivationAddress(first) is null, "the leaf is closed", TimeSpan.FromSeconds(30));
        var kept = (await first.GetLiveRawEntriesAndNextSiblingAsync()).Entries.Select(e => e.Key).Where(k => string.CompareOrdinal(k, bound) >= 0).ToArray();
        Assert.That(kept, Has.Member("k150"), "precondition: the leaf has opened with the rows it had given away");

        var from = written.Last(k => string.CompareOrdinal(k, bound) < 0);
        var end = endsBeyondTheNextLeaf ? "k140" : written.Where(k => string.CompareOrdinal(k, bound) >= 0).ElementAt(4);
        Assert.That(string.CompareOrdinal(end, nextBound), endsBeyondTheNextLeaf ? Is.Positive : Is.Negative, "precondition: where the range ends");
        var deleted = form switch
        {
            "predicate" => await tree.DeleteRangeWherePredicateAsync(LatticePredicateTranslator.Translate<Row>(row => row.n == 1), from, end),
            "idempotency key" => await WithKeyAsync(() => tree.DeleteRangeAsync(from, end)),
            _ => await tree.DeleteRangeAsync(from, end),
        };

        var stillThere = new List<string>();
        foreach (var key in written) if (await tree.GetAsync(key) is not null) stillThere.Add(key);
        var inRange = written.Where(k => string.CompareOrdinal(k, from) >= 0 && string.CompareOrdinal(k, end) < 0).ToArray();
        Assert.Multiple(() =>
        {
            Assert.That(stillThere, Is.EqualTo(written.Except(inRange)), "exactly the range is gone");
            Assert.That(deleted, Is.EqualTo(inRange.Length), "the number of deleted keys");
        });
        s_shardRootIsSilent = false;
        await cluster.StopAllSilosAsync();

        static async Task<int> WithKeyAsync(Func<Task<int>> delete)
        {
            using (LatticeIdempotencyContext.With(LatticeIdempotencyKey.Fresh()))
                return await delete();
        }
    }

    private sealed record Row(int n);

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

    /// <summary>Lets the birth of a division's new leaf fail, after the division was recorded, or a shard root not answer its leaves.</summary>
    private sealed class Births : IIncomingGrainCallFilter
    {
        public Task Invoke(IIncomingGrainCallContext context) =>
            s_shardRootIsSilent && context.MethodName == nameof(IShardRootGrain.GetSamplingStatusAsync)
                ? throw new TimeoutException("the shard root did not answer") :
            s_failBirths && context.MethodName == nameof(IBPlusLeafGrain.InitializeSiblingAsync)
                ? throw new TimeoutException("the new leaf did not answer")
                : context.Invoke();
    }
}
