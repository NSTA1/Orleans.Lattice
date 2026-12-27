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
/// Issue #7080, with a real division and a real opening: a counter with two writers moves to a new leaf that
/// opens again before it has stored a snapshot. The leaf chooses itself where it starts to read the log. A record of
/// another shard between the two increases that an older build logged, and so without saying whose it is, holds the old
/// leaf's position there until the leaf has read it, and so the new
/// leaf's start.
/// </summary>
[TestFixture, Category("Integration"), NonParallelizable]
public sealed class CounterInDividedLeafIntegrationTests
{
    private static readonly InMemoryWalStorageProvider SharedWal = new();
    private const string Counter = "k500";
    private static readonly ConcurrentDictionary<GrainId, string?> s_high = new();
    private static readonly ConcurrentQueue<(string Leaf, long From)> s_reads = new();
    private static volatile string? s_keepsSnapshots;

    [OneTimeSetUp] public void Up() => ProcessScopeMemoryGrainStorage.Reset();

    [OneTimeTearDown] public void Down() => ProcessScopeMemoryGrainStorage.Reset();

    [Test]
    public async Task Counter_keeps_both_writers_amounts([Values("a", "z")] string firstWriter, [Values] bool oldLeafReadBetween, [Values] bool olderBuildWroteBetween, [Values] bool logTrimmed)
    {
        s_keepsSnapshots = null;
        s_reads.Clear();
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<Configurator>();
        await using var cluster = builder.Build();
        await cluster.DeployAsync();
        await cluster.WaitForAppendFenceGateAsync();
        var id = $"divided-{Guid.NewGuid():N}";
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 2, MaxLeafKeys = 16, MaxInternalChildren = 16, WalPartitions = 1 });
        var tree = cluster.Client.GetGrain<ILattice>(id);
        var map = ShardMap.CreateDefault(LatticeConstants.DefaultVirtualShardCount, 2);
        int ShardOf(string key) => map.Slots[ShardMap.GetVirtualSlot(key, map.VirtualShardCount)];
        string InShardOfTheCounter(string prefix) =>
            Enumerable.Range(0, 100).Select(n => $"{prefix}{n:D2}").First(key => ShardOf(key) == ShardOf(Counter));
        var shard = cluster.Client.GetGrain<IShardRootGrain>($"{id}/{ShardOf(Counter)}");
        for (var i = 0; i < 12; i++)
            await tree.SetAsync(InShardOfTheCounter($"k{i * 50 + 1:D3}"), [1]);
        var oldId = (await shard.GetLeftmostLeafIdAsync())!.Value;
        var oldLeaf = cluster.Client.GetGrain<IBPlusLeafGrain>(oldId);
        s_keepsSnapshots = oldId.GetGuidKey().ToString("N");

        await tree.GCounter(Counter).IncrementAsync(firstWriter, 5);
        if (oldLeafReadBetween)
        {
            await oldLeaf.DriveStarvedCheckpointAsync();
            await oldLeaf.CaptureSnapshotAsync();
        }

        if (olderBuildWroteBetween)
            await cluster.Client.GetGrain<IWalShardGrain>($"{id}/0").AppendAsync(
                new WalRecord
                {
                    TreeId = id, Op = MutationKind.Set, Key = Enumerable.Range(0, 100).Select(n => $"k{n}").First(key => ShardOf(key) != ShardOf(Counter)), Value = [3],
                    Timestamp = new() { WallClockTicks = DateTime.UtcNow.Ticks }, ShardIndex = 1 - ShardOf(Counter),
                }, CancellationToken.None);
        await tree.GCounter(Counter).IncrementAsync("m", 9);
        string? high = null;
        for (var i = 0; high is null && i < 40; i++)
        {
            await tree.SetAsync(InShardOfTheCounter($"k{i + 2:D3}a"), [2]);
            await Task.Delay(50);
            high = s_high.GetValueOrDefault(oldId);
        }

        Assert.That(high is not null && string.CompareOrdinal(Counter, high) >= 0, Is.True, "precondition: the counter has moved to a new leaf");
        for (var i = 0; i < 100 && (await oldLeaf.GetNextSiblingAsync()) is null; i++)
            await Task.Delay(50);
        var newId = (await oldLeaf.GetNextSiblingAsync())!.Value;
        var newLeaf = cluster.Client.GetGrain<IBPlusLeafGrain>(newId);
        Assert.That(await ReadAsync(), Is.EqualTo(14), "before the new leaf opens again");

        var services = ((InProcessSiloHandle)cluster.Primary!).SiloHost.Services;
        var trimmed = 0L;
        if (logTrimmed)
        {
            await oldLeaf.DriveStarvedCheckpointAsync();
            await oldLeaf.CaptureSnapshotAsync();
            for (var i = 0; i < 3; i++)
                trimmed += (await services.GetRequiredService<ILatticeWalGc>().RunOnceAsync(id)).EntriesTrimmed;
        }

        var tail = -1L;
        await foreach (var e in services.GetRequiredService<IWalStorageProvider>().ReadAsync(id, 0, -1, 1, CancellationToken.None))
            tail = e.Offset;
        var answer = $"DIVIDED firstWriter={firstWriter} readBetween={oldLeafReadBetween} olderBuild={olderBuildWroteBetween} trimmed={logTrimmed} ({trimmed}, oldest {tail})";
        var wrong = false;
        long? start = null;
        for (var opening = 1; opening <= 2; opening++)
        {
            s_reads.Clear();
            await newLeaf.ForceDeactivateAsync();
            await Task.Delay(1500);
            var read = await ReadAsync();
            wrong |= read != 14;
            var from = s_reads.Where(r => r.Leaf == newId.GetGuidKey().ToString("N")).Select(r => r.From).ToList();
            start ??= from.Count > 0 ? from[0] : null;
            answer += $", opening {opening}: starts after {(from.Count > 0 ? from[0].ToString() : "?")}, counter {read}";
        }

        var increases = new List<long>();
        await foreach (var e in services.GetRequiredService<IWalStorageProvider>().ReadAsync(id, 0, -1, 1000, CancellationToken.None))
            if (e.Mutation.Key == Counter)
            {
                answer += $" | #{e.Offset} {(e.Mutation.IsMerge ? "handed over" : "increase")} @{e.Mutation.Timestamp}";
                if (!e.Mutation.IsMerge)
                    increases.Add(e.Offset);
            }

        TestContext.Out.WriteLine(answer);
        if (oldLeafReadBetween && olderBuildWroteBetween && !logTrimmed)
            Assert.That(start >= increases[0] && start < increases[1], Is.True, $"precondition: the new leaf starts between the increases. {answer}");
        Assert.That(wrong, Is.False, answer);

        async Task<long> ReadAsync()
        {
            for (var tries = 0; ; tries++)
            {
                // From the leaf itself: a read of the tree can be answered from the leaf's cache, and nothing would open.
                try { return ((GCounter)CrdtShape.ForGCounter().DeserializeState((await newLeaf.GetAsync(Counter))!)).Value; }
                catch (Exception) when (tries < 20) { await Task.Delay(300); }
            }
        }
    }

    private sealed class Configurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.Services.AddKeyedSingleton<IGrainStorage>(name, (_, _) => new Storage()));
            siloBuilder.AddWalStorage(_ => SharedWal);
            siloBuilder.AddWalCursorRegistry();
            siloBuilder.AddLatticeWalGc();
            siloBuilder.ConfigureLattice(o =>
            {
                o.WalGcInterval = TimeSpan.Zero;
                o.LeafCheckpointStallCheckIntervalSeconds = 3600;
            });
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddIncomingGrainCallFilter<StartsOfReading>();
        }
    }

    /// <summary>No snapshot of the new leaf is stored, and the test is told a leaf's range.</summary>
    private sealed class Storage : IGrainStorage
    {
        private readonly ProcessScopeMemoryGrainStorage _inner = new();
        public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => _inner.ReadStateAsync(stateName, grainId, grainState);
        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => _inner.ClearStateAsync(stateName, grainId, grainState);
        public async Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            if (grainState.State is LeafSnapshotBlob && s_keepsSnapshots is { } old && !grainId.Key.ToString()!.Contains(old, StringComparison.OrdinalIgnoreCase))
                throw new TimeoutException("the snapshot was not saved");
            await _inner.WriteStateAsync(stateName, grainId, grainState);
            if (grainState.State is LeafNodeState row) s_high[grainId] = row.HighKeyExclusive;
        }
    }

    private sealed class StartsOfReading : IIncomingGrainCallFilter
    {
        public Task Invoke(IIncomingGrainCallContext context)
        {
            if (context.Grain is ILeafReplayCoordinatorGrain && context.ImplementationMethod.Name == "ReadSliceAsync" && context.SourceId is { } caller
                && context.Request.GetArgumentCount() > 0 && context.Request.GetArgument(0) is long from)
                s_reads.Enqueue((caller.Key.ToString()!, from));
            return context.Invoke();
        }
    }
}
