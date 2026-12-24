using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// An open leaf reports its clock before it saves the snapshot that holds its latest writes (issue
/// #7051). A trim in between must not remove them: after a crash nothing else has them.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class TrimBeforeSnapshotIntegrationTests
{
    private const int Partitions = 2;
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);
    private static HeldSnapshotStorage s_storage = new();
    private static InMemoryWalStorageProvider s_wal = new();

    [Test]
    public async Task Acknowledged_write_survives_a_trim_and_a_crash_before_its_first_snapshot([Values] bool saveFails)
    {
        (s_storage, s_wal) = (new() { Fails = saveFails }, new());
        var treeId = $"trim-before-snapshot-{Guid.NewGuid():N}";
        string own;
        await using (var first = await DeployAsync())
        {
            await first.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
                .RegisterAsync(treeId, new TreeRegistryEntry { ShardCount = 2, WalPartitions = Partitions });
            var tree = first.Client.GetGrain<ILattice>(treeId);
            var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
            string[] Keys(int shard, int partition, string name) => [.. Enumerable.Range(0, 100_000).Select(i => $"{name}{i:D5}")
                .Where(k => map.Resolve(k) == shard && WalPartitionHash.Compute(k, Partitions) == partition).Take(20)];

            var services = ((InProcessSiloHandle)first.Primary!).SiloHost.Services;
            async Task<HybridLogicalClock> ClockAsync(string leaf) =>
                (await services.GetRequiredService<IWalCursorRegistry>().SnapshotAsync(treeId, CancellationToken.None))
                    .Where(c => c.ConsumerId.Contains(leaf, StringComparison.Ordinal) && c.ConsumerId.EndsWith("_1", StringComparison.Ordinal))
                    .Select(c => c.Cursor).FirstOrDefault();

            // The leaf of shard 1 holds nothing in partition 1, and says so.
            await tree.SetAsync(Keys(1, 0, "a")[0], "a"u8.ToArray());
            var leafId = (await first.Client.GetGrain<IShardRootGrain>($"{treeId}/1").GetLeftmostLeafIdAsync())!.Value.Key.ToString()!;
            await UntilAsync(async () => await ClockAsync(leafId) > HybridLogicalClock.Zero, "the leaf reported a clock");
            await UntilAsync(async () => await EmptyPinAsync(services, treeId, leafId), "its pin says that it holds nothing in partition 1");

            s_storage.HoldsBack = leafId;
            own = Keys(1, 1, "own")[0];
            await tree.SetAsync(own, "acknowledged"u8.ToArray());
            var (offset, stamp) = (-1L, HybridLogicalClock.Zero);
            await foreach (var entry in s_wal.ReadAsync(treeId, 1, -1, 1000, CancellationToken.None))
            {
                if (entry.Mutation.Key == own)
                    (offset, stamp) = (entry.Offset, entry.Mutation.Timestamp);
            }

            // Another leaf writes on in that partition until its position has passed the write.
            var others = Keys(0, 1, "b");
            var written = 0;
            var gc = services.GetRequiredService<ILatticeWalGc>();
            async Task<bool> ReportedAboveAsync()
            {
                await tree.SetAsync(others[written++ % others.Length], "b"u8.ToArray());
                return await ClockAsync(leafId) >= stamp && await PositionAsync(services, treeId, leafId) >= offset;
            }

            await UntilAsync(ReportedAboveAsync, "the leaf reported a clock above its write, and the other leaf passed it");
            Assert.That(s_storage.Saved, Is.False, "precondition: no snapshot holds the write");
            await gc.RunOnceAsync(treeId);
            await first.KillSiloAsync(first.Primary!);
        }

        s_storage.HoldsBack = null;
        await using var second = await DeployAsync();
        Assert.That(
            await second.Client.GetGrain<ILattice>(treeId).GetAsync(own) is { } value ? Encoding.UTF8.GetString(value) : "absent",
            Is.EqualTo("acknowledged"));
        await second.StopAllSilosAsync();
    }

    /// <summary>A leaf that is written to, but holds nothing in partition 1, does not keep that partition's log.</summary>
    [Test]
    public async Task Log_still_shrinks_while_an_open_leaf_holds_nothing_in_the_partition()
    {
        (s_storage, s_wal) = (new(), new());
        var treeId = $"trim-before-snapshot-{Guid.NewGuid():N}";
        await using var cluster = await DeployAsync();
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(treeId, new TreeRegistryEntry { ShardCount = 2, WalPartitions = Partitions });
        var tree = cluster.Client.GetGrain<ILattice>(treeId);
        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        string KeyIn(int shard, int partition) => Enumerable.Range(0, 100_000).Select(i => $"k{i:D5}")
            .First(k => map.Resolve(k) == shard && WalPartitionHash.Compute(k, Partitions) == partition);
        var (elsewhere, here) = (KeyIn(1, 0), KeyIn(0, 1));
        var services = ((InProcessSiloHandle)cluster.Primary!).SiloHost.Services;

        for (var round = 0; round < 3; round++)
        {
            await tree.SetAsync(here, "h"u8.ToArray());
            var newest = -1L;
            await foreach (var entry in s_wal.ReadAsync(treeId, 1, -1, 10_000, CancellationToken.None))
                newest = entry.Offset;
            await UntilAsync(
                async () =>
                {
                    await tree.SetAsync(elsewhere, "e"u8.ToArray());
                    await tree.SetAsync(here, "h"u8.ToArray());
                    await services.GetRequiredService<ILatticeWalGc>().RunOnceAsync(treeId);
                    await foreach (var entry in s_wal.ReadAsync(treeId, 1, -1, 1, CancellationToken.None))
                        return entry.Offset > newest;
                    return true;
                },
                $"round {round}: the log is trimmed past record {newest}");
        }

        var leafId = (await cluster.Client.GetGrain<IShardRootGrain>($"{treeId}/1").GetLeftmostLeafIdAsync())!.Value.Key.ToString()!;
        Assert.That(await EmptyPinAsync(services, treeId, leafId), Is.True, "precondition: the open leaf held nothing in the partition");
        await cluster.StopAllSilosAsync();
    }

    private static async Task UntilAsync(Func<Task<bool>> met, string expected)
    {
        for (var deadline = Environment.TickCount64 + (long)Limit.TotalMilliseconds; !await met(); await Task.Delay(50))
            Assert.That(Environment.TickCount64, Is.LessThan(deadline), $"not within {Limit}: {expected}");
    }

    private static async Task<bool> EmptyPinAsync(IServiceProvider services, string treeId, string leaf)
    {
        foreach (var (consumer, clock, offset) in await PinsAsync(services, treeId))
        {
            if (consumer.Contains(leaf, StringComparison.Ordinal))
                return clock > HybridLogicalClock.Zero && offset < 0;
        }

        return false;
    }

    /// <summary>The lowest position the other leaves have in partition 1.</summary>
    private static async Task<long> PositionAsync(IServiceProvider services, string treeId, string leaf) =>
        (await PinsAsync(services, treeId)).Where(p => !p.Consumer.Contains(leaf, StringComparison.Ordinal))
            .Select(p => p.Offset).DefaultIfEmpty(-1).Min();

    private static async Task<List<(string Consumer, HybridLogicalClock Clock, long Offset)>> PinsAsync(IServiceProvider services, string treeId)
    {
        var pins = new List<(string, HybridLogicalClock, long)>();
        foreach (var key in WalMaterialiserPinRouting.EnumerateReadKeys(treeId, LatticeOptions.DefaultWalMaterialiserPinShards))
        {
            var grain = services.GetRequiredService<IGrainFactory>().GetGrain<IWalMaterialiserPinGrain>(key);
            var (offsets, clocks) = (await grain.GetPinOffsetsAsync(), await grain.GetPinsAsync());
            pins.AddRange(offsets.Where(p => p.Key.EndsWith("_1", StringComparison.Ordinal)).Select(p => (p.Key, clocks[p.Key], p.Value)));
        }

        return pins;
    }

    private static async Task<TestCluster> DeployAsync()
    {
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        var cluster = builder.Build();
        await cluster.DeployAsync();
        return cluster;
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.Services.AddKeyedSingleton<IGrainStorage>(name, (_, _) => s_storage));
            siloBuilder.AddWalStorage(_ => s_wal);
            siloBuilder.AddWalCursorRegistry();
            siloBuilder.AddLatticeWalGc();
            siloBuilder.ConfigureLattice(o =>
            {
                o.WalGcInterval = TimeSpan.Zero;
                o.LeafSnapshotMaxCoverageLagSeconds = 2;
            });
            siloBuilder.UseInMemoryReminderService();
        }
    }

    /// <summary>Storage that outlives a silo and fails, or never answers, one leaf's snapshot saves.</summary>
    private sealed class HeldSnapshotStorage : IGrainStorage
    {
        private readonly EnumerableMemoryGrainStorage _inner = new();

        public bool Fails { get; init; }

        public string? HoldsBack { get; set; }

        public bool Saved { get; private set; }

        public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
            _inner.ReadStateAsync(stateName, grainId, grainState);

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
            _inner.ClearStateAsync(stateName, grainId, grainState);

        public async Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            if (stateName == "leaf-snapshot" && HoldsBack is { } leaf && grainId.ToString().Contains(leaf, StringComparison.Ordinal))
            {
                if (Fails)
                    throw new TimeoutException("not saved");
                await Task.Delay(TimeSpan.FromSeconds(20));
                Saved = true;
            }

            await _inner.WriteStateAsync(stateName, grainId, grainState);
        }
    }
}