using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Storage;

namespace Orleans.Lattice.Tests.Wal;

public sealed partial class SingleClusterWalDurabilityTests
{
    /// <summary>
    /// Issue #6971: the leaf of a shard that was never written to holds the log back, whether
    /// the shard is in use or was dropped by a reshard of the empty tree. The reshard releases the
    /// shards it drops, and the collector's drives free the leaves of the others.
    /// </summary>
    [Test]
    public async Task A_tree_with_many_shards_that_were_never_written_to_starts_to_trim_its_log([Values] bool dropped)
    {
        const int Shards = 16;
        var id = $"sc-wal-unwritten-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = Shards });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        Assert.That(await tree.CountAsync(), Is.Zero, "a read gives every shard its leaf");
        if (dropped)
        {
            await tree.ReshardAsync(2);
        }

        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        foreach (var key in Enumerable.Range(0, 10_000).Select(i => $"k{i:D5}").Where(key => map.Resolve(key) < 2).Take(100))
        {
            await tree.SetAsync(key, Bytes("v"));
        }

        if (dropped)
        {
            await TestPoll.UntilAsync(async () => (await BlockedLeavesAsync(id)).Count <= 2, "the dropped shards to release the log", timeout: TimeSpan.FromMinutes(1));
        }
        else
        {
            Assert.That(await BlockedLeavesAsync(id), Has.Count.GreaterThanOrEqualTo(Shards - 2), "precondition: every unwritten leaf blocks");
            Assert.That(await HasLogBeenTrimmedAsync(id), Is.False, "precondition: nothing is trimmed meanwhile");
        }

        var services = RequireSiloServices();
        var gc = new CountingGc(services.GetRequiredService<ILatticeWalGc>(), id);
        var time = new VirtualTimeProvider();
        var scheduler = new LatticeWalGcScheduler(
            services.GetRequiredService<IGrainFactory>(),
            gc,
            new FixedLatticeOptionsMonitor(new LatticeOptions { WalGcInterval = TimeSpan.FromMinutes(1) }),
            NullLogger<LatticeWalGcScheduler>.Instance,
            time);
        await scheduler.StartAsync(CancellationToken.None);
        var minutes = 0;
        try
        {
            for (; minutes < 25 && (!await HasLogBeenTrimmedAsync(id) || (await BlockedLeavesAsync(id)).Count > 0); minutes++)
            {
                await PassAMinuteAsync(time, gc);
            }
        }
        finally
        {
            await scheduler.StopAsync(CancellationToken.None);
        }

        Assert.Multiple(async () =>
        {
            Assert.That(await BlockedLeavesAsync(id), Is.Empty, $"leaves that still hold the log back after {minutes} minutes");
            Assert.That(await HasLogBeenTrimmedAsync(id), Is.True, $"the log is trimmed after {minutes} minutes");
        });
    }

    /// <summary>
    /// Issue #7092: a leaf that nobody uses any more holds the log of its whole tree at what it last reported.
    /// The collector wakes such leaves, so each time the log is only held for a while.
    /// </summary>
    [Test]
    public async Task A_leaf_that_nobody_uses_any_more_does_not_hold_the_log_for_good()
    {
        var id = $"sc-wal-idle-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 2 });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        var byShard = Enumerable.Range(0, 1_000).Select(static i => $"k{i:D5}").ToLookup(map.Resolve);
        var idle = byShard[1].First();
        await tree.SetAsync(idle, Bytes("v"));
        await CloseLeafAsync(1, idle);

        var services = RequireSiloServices();
        var provider = services.GetRequiredService<IWalStorageProvider>();
        var partitions = (await services.GetRequiredService<LatticeOptionsResolver>().ResolveAsync(id)).WalPartitions;
        var gc = new CountingGc(services.GetRequiredService<ILatticeWalGc>(), id);
        var time = new VirtualTimeProvider();
        var scheduler = new LatticeWalGcScheduler(
            services.GetRequiredService<IGrainFactory>(),
            gc,
            new FixedLatticeOptionsMonitor(new LatticeOptions { WalGcInterval = TimeSpan.FromMinutes(1) }),
            NullLogger<LatticeWalGcScheduler>.Instance,
            time,
            leafStateStorage: services.GetRequiredKeyedService<IGrainStorage>(LatticeOptions.StorageProviderName));
        await scheduler.StartAsync(CancellationToken.None);
        try
        {
            for (var round = 0; round < 2; round++)
            {
                foreach (var key in byShard[0].Take(100))
                {
                    await tree.SetAsync(key, Bytes($"v{round}"));
                }

                // The leaf that is written to stores what it has, so that only the other one holds the log.
                await CloseLeafAsync(0, byShard[0].First());
                await tree.GetAsync(byShard[0].First());
                var heads = await Task.WhenAll(Enumerable.Range(0, partitions).Select(p => provider.GetHighestOffsetAsync(id, p, CancellationToken.None)));

                var minutes = 0;
                for (; minutes < 120 && await CountHeldPartitionsAsync(heads) > 0; minutes++)
                {
                    await PassAMinuteAsync(time, gc);
                }

                Assert.That(await CountHeldPartitionsAsync(heads), Is.Zero, $"partitions still held {minutes} minutes after round {round}");
            }
        }
        finally
        {
            await scheduler.StopAsync(CancellationToken.None);
        }

        Assert.That(await tree.GetAsync(idle), Is.EqualTo(Bytes("v")));

        async Task CloseLeafAsync(int shard, string key) =>
            await _cluster.Client.GetGrain<IBPlusLeafGrain>((await _cluster.Client.GetGrain<IShardRootGrain>($"{id}/{shard}").GetLeafIdForKeyAsync(key))!.Value).ForceDeactivateAsync();

        async Task<int> CountHeldPartitionsAsync(long[] heads)
        {
            var held = 0;
            for (var p = 0; p < partitions; p++)
            {
                var lowest = await provider.GetLowestOffsetAsync(id, p, CancellationToken.None);
                held += lowest >= 0 && lowest < heads[p] ? 1 : 0;
            }

            return held;
        }
    }

    /// <summary>Lets the collector's clock run for a minute and waits for the pass that is due then, if one is.</summary>
    private static async Task PassAMinuteAsync(VirtualTimeProvider time, CountingGc gc)
    {
        var passes = gc.Passes;
        time.Advance(TimeSpan.FromMinutes(1));
        await TestPoll.TryUntilAsync(() => gc.Passes != passes, TimeSpan.FromSeconds(2));

        // The pass counts once it has trimmed; it wakes leaves after that, which nothing reports. So this proves nothing: it only gives
        // them time, and the caller lets minutes pass until the log says that they are done.
        await Task.Delay(300);
    }

    /// <summary>
    /// Whether a collector has trimmed the tree's log. The silo runs one of its own on the real clock, and what that one trims
    /// first is not there for the one a test drives. So the log is asked, not a collector.
    /// </summary>
    private async Task<bool> HasLogBeenTrimmedAsync(string treeId)
    {
        var services = RequireSiloServices();
        var provider = services.GetRequiredService<IWalStorageProvider>();
        var partitions = (await services.GetRequiredService<LatticeOptionsResolver>().ResolveAsync(treeId)).WalPartitions;
        for (var partition = 0; partition < partitions; partition++)
        {
            var lowest = await provider.GetLowestOffsetAsync(treeId, partition, CancellationToken.None);
            if (lowest > 0 || (lowest < 0 && await provider.GetHighestOffsetAsync(treeId, partition, CancellationToken.None) >= 0))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>The leaves with a pin that names no offset.</summary>
    private async Task<HashSet<string>> BlockedLeavesAsync(string treeId)
    {
        var blocked = new HashSet<string>(StringComparer.Ordinal);
        foreach (var key in WalMaterialiserPinRouting.EnumerateReadKeys(
            treeId, WalMaterialiserPinRouting.ResolveShardCount(RequireSiloServices().GetService<IOptionsMonitor<LatticeOptions>>())))
        {
            var grain = _cluster.Client.GetGrain<IWalMaterialiserPinGrain>(key);
            var offsets = await grain.GetPinOffsetsAsync();
            foreach (var (consumer, frontier) in await grain.GetPinsAsync())
            {
                if (frontier <= HybridLogicalClock.Zero && (!offsets.TryGetValue(consumer, out var offset) || offset < 0))
                {
                    blocked.Add(consumer[..consumer.LastIndexOf('_')]);
                }
            }
        }

        return blocked;
    }

    private sealed class CountingGc(ILatticeWalGc inner, string treeId) : ILatticeWalGc
    {
        private int _passes;

        public int Passes => Volatile.Read(ref _passes);

        public async Task<LatticeWalGcReport> RunOnceAsync(string treeName, CancellationToken cancellationToken = default)
        {
            var report = await inner.RunOnceAsync(treeName, cancellationToken);
            if (treeName == treeId)
            {
                Interlocked.Increment(ref _passes);
            }

            return report;
        }
    }
}
