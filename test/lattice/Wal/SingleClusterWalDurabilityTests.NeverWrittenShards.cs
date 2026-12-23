using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.Wal;

public sealed partial class SingleClusterWalDurabilityTests
{
    /// <summary>
    /// Issue #6971: the leaf of a shard that was never written to holds the log back, whether
    /// the shard is in use or was dropped by a reshard of the empty tree. The collector's drives
    /// free such leaves.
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

        Assert.That(await BlockedLeavesAsync(id), Has.Count.GreaterThanOrEqualTo(Shards - 2), "precondition: every unwritten leaf blocks");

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
            for (; minutes < 25 && (gc.Trimmed == 0 || (await BlockedLeavesAsync(id)).Count > 0); minutes++)
            {
                var passes = gc.Passes;
                time.Advance(TimeSpan.FromMinutes(1));
                for (var wait = 0; wait < 100 && gc.Passes == passes; wait++)
                {
                    await Task.Delay(20);
                }

                await Task.Delay(300);
            }
        }
        finally
        {
            await scheduler.StopAsync(CancellationToken.None);
        }

        Assert.Multiple(async () =>
        {
            Assert.That(await BlockedLeavesAsync(id), Is.Empty, $"leaves that still hold the log back after {minutes} minutes");
            Assert.That(gc.Trimmed, Is.GreaterThan(0));
        });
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
        private long _trimmed;

        public int Passes => Volatile.Read(ref _passes);

        public long Trimmed => Interlocked.Read(ref _trimmed);

        public async Task<LatticeWalGcReport> RunOnceAsync(string treeName, CancellationToken cancellationToken = default)
        {
            var report = await inner.RunOnceAsync(treeName, cancellationToken);
            if (treeName == treeId)
            {
                Interlocked.Add(ref _trimmed, report.EntriesTrimmed);
                Interlocked.Increment(ref _passes);
            }

            return report;
        }
    }
}
