using System.Globalization;
using System.Net;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Orleans.Configuration;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Runtime;

namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>
/// Looks at a key that was answered wrongly from every side at once: each silo's router and leaf
/// cache, the owning leaf, any other leaf of its shard that holds a row for it, prepared writes,
/// and the log of both the current and the original physical tree.
/// </summary>
internal sealed class OracleProbe : IAsyncDisposable
{
    private const int GatewayPort = 30000;
    private readonly IGrainFactory _grains;
    private readonly string _tree;
    private readonly List<(string Silo, IHost Host)> _silos;

    private OracleProbe(IGrainFactory grains, string tree, List<(string, IHost)> silos) => (_grains, _tree, _silos) = (grains, tree, silos);

    /// <summary>Connects one client to each silo, so that a call is answered by that silo's own router and cache.</summary>
    public static async Task<OracleProbe> ConnectAsync(IGrainFactory grains, string tree, string clusterId)
    {
        ArgumentNullException.ThrowIfNull(grains);
        var silos = new List<(string, IHost)>();
        foreach (var member in await grains.GetGrain<IManagementGrain>(0).GetDetailedHosts(onlyActive: true).ConfigureAwait(false))
        {
            var builder = Host.CreateApplicationBuilder();
            builder.Logging.ClearProviders();
            builder.UseOrleansClient(client =>
            {
                client.Configure<ClusterOptions>(o => { o.ClusterId = clusterId; o.ServiceId = "upgrade"; });
                client.UseStaticClustering(new IPEndPoint(member.SiloAddress.Endpoint.Address, GatewayPort));
            });
            var host = builder.Build();
            await host.StartAsync().ConfigureAwait(false);
            silos.Add((member.SiloName, host));
        }

        return new OracleProbe(grains, tree, silos);
    }

    /// <summary>Prints what every side says about each of <paramref name="keys"/>; the logs only when <paramref name="withLog"/>.</summary>
    public async Task PrintAsync(IReadOnlyCollection<string> keys, bool withLog)
    {
        ArgumentNullException.ThrowIfNull(keys);
        var routing = await _grains.GetGrain<ILattice>(_tree).GetRoutingAsync(forceRefresh: true).ConfigureAwait(false);
        foreach (var key in keys)
        {
            Say($"probe key={key} at={DateTime.UtcNow:HH:mm:ss.fff} currentTree={routing.PhysicalTreeId} mapVersion={routing.Map.Version}");
            var shard = $"{routing.PhysicalTreeId}/{routing.Map.Resolve(key)}";
            var owner = await TryAsync("owner", () => _grains.GetGrain<IShardRootGrain>(shard).GetLeafIdForKeyAsync(key)).ConfigureAwait(false);
            foreach (var (silo, host) in _silos)
            {
                var client = host.Services.GetRequiredService<IClusterClient>();
                var lattice = client.GetGrain<ILattice>(_tree);
                await TryAsync("silo", async () =>
                {
                    var held = await lattice.GetRoutingAsync(forceRefresh: false).ConfigureAwait(false);
                    var read = OracleModel.VersionOf(key, await lattice.GetAsync(key).ConfigureAwait(false));
                    var cached = owner is { } leaf ? OracleModel.VersionOf(key, await client.GetGrain<ILeafCacheGrain>(leaf.ToString()).GetAsync(key).ConfigureAwait(false)) : -2;
                    Say($"  silo={silo} router={held.PhysicalTreeId}/{held.Map.Resolve(key)} mapVersion={held.Map.Version} read={read} leafCache={cached}");
                    return true;
                }).ConfigureAwait(false);
            }

            if (owner is { } id)
            {
                await TryAsync("leaf", () => PrintLeafAsync(key, shard, id)).ConfigureAwait(false);
            }

            await TryAsync("original", async () =>
            {
                var original = $"{_tree}/{routing.Map.Resolve(key)}";
                Say($"  original shard={original} {await RowsInShardAsync(original, key, except: null).ConfigureAwait(false)}");
                return true;
            }).ConfigureAwait(false);
        }

        // Reading both logs takes minutes on a slow store, so it comes after every look at the cluster.
        if (withLog)
        {
            foreach (var (key, text) in await LogAsync([routing.PhysicalTreeId, _tree], keys).ConfigureAwait(false))
            {
                Say($"  log key={key} {text}");
            }
        }
    }

    private async Task<bool> PrintLeafAsync(string key, string shard, GrainId id)
    {
        var leaf = _grains.GetGrain<IBPlusLeafGrain>(id);
        var range = (await leaf.GetKeyRangeAndNextSiblingAsync().ConfigureAwait(false)).KeyRange;
        var slots = await SlotsAsync().ConfigureAwait(false);
        var pending = (await leaf.GetPendingMutationsForSlotsAsync([ShardMap.GetVirtualSlot(key, slots)], slots).ConfigureAwait(false)).Where(p => p.Key == key).ToList();
        Say($"  leaf={id} shard={shard} range=[{range.LowKeyInclusive},{range.HighKeyExclusive}) read={OracleModel.VersionOf(key, await leaf.GetAsync(key).ConfigureAwait(false))} row={Row(key, await leaf.GetRawEntryAsync(key).ConfigureAwait(false))} pending={pending.Count}");
        foreach (var p in pending)
        {
            var status = await TxRegistryRouting.GetRegistry(_grains, _tree, p.TransactionId).GetRecordedStatusAsync(p.TransactionId).ConfigureAwait(false);
            Say($"  pending tx={p.TransactionId:N} version={OracleModel.VersionOf(key, p.Value)} stamp={Time(p.Timestamp)} original={p.StampIsOriginal} supersededByRow={p.SupersededByRow} recorded={status}");
        }

        Say($"  other leaves of the shard: {await RowsInShardAsync(shard, key, except: id).ConfigureAwait(false)}");
        return true;

        async Task<int> SlotsAsync() => (await _grains.GetGrain<ILattice>(_tree).GetRoutingAsync().ConfigureAwait(false)).Map.VirtualShardCount;
    }

    private async Task<string> RowsInShardAsync(string shard, string key, GrainId? except)
    {
        var found = new List<string>();
        for (var next = await _grains.GetGrain<IShardRootGrain>(shard).GetLeftmostLeafIdAsync().ConfigureAwait(false); next is { } id;)
        {
            var leaf = _grains.GetGrain<IBPlusLeafGrain>(id);
            if (id != except)
            {
                // Asked for a key it does not own, a leaf answers with its neighbour's row, so its own rows are listed.
                var range = (await leaf.GetKeyRangeAndNextSiblingAsync().ConfigureAwait(false)).KeyRange;
                var row = OracleChecks.IsInRange(range, key)
                    ? await leaf.GetRawEntryAsync(key).ConfigureAwait(false)
                    : (await leaf.GetLiveRawEntriesAndNextSiblingAsync().ConfigureAwait(false)).Entries.Where(e => e.Key == key).Select(static e => (LwwEntry?)e).FirstOrDefault();
                if (row is { } own)
                {
                    found.Add($"{id} range=[{range.LowKeyInclusive},{range.HighKeyExclusive}) {Row(key, own)}");
                }
            }

            next = await leaf.GetNextSiblingAsync().ConfigureAwait(false);
        }

        return found.Count == 0 ? "no row" : string.Join("; ", found);
    }

    private async Task<List<(string Key, string Text)>> LogAsync(IEnumerable<string> physicalTrees, IReadOnlyCollection<string> keys)
    {
        var found = new List<(string, string)>();
        foreach (var tree in physicalTrees.Distinct(StringComparer.Ordinal))
        {
            for (var partition = 0; partition < LatticeOptions.DefaultWalPartitions; partition++)
            {
                var wal = _grains.GetGrain<IWalShardGrain>($"{tree}/{partition}");
                await TryAsync("log", async () =>
                {
                    await foreach (var entry in OracleDurability.ReadLogAsync(wal).ConfigureAwait(false))
                    {
                        var record = entry.Entry;
                        var text = $"{(tree == _tree ? "original" : "current")}/{partition}@{entry.Sequence} {record.Op} [{record.Key},{record.EndExclusiveKey}) shard={record.ShardIndex} stamp={Time(record.Timestamp)} migrated={record.IsMigrated} prepared={record.IsPrepared} tx={record.TransactionId:N}";
                        found.AddRange(keys.Where(key => record.EndExclusiveKey is null
                            ? record.Key == key
                            : string.CompareOrdinal(record.Key, key) <= 0 && string.CompareOrdinal(key, record.EndExclusiveKey) < 0).Select(key => (key, text)));
                    }

                    return true;
                }).ConfigureAwait(false);
            }
        }

        return found;
    }

    private static string Row(string key, LwwEntry? row) =>
        row is { } r ? $"(version={(r.IsTombstone ? "tombstone" : OracleModel.VersionOf(key, r.Value).ToString(CultureInfo.InvariantCulture))} stamp={Time(r.Timestamp)})" : "none";

    private static string Time(HybridLogicalClock stamp) => string.Create(CultureInfo.InvariantCulture, $"{new DateTime(stamp.WallClockTicks):HH:mm:ss.fffffff}:{stamp.Counter}");

    private static void Say(string line) => Console.WriteLine("[oracle] " + line);

    /// <summary>A side that cannot answer is part of the finding, so it is printed and the probe goes on.</summary>
    private static async Task<T?> TryAsync<T>(string what, Func<Task<T>> ask)
    {
        try
        {
            return await ask().ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            Say($"  {what} did not answer: {ex.GetType().Name}: {ex.Message.Split('\n')[0]}");
            return default;
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        foreach (var (_, host) in _silos)
        {
            await host.StopAsync().ConfigureAwait(false);
            host.Dispose();
        }
    }
}
