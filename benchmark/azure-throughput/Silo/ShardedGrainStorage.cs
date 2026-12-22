// Benchmark-only grain storage spread across several Azure Table accounts.
//
// Every Lattice grain persists through the one provider named
// LatticeOptions.StorageProviderName, so a host that wants grain state on
// more than one account needs a provider that spreads that one name. Neither
// Lattice nor Orleans ships one. A real Azure Table account serves many
// concurrent requests, but the local multi-silo rig's Azurite is
// single-threaded: one instance carrying every saga checkpoint, registry row
// and shard-root write saturated at about one core and bounded the saga
// workloads' local throughput. This provider routes each grain, by its id,
// to one of several Azure Table providers, so the rig can give grain state
// as many Azurite instances as the WAL already has.
//
// Routing is a pure function of the grain id, so a grain's reads, writes and
// clears always reach the same account and each underlying provider keeps
// enforcing ETags exactly as before; Lattice's start-up fencing probe still
// sees a provider that rejects a stale write.

using Azure.Data.Tables;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Configuration;
using Orleans.Hosting;
using Orleans.Runtime;
using Orleans.Runtime.Hosting;
using Orleans.Storage;

namespace VehicleFleetSimulator.AzureThroughput.Silo;

internal sealed class ShardedGrainStorage(IReadOnlyList<IGrainStorage> shards) : IGrainStorage
{
    internal IGrainStorage ShardFor(GrainId grainId) =>
        shards[(int)(grainId.GetUniformHashCode() % (uint)shards.Count)];

    public Task ReadStateAsync<T>(string grainType, GrainId grainId, IGrainState<T> grainState)
        => ShardFor(grainId).ReadStateAsync(grainType, grainId, grainState);

    public Task WriteStateAsync<T>(string grainType, GrainId grainId, IGrainState<T> grainState)
        => ShardFor(grainId).WriteStateAsync(grainType, grainId, grainState);

    public Task ClearStateAsync<T>(string grainType, GrainId grainId, IGrainState<T> grainState)
        => ShardFor(grainId).ClearStateAsync(grainType, grainId, grainState);
}

internal static class ShardedGrainStorageExtensions
{
    /// <summary>
    /// Registers one Azure Table grain storage provider per connection string and
    /// exposes them, spread by grain id, under each of <paramref name="names"/>.
    /// </summary>
    public static ISiloBuilder AddShardedAzureTableGrainStorage(
        this ISiloBuilder builder,
        IReadOnlyList<string> connectionStrings,
        string tableName,
        params string[] names)
    {
        ArgumentOutOfRangeException.ThrowIfZero(connectionStrings.Count);
        var shardNames = new string[connectionStrings.Count];
        for (var i = 0; i < connectionStrings.Count; i++)
        {
            var connection = connectionStrings[i];
            shardNames[i] = $"bench-grain-state-{i}";
            builder.AddAzureTableGrainStorage(shardNames[i], (AzureTableStorageOptions o) =>
            {
                o.TableServiceClient = new TableServiceClient(connection, StorageCallCensus.ClientOptionsFor("state"));
                o.TableName = tableName;
            });
        }

        return builder.ConfigureServices(services =>
        {
            foreach (var name in names)
            {
                services.AddGrainStorage(name, (sp, _) => new ShardedGrainStorage(
                    [.. shardNames.Select(shard => sp.GetRequiredKeyedService<IGrainStorage>(shard))]));
            }
        });
    }
}
