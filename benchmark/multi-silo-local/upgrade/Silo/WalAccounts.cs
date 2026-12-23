using System.Reflection;
using Azure.Data.Tables;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Orleans.Lattice.Storage.AzureTable;
using Orleans.Serialization;

namespace Orleans.Lattice.Benchmark.UpgradeSilo;

/// <summary>
/// Spreads the WAL partitions of every tree over several storage accounts: one Azurite uses a single
/// core, and a saturated one stalls every replay. The account depends on the partition number alone, so
/// every silo of every version picks the same one, for a tree and for its resized copy.
/// </summary>
/// <remarks>
/// It forwards every member of <see cref="IWalStorageProvider"/>, also those with a default body, so
/// the library sees what the Azure Table provider answers. No placement pin is involved: a resize
/// clears the pin of the tree it replaces.
/// </remarks>
public class WalAccounts : DispatchProxy
{
    private IWalStorageProvider[] _accounts = [];

    /// <summary>One provider per connection, behind a single one.</summary>
    internal static IWalStorageProvider Create(IServiceProvider services, IEnumerable<string> connections, Action<TableClientOptions>? configure) =>
        Create([.. connections.Select(connection => new AzureTableWalStorageProvider(
            Options.Create(new AzureTableWalStorageOptions { ConnectionString = connection, ConfigureClientOptions = configure }),
            services.GetRequiredService<Serializer<WalRecord>>(),
            services.GetService<IWalSaturationSignal>(),
            services.GetServices<ILatticeCompressor>()))]);

    /// <summary>These providers behind a single one.</summary>
    internal static IWalStorageProvider Create(IWalStorageProvider[] accounts)
    {
        var router = Create<IWalStorageProvider, WalAccounts>();
        ((WalAccounts)router)._accounts = accounts;
        return router;
    }

    /// <inheritdoc />
    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        // Every member that touches a log starts with the tree and the partition.
        var account = args is [string, int partition, ..] ? partition % _accounts.Length : 0;
        return targetMethod!.Invoke(_accounts[account], BindingFlags.DoNotWrapExceptions, binder: null, args, culture: null);
    }
}
