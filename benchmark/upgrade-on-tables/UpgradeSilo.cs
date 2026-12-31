using System.Net;
using System.Reflection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Orleans.Configuration;
using Orleans.Hosting;
using Orleans.Lattice.Storage.AzureTable;

namespace Orleans.Lattice.Benchmark.UpgradeOnTables;

/// <summary>One silo. It stops when its input ends, so that a driver on any system can stop it gracefully.</summary>
internal static class UpgradeSilo
{
    internal static async Task<int> RunAsync(int slot)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Logging.AddSimpleConsole(static o => { o.SingleLine = true; o.TimestampFormat = "HH:mm:ss.fff "; });
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.UseOrleans(silo =>
        {
            silo.Configure<ClusterOptions>(static o => { o.ClusterId = UpgradeStorage.Run; o.ServiceId = "upgrade"; });
            silo.ConfigureEndpoints(IPAddress.Loopback, 11311 + slot, 30311 + slot);
            silo.UseAzureStorageClustering(static o => { o.TableServiceClient = UpgradeStorage.Client(); o.TableName = UpgradeStorage.Members; });
            silo.UseAzureTableReminderService(static o => { o.TableServiceClient = UpgradeStorage.Client(); o.TableName = UpgradeStorage.Reminders; });
            silo.AddLattice(static (s, name) => s.AddAzureTableGrainStorage(name, (AzureTableStorageOptions o) =>
            {
                o.TableServiceClient = UpgradeStorage.Client();
                o.TableName = UpgradeStorage.State;
            }));
            silo.AddAzureTableWalStorage(static o => { o.ServiceClient = UpgradeStorage.Client(); o.TableName = UpgradeStorage.Log; });

            // The log is trimmed and leaves store snapshots within the minutes that a run takes, not once an hour.
            silo.ConfigureLattice(static o =>
            {
                o.WalGcInterval = TimeSpan.FromSeconds(30);
                o.WalGcMinInterval = TimeSpan.FromSeconds(15);
                o.WalGcStartupDelay = TimeSpan.FromSeconds(10);
                o.LeafSnapshotMaxCoverageLagSeconds = 20;
            });
        });
        using var host = builder.Build();
        await host.StartAsync();
        var library = typeof(ILattice).Assembly;
        Console.WriteLine($"[silo] ready {library.GetName().Version!.ToString(3)} {library.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion}");
        while (await Console.In.ReadLineAsync() is not null)
        {
        }

        Console.WriteLine($"[silo] stopping {DateTimeOffset.UtcNow:HH:mm:ss.fff}");
        await host.StopAsync(new CancellationTokenSource(TimeSpan.FromSeconds(90)).Token);
        Console.WriteLine($"[silo] stopped {DateTimeOffset.UtcNow:HH:mm:ss.fff}");
        return 0;
    }
}
