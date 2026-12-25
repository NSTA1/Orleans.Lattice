// One silo of the rolling-upgrade test (#6949). See ../README.md.

using System.Net;
using System.Net.Sockets;
using System.Reflection;
using Azure.Core;
using Azure.Data.Tables;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Configuration;
using Orleans.Hosting;
using Orleans.Lattice;
using Orleans.Lattice.Benchmark.UpgradeSilo;
using Orleans.Lattice.Storage.AzureTable;
using Orleans.Storage;

static string Require(string name) =>
    Environment.GetEnvironmentVariable(name) is { Length: > 0 } value ? value : throw new InvalidOperationException($"{name} is not set.");

static string[] List(string name) =>
    (Environment.GetEnvironmentVariable(name) ?? "").Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

var stateConnection = Require("UPGRADE_STATE_CONN");
var walConnection = Require("UPGRADE_WAL_CONN");
// Separated by '|', because a connection string contains ';'.
var extraWalConnections = (Environment.GetEnvironmentVariable("UPGRADE_WAL_EXTRA_CONNS") ?? "").Split('|', StringSplitOptions.RemoveEmptyEntries);
IWalStorageProvider? walAccounts = null;
var library = typeof(ILattice).Assembly;
Console.WriteLine($"[silo] name={Require("UPGRADE_SILO_NAME")} library={library.GetName().Version!.ToString(3)} informational={library.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion}");

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.ClearProviders();
builder.Logging.AddSimpleConsole(static o => { o.SingleLine = true; o.TimestampFormat = "HH:mm:ss "; });
builder.Logging.SetMinimumLevel(LogLevel.Warning);
foreach (var category in List("UPGRADE_LOG_INFORMATION"))
{
    builder.Logging.AddFilter(category, LogLevel.Information);
}

foreach (var category in List("UPGRADE_LOG_DEBUG"))
{
    builder.Logging.AddFilter(category, LogLevel.Debug);
}

var counterInterval = int.TryParse(Environment.GetEnvironmentVariable("UPGRADE_LOG_COUNTERS_SEC"), out var every) ? every : 60;
using var counters = new CounterLog(List("UPGRADE_LOG_COUNTERS").ToHashSet(StringComparer.Ordinal), TimeSpan.FromSeconds(counterInterval));
var recordTo = Environment.GetEnvironmentVariable("UPGRADE_RECORD_WRITES") ?? "";
if (recordTo.Length > 0)
{
    Directory.CreateDirectory(recordTo);
}

await using var stateWrites = recordTo.Length > 0 ? new TableWriteLog(Path.Combine(recordTo, $"state-{DateTime.UtcNow:HHmmss}.gz")) : null;
await using var walWrites = recordTo.Length > 0 ? new TableWriteLog(Path.Combine(recordTo, $"wal-{DateTime.UtcNow:HHmmss}.gz")) : null;
Action<TableClientOptions>? walOptions = walWrites is null ? null : o => o.AddPolicy(walWrites, HttpPipelinePosition.PerRetry);
var stateOptions = new TableClientOptions();
if (stateWrites is not null)
{
    stateOptions.AddPolicy(stateWrites, HttpPipelinePosition.PerRetry);
}

var holdDivision = Environment.GetEnvironmentVariable("UPGRADE_HOLD_DIVISION") is "1";
var refuseFirstSnapshots = Environment.GetEnvironmentVariable("UPGRADE_REFUSE_FIRST_SNAPSHOTS") is "1";
var productDefaults = Environment.GetEnvironmentVariable("UPGRADE_PRODUCT_DEFAULTS") is "1";
var autoStructure = Environment.GetEnvironmentVariable("UPGRADE_AUTO_STRUCTURE") is not "0";
var printed = 0;
builder.UseOrleans(silo =>
{
    silo.Configure<ClusterOptions>(static o => { o.ClusterId = Require("UPGRADE_CLUSTER_ID"); o.ServiceId = "upgrade"; });
    silo.Configure<SiloOptions>(static o => o.SiloName = Require("UPGRADE_SILO_NAME"));
    silo.UseAzureStorageClustering(o => o.TableServiceClient = new TableServiceClient(stateConnection));
    silo.UseAzureTableReminderService(o => o.TableServiceClient = new TableServiceClient(stateConnection));
    silo.ConfigureEndpoints(
        Dns.GetHostAddresses(Dns.GetHostName()).First(static a => a.AddressFamily == AddressFamily.InterNetwork), 11111, 30000, listenOnAnyHostAddress: true);
    silo.AddAzureTableGrainStorageAsDefault((AzureTableStorageOptions o) => o.TableServiceClient = new TableServiceClient(stateConnection, stateOptions));
    silo.AddLattice((s, name) =>
    {
        s.AddAzureTableGrainStorage(name, (AzureTableStorageOptions o) => o.TableServiceClient = new TableServiceClient(stateConnection, stateOptions));
        if (holdDivision)
        {
            Wrap(s, name, inner => new DivisionHold(inner, new TableServiceClient(stateConnection)));
        }

        if (refuseFirstSnapshots)
        {
            Wrap(s, name, static inner => new FirstSnapshotRefusal(inner));
        }
    });
    silo.AddAzureTableWalStorage(o => { o.ConnectionString = walConnection; o.ConfigureClientOptions = walOptions; });

    // Bulk appends that take a leaf over its byte limit (#7090); the oracle appends to these trees only when it is asked to.
    foreach (var tree in from root in new[] { "newer", "oldest" } from leaf in new[] { "newer", "oldest" } from values in new[] { "large", "small" } select $"upgrade-bulk-{root}-{leaf}-{values}")
    {
        silo.ConfigureLattice(tree, static o => o.MaxLeafBytes = 8 * 1024);
    }

    // The only options that differ from their defaults; the README gives the reason for each.
    var segmentBytes = long.TryParse(Environment.GetEnvironmentVariable("UPGRADE_SNAPSHOT_SEGMENT_BYTES"), out var bytes) ? bytes : 0;
    var tombstoneGraceSec = int.TryParse(Environment.GetEnvironmentVariable("UPGRADE_TOMBSTONE_GRACE_SEC"), out var sec) ? sec : 0;
    silo.ConfigureLattice(o =>
    {
        if (tombstoneGraceSec > 0)
        {
            o.TombstoneGracePeriod = TimeSpan.FromSeconds(tombstoneGraceSec);
        }

        if (extraWalConnections.Length > 0)
        {
            o.WalStorageProvider = _ => walAccounts ?? throw new InvalidOperationException("The silo has not been built.");
        }

        if (segmentBytes > 0)
        {
            o.LeafSnapshotSegmentBytes = segmentBytes;
        }

        if (!Volatile.Read(ref autoStructure))
        {
            o.AutoSplitEnabled = false;
            o.ShardHealingEnabled = false;
        }

        o.WalGcInterval = productDefaults ? o.WalGcMinInterval : TimeSpan.FromSeconds(20);
        if (!productDefaults)
        {
            o.WalGcMinInterval = TimeSpan.FromSeconds(10);
            o.WalGcStartupDelay = TimeSpan.FromSeconds(5);
            o.LeafSnapshotMaxCoverageLagSeconds = 20;
        }

        if (Interlocked.Exchange(ref printed, 1) == 0)
        {
            Console.WriteLine($"[silo] settings snapshotIntervalSec={o.LeafSnapshotMaxCoverageLagSeconds} walGcSec={o.WalGcInterval.TotalSeconds:0} walGcMinSec={o.WalGcMinInterval.TotalSeconds:0} walGcDelaySec={o.WalGcStartupDelay.TotalSeconds:0} snapshotSegmentBytes={o.LeafSnapshotSegmentBytes} tombstoneGraceSec={o.TombstoneGracePeriod.TotalSeconds:0} walPartitions={o.WalPartitions} autoStructure={o.AutoSplitEnabled && o.ShardHealingEnabled}");
        }
    });
});

var host = builder.Build();
if (extraWalConnections.Length > 0)
{
    walAccounts = WalAccounts.Create(host.Services, [walConnection, .. extraWalConnections], walOptions);
    Console.WriteLine($"[silo] walAccounts={extraWalConnections.Length + 1} remote={walAccounts.IsRemote} maxBatch={walAccounts.MaxAppendBatchEntries}");
}

await host.StartAsync();
Console.WriteLine("[silo] ready");
var ending = host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping;
while (!autoStructure && !ending.IsCancellationRequested)
{
    if (File.Exists("/tmp/auto-structure"))
    {
        // The library asks for its options again on every use, so dropping the cached ones is enough.
        Volatile.Write(ref autoStructure, true);
        host.Services.GetRequiredService<IOptionsMonitorCache<LatticeOptions>>().Clear();
        Console.WriteLine("[silo] automatic shard splits and merges on");
    }

    await Task.Delay(1000, ending).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
}

await host.WaitForShutdownAsync();

static void Wrap(ISiloBuilder silo, string name, Func<IGrainStorage, IGrainStorage> wrap)
{
    var storage = silo.Services.Last(d => d.ServiceType == typeof(IGrainStorage) && d.IsKeyedService && Equals(d.ServiceKey, name));
    silo.Services.Remove(storage);
    silo.Services.AddKeyedSingleton<IGrainStorage>(name, (services, key) => wrap((IGrainStorage)storage.KeyedImplementationFactory!(services, key)));
}
