// Measures the grain-state writes behind leaf splits and range deletes (epic #6938).
// See README.md for the pricing modes, the arguments and how to read the output.
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Orleans.Hosting;
using Orleans.Lattice;
using Orleans.Lattice.Api.Schema;
using Orleans.Lattice.Api.TreeAdmin;
using Orleans.Lattice.Benchmark.SplitWriteBudget;
using Orleans.Lattice.Schema;
using Orleans.Lattice.Storage.File;

const int Rounds = 16;
const int BatchesPerRound = 8;
const int KeysPerBatch = 32;
const int ValueBytes = 8192;
const int PointDeletes = 2048;

if (!Settings.TryParse(args, out var settings))
{
    Console.Error.WriteLine("usage: <count | lock:<ms> | delay:<ms> | trace> [walPartitions=8] [pinShards=8] [shardCounts=2,64] [dirtyLeafStreamFlushMs=5000]");
    return 1;
}

var report = Console.Out;
if (settings.Trace)
{
    // The diagnostic writes its own event lines to the console; only the report is wanted.
    Console.SetOut(TextWriter.Null);

    // Enables the timed regions without printing any: no region runs this long. Set before
    // the first use of AwaitDiagnostics, which reads it once.
    Environment.SetEnvironmentVariable(AwaitDiagnostics.ThresholdVariable, "3600000");
    AwaitDiagnostics.RegionObserver = CountingStorage.Region;
}

CountingStorage.LockMs = settings.LockMs;
CountingStorage.DelayMs = settings.DelayMs;

var splits = 0;
using var listener = new MeterListener();
listener.InstrumentPublished = (instrument, l) =>
{
    if (instrument.Name == "orleans.lattice.leaf.splits")
    {
        l.EnableMeasurementEvents(instrument);
    }
};
listener.SetMeasurementEventCallback<long>((_, value, _, _) => Interlocked.Add(ref splits, (int)value));
listener.Start();

foreach (var shardCount in settings.ShardCounts)
{
    await RunAsync(shardCount);
}

return 0;

async Task RunAsync(int shardCount)
{
    var rng = new Random(1);
    var walDir = Path.Combine(Path.GetTempPath(), "lattice-split-write-budget-" + Guid.NewGuid().ToString("N"));
    var host = BuildHost(settings, walDir);
    await host.StartAsync();
    try
    {
        var admin = host.Services.GetRequiredService<ILatticeTreeAdmin>();
        var grains = host.Services.GetRequiredService<IGrainFactory>();

        // JIT and grain activation are paid here, outside the measurement.
        await admin.CreateTreeAsync("warmup", shardCount: 2);
        var warmup = grains.GetGrain<ILattice>("warmup");
        for (var b = 0; b < 16; b++)
        {
            await warmup.SetManyAsync(Batch(rng, "w/", b));
        }

        await warmup.DeleteRangeAsync("w/", "w0");
        await admin.CreateTreeAsync("t", shardCount: shardCount);
        var tree = grains.GetGrain<ILattice>("t");
        await CountingStorage.SettleAsync(TimeSpan.FromMilliseconds(500), TimeSpan.FromSeconds(10));

        var ops = new List<Op>();
        var trace = new StringBuilder();
        var tracedSplit = !settings.Trace;
        var tracedDelete = !settings.Trace;
        var streamBefore = CountingStorage.Snapshot();
        var streamStart = Stopwatch.GetTimestamp();
        for (var round = 0; round < Rounds; round++)
        {
            for (var b = 0; b < BatchesPerRound; b++)
            {
                var batch = Batch(rng, $"r{round:x4}/", b);
                var op = await MeasureAsync("SetManyAsync, plain", () => tree.SetManyAsync(batch), !tracedSplit && round >= 2);
                if (op.Splits > 0)
                {
                    op = op with { Name = "SetManyAsync, split a leaf" };
                    if (op.Trace is not null)
                    {
                        tracedSplit = true;
                        AppendTrace(trace, op, round);
                    }
                }

                ops.Add(op with { Trace = null });
            }

            if (round > 0)
            {
                var op = await MeasureAsync(
                    "DeleteRangeAsync, 256 keys",
                    () => tree.DeleteRangeAsync($"r{round - 1:x4}/", $"r{round - 1:x4}0"),
                    !tracedDelete && round >= 2);
                if (op.Trace is not null)
                {
                    tracedDelete = true;
                    AppendTrace(trace, op, round);
                }

                ops.Add(op with { Trace = null });
            }
        }

        var streamMs = Stopwatch.GetElapsedTime(streamStart).TotalMilliseconds;

        // Work an operation left behind still has to be written, so the stream is only
        // finished once the store falls quiet.
        // The wait outlasts the dirty-leaf hint's interval, or its last write would be missed.
        var quiet = TimeSpan.FromMilliseconds(settings.DirtyLeafStreamFlushMs) + TimeSpan.FromSeconds(1);
        var settled = await CountingStorage.SettleAsync(quiet, TimeSpan.FromSeconds(60));
        var drainedMs = Math.Max(streamMs, Stopwatch.GetElapsedTime(streamStart, settled).TotalMilliseconds);
        var streamWrites = Delta(streamBefore, CountingStorage.Snapshot());

        await admin.CreateTreeAsync("points", shardCount: shardCount);
        var points = grains.GetGrain<ILattice>("points");
        await points.SetManyAsync(Enumerable.Range(0, PointDeletes).Select(static i => new KeyValuePair<string, byte[]>($"p{i:x8}", [1])).ToList());
        await CountingStorage.SettleAsync(quiet, TimeSpan.FromSeconds(60));
        var pointsBefore = CountingStorage.Snapshot();
        var pointsStart = Stopwatch.GetTimestamp();
        for (var i = 0; i < PointDeletes; i++)
        {
            await points.DeleteAsync($"p{i:x8}");
        }

        var pointsMs = Stopwatch.GetElapsedTime(pointsStart).TotalMilliseconds;
        await CountingStorage.SettleAsync(quiet, TimeSpan.FromSeconds(60));
        var pointWrites = Delta(pointsBefore, CountingStorage.Snapshot());

        report.WriteLine(string.Create(CultureInfo.InvariantCulture,
            $"== mode={settings.Mode} walPartitions={settings.WalPartitions} pinShards={settings.PinShards} shards={shardCount} dirtyLeafStreamFlushMs={settings.DirtyLeafStreamFlushMs}"));
        foreach (var group in ops.GroupBy(static o => o.Name).OrderBy(static g => g.Key, StringComparer.Ordinal))
        {
            Report(group.Key, group.ToList());
        }

        const int Keys = Rounds * BatchesPerRound * KeysPerBatch;
        var total = streamWrites.Values.Sum();
        report.WriteLine(string.Create(CultureInfo.InvariantCulture,
            $"Closed loop, one caller: {ops.Count} operations, {Keys} keys written in {streamMs:F0} ms ({Keys / streamMs * 1000:F0} keys/s); store quiet at {drainedMs:F0} ms ({Keys / drainedMs * 1000:F0} keys/s); {total} grain-state writes, {(double)total / ops.Count:F1} per operation"));
        report.WriteLine("   by row type: " + Format(streamWrites, 1));
        report.WriteLine(string.Create(CultureInfo.InvariantCulture,
            $"Point-delete loop, one caller: {PointDeletes} deletes in {pointsMs:F0} ms ({PointDeletes / pointsMs * 1000:F0}/s); {pointWrites.Values.Sum()} grain-state writes"));
        report.WriteLine("   by row type: " + Format(pointWrites, 1));
        if (settings.Trace)
        {
            var path = Path.Combine(AppContext.BaseDirectory, $"trace-{shardCount}shards.txt");
            await File.WriteAllTextAsync(path, trace.ToString());
            report.WriteLine("   trace: " + path);
        }

        report.WriteLine();
    }
    finally
    {
        await host.StopAsync();
        host.Dispose();
        try
        {
            Directory.Delete(walDir, recursive: true);
        }
        catch (IOException ex)
        {
            Console.Error.WriteLine($"left behind {walDir}: {ex.Message}");
        }
    }
}

async Task<Op> MeasureAsync(string name, Func<Task> operation, bool trace)
{
    var before = CountingStorage.Snapshot();
    var splitsBefore = Volatile.Read(ref splits);
    if (trace)
    {
        CountingStorage.BeginTrace();
    }

    var start = Stopwatch.GetTimestamp();
    await operation();
    var ms = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
    var log = trace ? CountingStorage.EndTrace(start) : null;
    return new Op(name, ms, Delta(before, CountingStorage.Snapshot()), Volatile.Read(ref splits) - splitsBefore, log);
}

static IHost BuildHost(Settings settings, string walDir)
{
    var (siloPort, gatewayPort) = FreePorts();
    var builder = Host.CreateApplicationBuilder();
    builder.Logging.ClearProviders();
    builder.UseOrleans(silo =>
    {
        silo.UseLocalhostClustering(siloPort, gatewayPort);
        silo.UseInMemoryReminderService();
        silo.AddLattice((b, name) => b.AddMemoryGrainStorage(name));
        silo.AddFileWalStorage(o => o.RootDirectory = walDir);
        silo.ConfigureLattice(o =>
        {
            o.MaxValueSizeBytes = 48 * 1024;
            o.WalPartitions = settings.WalPartitions;
            o.WalMaterialiserPinShards = settings.PinShards;
            o.DirtyLeafStreamFlushIntervalMs = settings.DirtyLeafStreamFlushMs;
        });
        silo.AddLatticeSchemaEnforcement();
        silo.AddLatticeSchemaApi();
        silo.AddLatticeTreeAdminApi();
        CountingStorage.Decorate(silo.Services, LatticeOptions.StorageProviderName);
    });
    return builder.Build();
}

// Two runs, or a run beside another silo on this machine, never contend for a port.
static (int Silo, int Gateway) FreePorts()
{
    using var a = new TcpListener(IPAddress.Loopback, 0);
    using var b = new TcpListener(IPAddress.Loopback, 0);
    a.Start();
    b.Start();
    return (((IPEndPoint)a.LocalEndpoint).Port, ((IPEndPoint)b.LocalEndpoint).Port);
}

static List<KeyValuePair<string, byte[]>> Batch(Random rng, string prefix, int index)
{
    var batch = new List<KeyValuePair<string, byte[]>>(KeysPerBatch);
    for (var i = 0; i < KeysPerBatch; i++)
    {
        var value = new byte[ValueBytes];
        rng.NextBytes(value);
        batch.Add(new($"{prefix}{(index * KeysPerBatch) + i:x16}", value));
    }

    return batch;
}

static Dictionary<string, int> Delta(Dictionary<string, int> before, Dictionary<string, int> after) =>
    after.Select(kv => (kv.Key, Value: kv.Value - before.GetValueOrDefault(kv.Key)))
        .Where(static x => x.Value > 0)
        .ToDictionary(static x => x.Key, static x => x.Value, StringComparer.Ordinal);

static void AppendTrace(StringBuilder trace, Op op, int round)
{
    trace.AppendLine(string.Create(CultureInfo.InvariantCulture, $"=== {op.Name}, round {round}: {op.Ms:F1} ms, {op.Writes.Values.Sum()} writes"));
    trace.Append(op.Trace);
}

void Report(string name, List<Op> ops)
{
    var ms = ops.Select(static o => o.Ms).Order().ToArray();
    double Percentile(double p) => ms[Math.Clamp((int)Math.Ceiling(p * ms.Length) - 1, 0, ms.Length - 1)];
    var byType = ops.SelectMany(static o => o.Writes)
        .GroupBy(static kv => kv.Key, StringComparer.Ordinal)
        .ToDictionary(static g => g.Key, static g => g.Sum(static kv => kv.Value), StringComparer.Ordinal);
    report.WriteLine(string.Create(CultureInfo.InvariantCulture,
        $"{name}: n={ops.Count} median={Percentile(0.5):F1} ms p90={Percentile(0.9):F1} ms max={ms[^1]:F1} ms, grain-state writes per operation={(double)byType.Values.Sum() / ops.Count:F1}"));
    report.WriteLine("   by row type: " + Format(byType, ops.Count));
}

static string Format(Dictionary<string, int> byType, int per) =>
    string.Join(", ", byType.OrderByDescending(static kv => kv.Value)
        .Select(kv => string.Create(CultureInfo.InvariantCulture, $"{kv.Key} {(double)kv.Value / per:F1}")));

/// <summary>One measured operation: its latency and the grain-state writes made while it ran.</summary>
internal sealed record Op(string Name, double Ms, Dictionary<string, int> Writes, int Splits, string? Trace);

/// <summary>The command line.</summary>
internal sealed record Settings(string Mode, double LockMs, double DelayMs, bool Trace, int WalPartitions, int PinShards, int[] ShardCounts, int DirtyLeafStreamFlushMs)
{
    public static bool TryParse(string[] args, out Settings settings)
    {
        settings = new("count", 0, 0, false, 8, 8, [2, 64], LatticeOptions.DefaultDirtyLeafStreamFlushIntervalMs);
        if (args.Length > 5)
        {
            return false;
        }

        if (args.Length > 0)
        {
            var parts = args[0].Split(':');
            double ms = 0;
            var priced = parts.Length == 2 && double.TryParse(parts[1], NumberStyles.Float, CultureInfo.InvariantCulture, out ms) && ms > 0;
            switch (parts[0])
            {
                case "count" when parts.Length == 1:
                    break;
                case "trace" when parts.Length == 1:
                    settings = settings with { Trace = true };
                    break;
                case "lock" when priced:
                    settings = settings with { LockMs = ms };
                    break;
                case "delay" when priced:
                    settings = settings with { DelayMs = ms };
                    break;
                default:
                    return false;
            }

            settings = settings with { Mode = args[0] };
        }

        var walPartitions = settings.WalPartitions;
        var pinShards = settings.PinShards;
        if ((args.Length > 1 && !TryCount(args[1], out walPartitions)) || (args.Length > 2 && !TryCount(args[2], out pinShards)))
        {
            return false;
        }

        var shardCounts = settings.ShardCounts;
        if (args.Length > 3)
        {
            var items = args[3].Split(',');
            shardCounts = new int[items.Length];
            for (var i = 0; i < items.Length; i++)
            {
                if (!TryCount(items[i], out shardCounts[i]))
                {
                    return false;
                }
            }
        }

        var streamFlushMs = settings.DirtyLeafStreamFlushMs;
        if (args.Length > 4 && !int.TryParse(args[4], NumberStyles.None, CultureInfo.InvariantCulture, out streamFlushMs))
        {
            return false;
        }

        settings = settings with { DirtyLeafStreamFlushMs = streamFlushMs, WalPartitions = walPartitions, PinShards = pinShards, ShardCounts = shardCounts };
        return true;
    }

    private static bool TryCount(string text, out int count) =>
        int.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out count) && count > 0;
}