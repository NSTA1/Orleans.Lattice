// Latency of the timed regions the core library brackets, for the Azure throughput harness (#6947).
//
// Opt-in with BENCH_REGION_LATENCY_SEC (default 0, off). It needs the await diagnostic
// (LATTICE_BENCH_AWAIT_DIAG_MS), which is what makes the library time its regions at all.
// The diagnostic prints only the regions slower than its threshold; this reports the
// distribution of every one of the regions below. Every BENCH_REGION_LATENCY_SEC seconds it
// prints one line per region that ran in the window:
//
//   [silo:region] t=60.0s utc=2026-12-22T12:00:00.0000000Z region=shard.serial-turn count=.. p50Ms=.. p99Ms=.. maxMs=..

using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Diagnostics;
using System.Globalization;
using Microsoft.Extensions.Hosting;
using Orleans.Lattice;
using VehicleFleetSimulator.AzureThroughput.Engine;

namespace VehicleFleetSimulator.AzureThroughput.Silo;

/// <summary>Reports the latency distribution of a fixed set of timed regions.</summary>
internal sealed class RegionLatencyReporter : BackgroundService
{
    /// <summary>
    /// The regions reported. Each runs at most once at a time per grain, which is what lets a
    /// begin be paired with its end by region and grain alone.
    /// </summary>
    internal static readonly FrozenSet<string> Regions = new[] { "shard.serial-turn", "shard.serial-drain-wait", "leaf.split" }.ToFrozenSet(StringComparer.Ordinal);

    private readonly ConcurrentDictionary<(string Region, string Grain), long> _open = new();
    private readonly ConcurrentDictionary<string, BenchLatencyRecorder> _latency = new(StringComparer.Ordinal);
    private readonly long _startedAt = Stopwatch.GetTimestamp();

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!int.TryParse(Environment.GetEnvironmentVariable("BENCH_REGION_LATENCY_SEC"), NumberStyles.None, CultureInfo.InvariantCulture, out var everySec) || everySec == 0)
        {
            return;
        }

        if (!AwaitDiagnostics.Enabled)
        {
            throw new InvalidOperationException($"BENCH_REGION_LATENCY_SEC needs {AwaitDiagnostics.ThresholdVariable}: without it no region is timed.");
        }

        AwaitDiagnostics.RegionObserver = Observe;
        Console.WriteLine($"[silo] regionLatencySec={everySec}");
        try
        {
            using var timer = new PeriodicTimer(TimeSpan.FromSeconds(everySec));
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                WriteWindow(Console.WriteLine);
            }
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            AwaitDiagnostics.RegionObserver = null;
            WriteWindow(Console.WriteLine);
        }
    }

    /// <summary>Records a region's begin or end.</summary>
    internal void Observe(string region, string grain, bool begin)
    {
        if (!Regions.Contains(region))
        {
            return;
        }

        if (begin)
        {
            _open[(region, grain)] = Stopwatch.GetTimestamp();
        }
        else if (_open.TryRemove((region, grain), out var started))
        {
            _latency.GetOrAdd(region, static _ => new BenchLatencyRecorder()).RecordSince(started);
        }
    }

    /// <summary>Writes one line per region that ended since the last window.</summary>
    internal void WriteWindow(Action<string> write)
    {
        var t = Stopwatch.GetElapsedTime(_startedAt).TotalSeconds;
        foreach (var (region, latency) in _latency.OrderBy(static p => p.Key, StringComparer.Ordinal))
        {
            var window = latency.DrainWindow();
            if (window.Count > 0)
            {
                write(string.Create(CultureInfo.InvariantCulture,
                    $"[silo:region] t={t:0.0}s utc={DateTime.UtcNow:O} region={region} count={window.Count} p50Ms={window.P50Ms:0.000} p99Ms={window.P99Ms:0.000} maxMs={window.MaxMs:0.000}"));
            }
        }
    }
}
