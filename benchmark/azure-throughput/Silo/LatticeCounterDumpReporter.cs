// Cumulative lattice counter dump for the Azure throughput harness (issue #6902).
//
// Opt-in with BENCH_METRICS_DUMP_SEC (default 0, off). While on, it listens to
// every instrument on the "orleans.lattice" meter and keeps a cumulative total
// per instrument and low-cardinality tag set: a counter's summed measurements,
// or a histogram's call count (its line then adds the sum and maximum of the
// values recorded). Every BENCH_METRICS_DUMP_SEC seconds, and once
// more when the host stops, it prints each total that changed since the last
// dump:
//
//   [silo:metrics] t=60.0s utc=2026-12-21T12:00:00.0000000Z key=orleans.lattice.leaf.activation_replays|outcome=completed total=1234
//   [silo:metrics] t=60.0s utc=.. key=orleans.lattice.estate.deferral_age|work=wal_gc_pass total=3 sum=95.2 max=61.0
//
// The [phaseA] reporter renders a fixed allowlist of latency instruments; this
// dump exists to compare two arms series by series when the question is which
// code path does more work (which reader issues a storage account's extra range
// queries, for example). Only tags whose values are bounded enumerations are
// kept (outcome, status, reason and similar); tree, shard, partition and tenant
// tags are dropped so the key count stays small. Observable gauges are not
// collected.

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Text;
using Microsoft.Extensions.Hosting;

namespace VehicleFleetSimulator.AzureThroughput.Silo;

internal sealed class LatticeCounterDumpReporter : BackgroundService
{
    /// <summary>Tag keys kept in a series key; every other tag is dropped.</summary>
    internal static readonly HashSet<string> KeptTags = new(StringComparer.Ordinal)
    {
        "outcome", "status", "reason", "result", "kind", "path", "cause", "verdict",
        "mode", "source", "phase", "decision", "class", "trigger", "arm",
        // Estate load shedding (#6907): the storage target is one per account, a
        // bounded set, and the state, work kind and disposition are enumerations.
        "target", "state", "work", "disposition",
    };

    /// <summary>
    /// Observable gauges sampled at every dump and printed as their latest value (#6917):
    /// the resident leaf working set (registrations and bytes, against its budget) and the
    /// estate load-shedding state per target. Every other gauge stays uncollected.
    /// </summary>
    internal static readonly HashSet<string> SampledGauges = new(StringComparer.Ordinal)
    {
        "orleans.lattice.leaf.residency.registrations",
        "orleans.lattice.leaf.residency.resident_bytes",
        "orleans.lattice.leaf.residency.budget_bytes",
        "orleans.lattice.estate.load_shedding.state",
    };

    private readonly int _dumpSec;
    private readonly long _startedAtTicks = Stopwatch.GetTimestamp();
    private readonly ConcurrentDictionary<string, double> _totals = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, HistogramStats> _histograms = new(StringComparer.Ordinal);
    private readonly Dictionary<string, double> _lastPrinted = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, double> _gauges = new(StringComparer.Ordinal);
    private readonly HashSet<string> _gaugeSampleKeys = new(StringComparer.Ordinal);

    public LatticeCounterDumpReporter()
        : this(ReadDumpSec())
    {
    }

    internal LatticeCounterDumpReporter(int dumpSec) => _dumpSec = dumpSec;

    /// <summary>The cumulative totals collected so far. Exposed for tests.</summary>
    internal IReadOnlyDictionary<string, double> Totals => _totals;

    /// <summary>The latest value of every sampled gauge series. Exposed for tests.</summary>
    internal IReadOnlyDictionary<string, double> Gauges => _gauges;

    private static int ReadDumpSec() =>
        int.TryParse(Environment.GetEnvironmentVariable("BENCH_METRICS_DUMP_SEC"), NumberStyles.Integer, CultureInfo.InvariantCulture, out var s) && s > 0
            ? s
            : 0;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (_dumpSec <= 0)
        {
            return;
        }

        using var listener = CreateListener();
        listener.Start();
        Console.WriteLine($"[silo] metricsDumpSec={_dumpSec}");
        try
        {
            using var timer = new PeriodicTimer(TimeSpan.FromSeconds(_dumpSec));
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                SampleGauges(listener);
                Dump();
            }
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            SampleGauges(listener);
            Dump();
        }
    }

    /// <summary>
    /// Takes one sample of every <see cref="SampledGauges"/> gauge through <paramref name="listener"/>.
    /// Observable callbacks run synchronously on this thread, so the per-sample key set needs no lock.
    /// </summary>
    internal void SampleGauges(MeterListener listener)
    {
        _gaugeSampleKeys.Clear();
        listener.RecordObservableInstruments();
    }

    /// <summary>Builds the listener that feeds <see cref="Record"/>; not started.</summary>
    internal MeterListener CreateListener()
    {
        var listener = new MeterListener
        {
            InstrumentPublished = static (instrument, l) =>
            {
                if (instrument.Meter.Name.StartsWith("orleans.lattice", StringComparison.OrdinalIgnoreCase)
                    && (!IsGauge(instrument) || SampledGauges.Contains(instrument.Name)))
                {
                    l.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((i, v, tags, _) => Record(i, v, tags));
        listener.SetMeasurementEventCallback<int>((i, v, tags, _) => Record(i, v, tags));
        listener.SetMeasurementEventCallback<double>((i, v, tags, _) => Record(i, v, tags));
        return listener;
    }

    private static bool IsGauge(Instrument instrument) =>
        instrument.GetType().IsGenericType
        && instrument.GetType().GetGenericTypeDefinition() is var d
        && (d == typeof(ObservableGauge<>) || d == typeof(ObservableCounter<>) || d == typeof(ObservableUpDownCounter<>) || d == typeof(UpDownCounter<>));

    private static bool IsHistogram(Instrument instrument) =>
        instrument.GetType().IsGenericType && instrument.GetType().GetGenericTypeDefinition() == typeof(Histogram<>);

    /// <summary>Adds one measurement to its series' cumulative total.</summary>
    internal void Record(Instrument instrument, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        var key = SeriesKey(instrument.Name, tags);
        if (IsGauge(instrument))
        {
            // A sampled gauge reports state: keep its latest value, summed over the tag
            // sets the kept tags collapse (one silo's leaf trees, for instance).
            _gauges[key] = value + (_gaugeSampleKeys.Add(key) ? 0 : _gauges.GetValueOrDefault(key));
            return;
        }

        if (IsHistogram(instrument))
        {
            _totals.AddOrUpdate(key, 1, (_, total) => total + 1);
            _histograms.GetOrAdd(key, static _ => new HistogramStats()).Add(value);
            return;
        }

        _totals.AddOrUpdate(key, value, (_, total) => total + value);
    }

    /// <summary>The cumulative sum and maximum of a histogram series, or null. Exposed for tests.</summary>
    internal (double Sum, double Max)? HistogramSummary(string key) =>
        _histograms.TryGetValue(key, out var stats) ? stats.Snapshot() : null;

    /// <summary>The series key: the instrument name and its kept tags, in tag order.</summary>
    internal static string SeriesKey(string instrument, ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        var key = new StringBuilder(instrument);
        foreach (var tag in tags)
        {
            if (KeptTags.Contains(tag.Key))
            {
                key.Append('|').Append(tag.Key).Append('=').Append(Convert.ToString(tag.Value, CultureInfo.InvariantCulture));
            }
        }

        return key.ToString();
    }

    private void Dump()
    {
        var t = Stopwatch.GetElapsedTime(_startedAtTicks).TotalSeconds;
        foreach (var (key, total) in _totals.OrderBy(p => p.Key, StringComparer.Ordinal))
        {
            if (_lastPrinted.TryGetValue(key, out var last) && last == total)
            {
                continue;
            }

            _lastPrinted[key] = total;
            // A histogram's line also carries the sum and largest value recorded,
            // so a mean and a maximum (a deferral age, say) can be read off it.
            var histogram = string.Empty;
            if (_histograms.TryGetValue(key, out var stats))
            {
                var (sum, max) = stats.Snapshot();
                histogram = string.Create(CultureInfo.InvariantCulture, $" sum={sum:0.###} max={max:0.###}");
            }

            Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"[silo:metrics] t={t:0.0}s utc={DateTime.UtcNow:O} key={key} total={total:0.###}{histogram}"));
        }

        // Sampled gauges are state, so every dump prints them, changed or not.
        foreach (var (key, value) in _gauges.OrderBy(p => p.Key, StringComparer.Ordinal))
        {
            Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"[silo:gauge] t={t:0.0}s utc={DateTime.UtcNow:O} key={key} value={value:0.###}"));
        }
    }

    private sealed class HistogramStats
    {
        private readonly object _gate = new();
        private double _sum;

        // Floored at 0: every lattice histogram records non-negative values
        // (durations, sizes, ages), and a dump that races the first Add must not
        // print -Infinity.
        private double _max;

        public void Add(double value)
        {
            lock (_gate)
            {
                _sum += value;
                if (value > _max) _max = value;
            }
        }

        public (double Sum, double Max) Snapshot()
        {
            lock (_gate)
            {
                return (_sum, _max);
            }
        }
    }
}
