using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Globalization;

namespace Orleans.Lattice.Benchmark.UpgradeSilo;

/// <summary>
/// Prints the named instruments at an interval and when the silo stops, each series only when it changed:
/// a counter's running total, a histogram's running count and sum with the interval's largest value, and
/// a gauge's value. Series that differ only in shard, partition or tenant are added up.
/// </summary>
internal sealed class CounterLog : IDisposable
{
    private static readonly string[] AddedUp = ["shard", "partition", "tenant"];

    private readonly ConcurrentDictionary<string, Series> _series = new(StringComparer.Ordinal);
    private readonly MeterListener _listener = new();
    private readonly Timer? _timer;

    public CounterLog(IReadOnlySet<string> names, TimeSpan interval)
    {
        ArgumentNullException.ThrowIfNull(names);
        _listener.InstrumentPublished = (instrument, listener) =>
        {
            if (names.Contains(instrument.Name))
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        _listener.SetMeasurementEventCallback<int>((instrument, value, tags, _) => Record(instrument, value, tags));
        _listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) => Record(instrument, value, tags));
        _listener.SetMeasurementEventCallback<double>((instrument, value, tags, _) => Record(instrument, value, tags));
        _listener.Start();
        if (names.Count > 0)
        {
            _timer = new Timer(_ => Print(), null, interval, interval);
        }
    }

    public void Dispose()
    {
        _timer?.Dispose();
        Print();
        _listener.Dispose();
    }

    /// <summary>The series that changed since the last call.</summary>
    internal IReadOnlyList<string> Changes()
    {
        foreach (var gauge in _series.Values.Where(static s => s.Kind == Kind.Gauge))
        {
            gauge.Clear();
        }

        _listener.RecordObservableInstruments();
        return [.. _series.OrderBy(static p => p.Key, StringComparer.Ordinal).Select(static p => p.Value.Change() is { } change ? $"{p.Key} {change}" : null).OfType<string>()];
    }

    private void Print()
    {
        var now = DateTime.UtcNow.ToString("HH:mm:ss", CultureInfo.InvariantCulture);
        foreach (var change in Changes())
        {
            Console.WriteLine($"[silo] {now} counter {change}");
        }
    }

    private void Record(Instrument instrument, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        var key = instrument.Name;
        foreach (var tag in tags)
        {
            if (!AddedUp.Contains(tag.Key, StringComparer.Ordinal))
            {
                key += $" {tag.Key}={tag.Value}";
            }
        }

        _series.GetOrAdd(key, static (_, i) => new Series(i.IsObservable ? Kind.Gauge : i.GetType().Name.StartsWith("Histogram", StringComparison.Ordinal) ? Kind.Histogram : Kind.Counter), instrument).Add(value);
    }

    private enum Kind
    {
        Counter,
        Histogram,
        Gauge,
    }

    private sealed class Series(Kind kind)
    {
        private readonly Lock _gate = new();
        private long _count;
        private double _sum;
        private double _largest;
        private string _last = "";

        public Kind Kind => kind;

        public void Add(double value)
        {
            lock (_gate)
            {
                _count++;
                _sum += value;
                _largest = Math.Max(_largest, value);
            }
        }

        public void Clear()
        {
            lock (_gate)
            {
                _sum = 0;
            }
        }

        public string? Change()
        {
            lock (_gate)
            {
                var steady = kind switch
                {
                    Kind.Counter => $"total={Text(_sum)}",
                    Kind.Gauge => $"value={Text(_sum)}",
                    _ => $"count={_count} sum={Text(_sum)}",
                };
                if (steady == _last)
                {
                    return null;
                }

                _last = steady;
                var largest = _largest;
                _largest = 0;
                return kind == Kind.Histogram ? $"{steady} max={Text(largest)}" : steady;
            }
        }

        private static string Text(double value) => value.ToString("0.###", CultureInfo.InvariantCulture);
    }
}
