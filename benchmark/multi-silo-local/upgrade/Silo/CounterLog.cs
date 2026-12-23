using System.Collections.Concurrent;
using System.Diagnostics.Metrics;

namespace Orleans.Lattice.Benchmark.UpgradeSilo;

/// <summary>Prints the running totals of the named counters, by tag, once a minute and when the silo stops.</summary>
internal sealed class CounterLog : IDisposable
{
    private readonly ConcurrentDictionary<string, long> _totals = new(StringComparer.Ordinal);
    private readonly MeterListener _listener = new();
    private readonly Timer _timer;

    public CounterLog(IReadOnlySet<string> names)
    {
        ArgumentNullException.ThrowIfNull(names);
        _listener.InstrumentPublished = (instrument, listener) =>
        {
            if (names.Contains(instrument.Name))
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        _listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
            _totals.AddOrUpdate($"{instrument.Name} {string.Join(' ', tags.ToArray().Select(static t => $"{t.Key}={t.Value}"))}", value, (_, total) => total + value));
        _listener.Start();
        _timer = new Timer(_ => Print(), null, TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(1));
    }

    public void Dispose()
    {
        _timer.Dispose();
        _listener.Dispose();
        Print();
    }

    private void Print()
    {
        foreach (var (series, total) in _totals.OrderBy(static p => p.Key, StringComparer.Ordinal))
        {
            Console.WriteLine($"[silo] {DateTime.UtcNow:HH:mm:ss} counter {series} total={total}");
        }
    }
}
