namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>
/// Says how long a replacement slowed the workload's writes. The measure is the client's: how many write
/// operations were acknowledged per second. It compares the replacements of one run, not hosts.
/// </summary>
internal sealed class OracleWriteRate
{
    /// <summary>The counters of the operations that write.</summary>
    internal static readonly string[] Counted =
        [.. new[] { "batch", "set", "delete", "get-or-set", "refill", "refill-delete", "range-delete", "range-delete-overlapping", "cursor-delete", "saga", "saga-cross-tree" }.Select(static name => "ok:" + name)];

    /// <summary>Whether <paramref name="operation"/> writes.</summary>
    internal static bool Counts(string operation) => Counted.Contains("ok:" + operation);

    private static readonly TimeSpan BeforeStop = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan Window = TimeSpan.FromSeconds(10);

    private readonly Lock _gate = new();
    private readonly List<(DateTime At, long Total)> _samples = [];
    private readonly List<(string Name, DateTime From)> _stops = [];

    /// <summary>What one replacement did to the writes.</summary>
    /// <param name="Name">The silo that was stopped.</param>
    /// <param name="Before">Writes per second in the minute before its stop began.</param>
    /// <param name="HalfAgainAfter">Seconds from there until ten seconds together reached half of that again: 0 when they never fell below it, null when they had not come back by the next stop or the end.</param>
    /// <param name="BelowHalf">Seconds below half until the next stop, or the end.</param>
    internal readonly record struct Slowdown(string Name, double Before, double? HalfAgainAfter, double BelowHalf);

    /// <summary>Records how many writes had been acknowledged by <paramref name="at"/>.</summary>
    public void Sample(DateTime at, long total)
    {
        lock (_gate)
        {
            _samples.Add((at, total));
        }
    }

    /// <summary>The stop of a silo began at <paramref name="from"/>.</summary>
    public void Stopped(string name, DateTime from)
    {
        lock (_gate)
        {
            _stops.Add((name, from));
        }
    }

    /// <summary>One entry for each stop, in order.</summary>
    public IReadOnlyList<Slowdown> Slowdowns()
    {
        lock (_gate)
        {
            var stops = _stops.OrderBy(static s => s.From).ToList();
            return [.. stops.Select((stop, i) => Of(stop.Name, stop.From, i + 1 < stops.Count ? stops[i + 1].From : DateTime.MaxValue))];
        }
    }

    private Slowdown Of(string name, DateTime from, DateTime until)
    {
        var before = Rate(from, BeforeStop);
        var (fell, below, last) = (false, 0d, from);
        double? back = null;
        foreach (var (at, _) in _samples.Where(s => s.At > from && s.At <= until))
        {
            if (Rate(at, Window) < before / 2)
            {
                fell = true;
                below += (at - last).TotalSeconds;
            }
            else if (fell)
            {
                back ??= (at - from).TotalSeconds;
            }

            last = at;
        }

        return new Slowdown(name, before, fell ? back : 0, below);
    }

    private double Rate(DateTime until, TimeSpan over)
    {
        var (start, end) = (At(until - over), At(until));
        return end.At > start.At ? (end.Total - start.Total) / (end.At - start.At).TotalSeconds : 0;
    }

    private (DateTime At, long Total) At(DateTime time)
    {
        var index = _samples.FindLastIndex(s => s.At <= time);
        return index >= 0 ? _samples[index] : _samples.Count > 0 ? _samples[0] : (time, 0);
    }
}
