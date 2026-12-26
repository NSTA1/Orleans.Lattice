namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>
/// Says whether the adaptive split was in progress while a silo was being stopped. Only moments at
/// which the split itself said so count, so a split that could not be asked is never taken to overlap.
/// </summary>
internal sealed class OracleOverlap
{
    private readonly Lock _gate = new();
    private readonly List<DateTime> _inProgress = [];
    private readonly List<(string Name, DateTime From, DateTime To)> _stops = [];

    /// <summary>The split was asked at <paramref name="at"/> or later, and answered that it is in progress.</summary>
    public void InProgress(DateTime at)
    {
        lock (_gate)
        {
            _inProgress.Add(at);
        }
    }

    /// <summary>A silo was being stopped from <paramref name="from"/> to <paramref name="to"/>.</summary>
    public void Stopped(string name, DateTime from, DateTime to)
    {
        lock (_gate)
        {
            _stops.Add((name, from, to));
        }
    }

    /// <summary>The stops during which the split was in progress.</summary>
    public IReadOnlyList<string> Overlapped()
    {
        lock (_gate)
        {
            return [.. _stops.Where(stop => _inProgress.Any(at => at >= stop.From && at <= stop.To)).Select(static stop => stop.Name)];
        }
    }
}
