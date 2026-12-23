using System.Collections.Concurrent;

namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>Named counts the workload keeps while it runs.</summary>
internal sealed class OracleCounters
{
    private readonly ConcurrentDictionary<string, long> _counts = new(StringComparer.Ordinal);

    /// <summary>Adds one to <paramref name="name"/>.</summary>
    public void Add(string name, int by = 1) => _counts.AddOrUpdate(name, by, (_, n) => n + by);

    /// <summary>The count of <paramref name="name"/>.</summary>
    public long this[string name] => _counts.GetValueOrDefault(name);

    /// <summary>The sum of these counts.</summary>
    public long Sum(IEnumerable<string> names) => names.Sum(name => this[name]);

    /// <summary>Every count under <paramref name="prefix"/>, as <c>name=value</c> tokens.</summary>
    public string Format(string prefix) =>
        string.Join(' ', _counts.Where(p => p.Key.StartsWith(prefix, StringComparison.Ordinal)).OrderBy(static p => p.Key, StringComparer.Ordinal).Select(p => $"{p.Key[prefix.Length..]}={p.Value}"));
}
