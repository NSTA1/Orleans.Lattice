using System.Globalization;
using System.Numerics;

namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>
/// What one counter must hold. Every increase adds a power of two of its own, so the value itself says
/// which increases it contains: which are missing, and which deleted ones are back.
/// </summary>
internal sealed class OracleDividedCounter(TimeProvider clock)
{
    private readonly Lock _lock = new();
    private readonly List<string> _history = [];
    private long _next = 1;
    private long _kept;
    private long _open;
    private bool _mayStillBeDeleted;

    /// <summary>Whether a delete was ever sent. v10.6.0 has known faults with counters that are increased after one.</summary>
    public bool WasDeleted { get; private set; }

    /// <summary>What happened to the counter, in order, with the time each answer came.</summary>
    public string History
    {
        get
        {
            lock (_lock)
            {
                return string.Join(", ", _history);
            }
        }
    }

    /// <summary>The amount of the next increase.</summary>
    public long Take()
    {
        lock (_lock)
        {
            var amount = _next;
            _next = checked(_next * 2);
            return amount;
        }
    }

    /// <summary>An increase got its answer, or got none and may still arrive.</summary>
    public void Added(long amount, bool acknowledged)
    {
        lock (_lock)
        {
            if (acknowledged && !_mayStillBeDeleted)
            {
                _kept |= amount;
            }
            else
            {
                _open |= amount;
            }

            Note($"+{amount}", acknowledged);
        }
    }

    /// <summary>A delete got its answer, or got none and may still arrive. Nothing may be increased while it runs.</summary>
    public void Deleted(bool acknowledged, string how = "")
    {
        lock (_lock)
        {
            WasDeleted = true;
            if (!acknowledged)
            {
                _open |= _kept;
                _mayStillBeDeleted = true;
            }

            _kept = 0;
            Note("deleted" + how, acknowledged);
        }
    }

    /// <summary>What is wrong with <paramref name="value"/>, or null.</summary>
    public string? Fault(long value)
    {
        lock (_lock)
        {
            var missing = _kept & ~value;
            var back = value & ~(_kept | _open);
            return missing == 0 && back == 0 ? null : $"holds {value}, missing [{Amounts(missing)}], back [{Amounts(back)}]";
        }
    }

    private static string Amounts(long bits)
    {
        var amounts = new List<string>();
        for (var left = (ulong)bits; left != 0; left &= left - 1)
        {
            amounts.Add((1UL << BitOperations.TrailingZeroCount(left)).ToString(CultureInfo.InvariantCulture));
        }

        return string.Join(' ', amounts);
    }

    private void Note(string what, bool acknowledged) =>
        _history.Add(string.Create(CultureInfo.InvariantCulture, $"{clock.GetUtcNow():HH:mm:ss.fff} {what}{(acknowledged ? "" : " unanswered")}"));
}
