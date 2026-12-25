using Orleans.Lattice.BPlusTree;
using Orleans.Serialization;

namespace Orleans.Lattice.Backup;

/// <summary>
/// Counts the keys whose last change an increment does not hold (issue #7106). Up to v10.6.0 an increment
/// stored an empty row for a counter, set or map that had changed: the log keeps only the change of such a
/// value, and the increment did not take it over. Such a row must not replace an older one.
/// </summary>
internal sealed class MissingChanges(string? startInclusive = null, string? endExclusive = null)
{
    private readonly Dictionary<string, HybridLogicalClock> _keys = new(StringComparer.Ordinal);

    /// <summary>The number of keys.</summary>
    public int Count => _keys.Count;

    /// <summary>Whether <paramref name="row"/> stands for a change that the backup does not hold.</summary>
    public static bool IsMissing(in LwwEntry row) => row.Value is null && !row.IsTombstone;

    /// <summary>
    /// Notes the rows of an artifact's chunk whose hash is not checked yet. One that cannot be read is
    /// passed over: its hash does not match, which the caller reports.
    /// </summary>
    public void Observe(Serializer serializer, ReadOnlyMemory<byte> chunk)
    {
        LwwEntry[]? rows;
        try
        {
            rows = serializer.Deserialize<LwwEntry[]>(chunk);
        }
        catch (Exception)
        {
            return;
        }

        foreach (var row in rows ?? []) Observe(row);
    }

    /// <summary>Notes a row. Those of a chain must come in its order. A newer whole row makes up for an empty one.</summary>
    public void Observe(in LwwEntry row)
    {
        if ((startInclusive is not null && string.CompareOrdinal(row.Key, startInclusive) < 0)
            || (endExclusive is not null && string.CompareOrdinal(row.Key, endExclusive) >= 0))
        {
            return;
        }

        var isNoted = _keys.TryGetValue(row.Key, out var noted);
        if (!IsMissing(row))
        {
            if (isNoted && row.Timestamp > noted) _keys.Remove(row.Key);
        }
        else if (!isNoted || row.Timestamp > noted)
        {
            _keys[row.Key] = row.Timestamp;
        }
    }
}
