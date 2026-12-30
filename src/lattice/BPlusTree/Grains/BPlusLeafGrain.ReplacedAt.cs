using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The true stamps of deletes and plain values that a copy brought. If the row a copy meets here is newer, because a batch's change that the copy lacks has
/// ended here, the leaf puts the copy above it and notes a newer stamp for what the copy stands on. Another cluster never sees that stamp. It keeps a change
/// that it made after the true one, so this one must not take it for removed (issue #7131).
/// </summary>
/// <remarks>If the row goes on to another leaf or shard, that one gets the noted stamp only.</remarks>
internal sealed partial class BPlusLeafGrain
{
    private Dictionary<string, (HybridLogicalClock Noted, HybridLogicalClock True)>? _replacedAt;

    /// <summary>The true stamp of the delete or plain value that is <paramref name="noted"/> here.</summary>
    private HybridLogicalClock ReplacedAt(string key, HybridLogicalClock noted) =>
        _replacedAt?.TryGetValue(key, out var known) == true && known.Noted == noted ? known.True : noted;

    /// <summary>Returns whether the two differ.</summary>
    private bool NoteReplacedAt(string key, HybridLogicalClock noted, HybridLogicalClock at)
    {
        if (at >= noted)
            return false;
        (_replacedAt ??= new(StringComparer.Ordinal))[key] = (noted, at);
        return true;
    }

    /// <summary>For a snapshot. An entry goes once the key stands on something else.</summary>
    private Dictionary<string, HybridLogicalClock[]>? CaptureReplacedAt()
    {
        foreach (var (key, (noted, _)) in _replacedAt ?? [])
        {
            if (!DeclaresKey(key) || !Cache.TryPeekRow(key, out var row, out _) || (row.IsTombstone ? row.Timestamp : NotedDeleteUnder(key)) != noted)
                _replacedAt!.Remove(key);
        }

        return _replacedAt is { Count: > 0 } known ? known.ToDictionary(static one => one.Key, static one => new[] { one.Value.Noted, one.Value.True }) : null;
    }

    private void AdoptReplacedAt(LeafSnapshotBlob blob)
    {
        _replacedAt = null;
        foreach (var (key, stamps) in blob.ReplacedAt ?? [])
            NoteReplacedAt(key, noted: stamps[0], at: stamps[1]);
    }
}
