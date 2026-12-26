using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Copies that a range delete had to remove and has missed (issue #7033). A merge of two shards brings the rows of
/// one to the other, and a range delete visits both. If it comes to the surviving shard first, a newer copy that
/// arrives after it is noted with that delete (<see cref="_deletesUnderRows"/>), as every change on a deleted row
/// is, although it can hold what was there before. The range delete comes here again once the key has moved, and has
/// to report such a row.
/// </summary>
/// <remarks>
/// Only for that report. What an opening makes of the row goes by the note. The log does not say it, so a leaf that opens
/// again between the two visits has forgotten it, and leaves the row unreported.
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// By key, the delete that a copy in the row stands on, if it is older than the one noted under the row, and that
    /// one. An entry counts only while it is the noted one: a later delete has removed the copy.
    /// </summary>
    private Dictionary<string, (HybridLogicalClock Noted, HybridLogicalClock Copy)>? _copiesOverDeletes;

    /// <summary>A copy that says it stands on <paramref name="delete"/> is in the CRDT row of <paramref name="key"/> now.</summary>
    private void NoteWhatACopyStandsOn(string key, HybridLogicalClock delete)
    {
        if (NotedDeleteUnder(key) is { } noted && delete < noted && !(StandsOnlyOn(key) <= delete))
            (_copiesOverDeletes ??= new(StringComparer.Ordinal))[key] = (noted, delete);
    }

    /// <summary>The delete that all of the row of <paramref name="key"/> came after, if that is not the noted one.</summary>
    private HybridLogicalClock? StandsOnlyOn(string key)
    {
        if (_copiesOverDeletes?.TryGetValue(key, out var held) != true)
            return null;
        if (held.Noted == NotedDeleteUnder(key))
            return held.Copy;
        _copiesOverDeletes.Remove(key);
        return null;
    }
}
