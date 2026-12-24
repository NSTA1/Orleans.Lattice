using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// CRDT changes made on a deleted row (issue #7021). An opening applies a range delete after all
/// changes. By then a later change has been added to the deleted amount and gives the sum a stamp
/// the delete loses to. So such a change records the delete it was made on
/// (<see cref="WalRecord.BuildsOnDelete"/>), and the opening starts from nothing there.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// The delete under each row that was live again before a logged change could name it, as after
    /// a batch's commit, which the leaf does not log. The key's next change names it. Stored with
    /// the snapshot (<see cref="LeafSnapshotBlob.DeletesUnderRows"/>), which may be all that a
    /// later opening reads of the delete. An entry that is no longer needed changes nothing.
    /// </summary>
    private Dictionary<string, HybridLogicalClock>? _deletesUnderRows;

    /// <summary>The delete a change of <paramref name="key"/> is made on; <paramref name="row"/> is what the key holds.</summary>
    private HybridLogicalClock? DeleteUnder(string key, in LwwValue<byte[]> row)
    {
        if (row.IsTombstone)
            (_deletesUnderRows ??= [])[key] = row.Timestamp;
        return _deletesUnderRows?.TryGetValue(key, out var delete) == true ? delete : null;
    }

    /// <summary>The change is in the log and names the delete, so no later one has to.</summary>
    private void NoteDeleteNamed(string key, HybridLogicalClock? delete)
    {
        if (delete is not null && _deletesUnderRows?.TryGetValue(key, out var held) == true && held == delete)
            _deletesUnderRows.Remove(key);
    }

    private Dictionary<string, HybridLogicalClock>? CaptureDeletesUnderRows()
    {
        if (_deletesUnderRows is not { Count: > 0 } held)
            return null;

        foreach (var key in held.Keys.Where(key => !DeclaresKey(key)).ToArray())
            held.Remove(key);
        return new(held);
    }

    /// <summary>Drops what a replayed change was not added to, before it is added.</summary>
    private void DropWhatWasDeletedUnder(in LatticeMutation change)
    {
        if (change.BuildsOnDelete is not { } delete)
            return;

        // A change logged beside this one can stand behind it in the log. The delete removed that one.
        RememberDelete(new() { Kind = MutationKind.Delete, Key = change.Key, Timestamp = delete, DeleteScope = DeleteScope.NoneOpen }, LwwValue<byte[]>.Tombstone(delete));
        if (!Cache.TryPeekRow(change.Key, out var row, out _) || row.IsTombstone || row.Timestamp >= delete)
            return;

        MergeIntoProjection(change.Key, LwwValue<byte[]>.Tombstone(delete));
    }
}
