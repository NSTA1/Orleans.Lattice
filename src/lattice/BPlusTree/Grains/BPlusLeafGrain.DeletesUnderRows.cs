using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// CRDT changes made on a deleted row (issue #7021). An opening applies a range delete after all
/// changes. By then a later change has been added to the deleted amount and gives the sum a stamp
/// the delete loses to. So such a change records the delete it was made on
/// (<see cref="WalRecord.BuildsOnDelete"/>), and the opening starts from nothing there.
/// <para>
/// The rows can also be ahead of the log the leaf reads: after an opening from a snapshot, or when
/// it reads its own log again. An older change it then meets may have been deleted since, or may be
/// one that landed late and counts (issue #7036). The delete under the row tells them apart.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// The newest delete under each CRDT row that is live again. Kept until the key is deleted
    /// again, and stored with the snapshot (<see cref="LeafSnapshotBlob.DeletesUnderRows"/>), which
    /// may be all that a later opening reads of the delete.
    /// </summary>
    private Dictionary<string, HybridLogicalClock>? _deletesUnderRows;

    /// <summary>
    /// The keys of <see cref="_deletesUnderRows"/> whose delete no logged change has named yet, as
    /// after a batch's commit, which the leaf does not log. A snapshot keeps those also under a plain value.
    /// </summary>
    private HashSet<string>? _unnamedDeletes;

    /// <summary>
    /// Rows stamped up to here may stand on a delete that <see cref="_deletesUnderRows"/> lacks: they
    /// come from another leaf, or from a snapshot of a build that did not record it.
    /// </summary>
    private HybridLogicalClock _deletesUnknownUpTo;

    /// <summary>
    /// The delete that a change of <paramref name="key"/> stamped <paramref name="stamp"/> has to name;
    /// <paramref name="row"/> is what the key holds. Every change names it, not only the first after it: an
    /// opening can start between two of them, and read a change there that landed late and that the delete had
    /// removed (issue #7080). A batch's change, which has no stamp of its own yet, passes <see langword="default"/>.
    /// </summary>
    private HybridLogicalClock? DeleteUnder(string key, in LwwValue<byte[]> row, HybridLogicalClock stamp)
    {
        if (row.IsTombstone)
            NoteDeleteUnder(key, row.Timestamp);
        else if (row.Timestamp == default)
        {
            // The key has no row, so a range delete that passed over it left no tombstone. An older
            // change may still be on its way, land under that delete, and come back at an opening.
            // A copy that is older than the delete does not stand on it. The delete may visit this
            // shard once more under the same stamp, and then removes the copy.
            foreach (var (passed, tombstone) in _recentDeletes ?? [])
            {
                if ((stamp == default || stamp > tombstone.Timestamp) && passed.DeleteScope!.Covers(passed, key))
                    NoteDeleteUnder(key, tombstone.Timestamp);
            }
        }

        return _deletesUnderRows?.TryGetValue(key, out var delete) == true ? delete : null;
    }

    /// <summary>Whether the CRDT row of <paramref name="key"/> lives on a delete that is newer than <paramref name="stamp"/>.</summary>
    private bool IsBelowDeleteUnder(string key, HybridLogicalClock stamp) =>
        _deletesUnderRows?.TryGetValue(key, out var delete) == true && stamp < delete;

    private void NoteDeleteUnder(string key, HybridLogicalClock delete)
    {
        if (_deletesUnderRows?.TryGetValue(key, out var held) == true && held >= delete)
            return;
        (_deletesUnderRows ??= [])[key] = delete;
        (_unnamedDeletes ??= []).Add(key);
    }

    /// <summary>The change is in the log and names the delete.</summary>
    private void NoteDeleteNamed(string key, HybridLogicalClock? delete)
    {
        if (delete is not null && _deletesUnderRows?.TryGetValue(key, out var held) == true && held == delete)
            _unnamedDeletes?.Remove(key);
    }

    /// <summary>
    /// Whether a change or copy that is read had been applied before, and deleted since. Without
    /// knowing the delete, an older one than its row loses to it, as it did in v10.6.0. So does one
    /// that another shard logged before a migration brought the key here: the copy holds it, or it
    /// was deleted before the copy was made, and a later copy has a record of its own.
    /// </summary>
    private bool WasDeletedSince(in LatticeMutation change)
    {
        if (IsOtherShards(change))
            return Cache.TryPeekRow(change.Key, out var copied, out _) && !copied.IsTombstone && copied.Timestamp > change.Timestamp;

        if (_deletesUnderRows?.TryGetValue(change.Key, out var delete) == true)
            return change.Timestamp < delete && !(change.BuildsOnDelete >= delete);

        return change.Timestamp <= _deletesUnknownUpTo
            && Cache.TryPeekRow(change.Key, out var row, out _) && !row.IsTombstone && row.Timestamp > change.Timestamp;
    }

    private Dictionary<string, HybridLogicalClock>? CaptureDeletesUnderRows()
    {
        // A plain value that replaced a counter goes in with its own stamp. A leaf that opens from here does not know
        // of the counter, and hands the value over in a division as if there had been none (issue #7080).
        Dictionary<string, HybridLogicalClock>? captured = null;
        foreach (var key in Cache.ReplacedCrdtRows)
        {
            if (DeclaresKey(key) && Cache.TryPeekRow(key, out var plain, out _) && !plain.IsTombstone)
                (captured ??= [])[key] = plain.Timestamp;
        }

        if (_deletesUnderRows is not { Count: > 0 } held)
            return captured;

        // A key that was deleted again needs no entry: its row is the delete. Plain values lose to
        // it by their stamp, but a copied row may be a counter the leaf does not know as one yet.
        foreach (var key in held.Keys.Where(key => !DeclaresKey(key)
            || !Cache.TryPeekRow(key, out var row, out _) || row.IsTombstone
            || (_unnamedDeletes?.Contains(key) != true && !row.IsMigrated && !IsCrdtRow(key))).ToArray())
        {
            held.Remove(key);
            _unnamedDeletes?.Remove(key);
        }

        if (captured is null)
            return new(held);
        foreach (var (key, delete) in held)
            captured.TryAdd(key, delete);
        return captured;
    }

    private void AdoptDeletesUnderRows(LeafSnapshotBlob blob)
    {
        _deletesUnderRows = blob.DeletesUnderRows is { Count: > 0 } under ? new(under) : null;
        _unnamedDeletes = _deletesUnderRows is null ? null : [.. _deletesUnderRows.Keys];
        var captured = new HybridLogicalClock { WallClockTicks = blob.CapturedAtTicks };
        _deletesUnknownUpTo = blob.DeletesUnknownUpTo ?? HybridLogicalClock.Merge(state.State.Clock, captured);
    }

    /// <summary>Drops what a replayed change was not added to, before it is added.</summary>
    private void DropWhatWasDeletedUnder(in LatticeMutation change)
    {
        if (change.BuildsOnDelete is not { } delete)
            return;

        // A change logged beside this one can stand behind it in the log. The delete removed that one. Every
        // later change names the same delete, and one entry is enough.
        var isNew = !(_deletesUnderRows?.TryGetValue(change.Key, out var known) == true && known >= delete) || _unnamedDeletes?.Contains(change.Key) == true;
        NoteDeleteUnder(change.Key, delete);
        if (isNew)
            RememberDelete(new() { Kind = MutationKind.Delete, Key = change.Key, Timestamp = delete, DeleteScope = DeleteScope.NoneOpen }, LwwValue<byte[]>.Tombstone(delete));
        if (!Cache.TryPeekRow(change.Key, out var row, out _) || row.IsTombstone || row.Timestamp >= delete)
            return;

        // It stays marked as copied, or a later copy of the key would be refused (issue #7032).
        MergeIntoProjection(change.Key, LwwValue<byte[]>.Tombstone(StampToDropAt(change, delete, row)) with { IsMigrated = row.IsMigrated });
    }

    /// <summary>
    /// The stamp at which <paramref name="row"/> is dropped before <paramref name="change"/> is added.
    /// A change can carry the stamp of the delete it names, as a copy does that follows the one it
    /// replaces by a single step. A tombstone wins a tie, so it is stored at the row's own stamp then.
    /// </summary>
    internal static HybridLogicalClock StampToDropAt(in LatticeMutation change, HybridLogicalClock delete, in LwwValue<byte[]> row) =>
        change.Timestamp > delete ? delete : row.Timestamp;
}
