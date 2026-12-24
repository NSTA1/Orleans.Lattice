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
    /// after a batch's commit, which the leaf does not log. The key's next change names it.
    /// </summary>
    private HashSet<string>? _unnamedDeletes;

    /// <summary>
    /// Rows stamped up to here may stand on a delete that <see cref="_deletesUnderRows"/> lacks: they
    /// come from another leaf, or from a snapshot of a build that did not record it.
    /// </summary>
    private HybridLogicalClock _deletesUnknownUpTo;

    /// <summary>
    /// The delete that a change of <paramref name="key"/> stamped <paramref name="stamp"/> has to name;
    /// <paramref name="row"/> is what the key holds. One stamped below the delete, as a replicated one
    /// can be, always names it: a reader would take it for deleted otherwise. A batch's change, which
    /// has no stamp of its own yet, passes <see langword="default"/>.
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

        return _deletesUnderRows?.TryGetValue(key, out var delete) == true
            && (stamp < delete || _unnamedDeletes?.Contains(key) == true)
                ? delete
                : null;
    }

    /// <summary>
    /// A newer copy replaces an older one unless the leaf knows the key as a CRDT value and joins them.
    /// What the old one held and the new one lacks was deleted where they come from, and no copy says so.
    /// A row that a shard split or merge finds is only an older copy if it is marked as one, or if the
    /// key has moved away from here before.
    /// </summary>
    private void NoteReplacedCopy(string key, in LwwValue<byte[]> replaced, in LwwValue<byte[]> copy, bool isCrossShardMigration)
    {
        if (isCrossShardMigration && !replaced.IsMigrated && !IsKeyMovedAway(key))
            return;
        if (replaced.Timestamp != default && !replaced.IsTombstone && replaced.Timestamp < copy.Timestamp && !IsCrdtRow(key))
            NoteDeleteUnder(key, replaced.Timestamp with { Counter = replaced.Timestamp.Counter + 1 });
    }

    /// <summary>The batches of copies that are being logged, each with the stamps the copies came with.</summary>
    private List<Dictionary<string, LwwValue<byte[]>>>? _copiesBeingLogged;

    /// <summary>
    /// Whether <paramref name="copy"/> is older than the live row it finds, which the leaf does not know
    /// as a CRDT value. It would change nothing, but once a change has made the kind known, a reader of
    /// the log would join it with the row. So it is not logged.
    /// </summary>
    private bool IsOlderThanCopyUnder(string key, in LwwValue<byte[]> row, in LwwValue<byte[]> copy) =>
        !row.IsTombstone && copy.Timestamp < row.Timestamp && !IsCrdtRow(key) && DeclaresKey(key);

    /// <summary>
    /// Call when <paramref name="copy"/> lands. It replaces every older copy of the key, also one that
    /// landed while this one was being logged, and one that is still being logged and will land, or
    /// stands in the log, behind it. What only such a copy held was deleted where it came from.
    /// </summary>
    /// <param name="key">The key.</param>
    /// <param name="copy">The copy as it was sent.</param>
    /// <param name="found">The stamp of the row the copy found before it was logged.</param>
    /// <param name="isCrossShardMigration">Whether a shard split or merge sent it.</param>
    private void NoteCopiesBehind(string key, in LwwValue<byte[]> copy, HybridLogicalClock found, bool isCrossShardMigration)
    {
        if (copy.IsTombstone)
            return;

        if (Cache.TryPeekRow(key, out var row, out _) && row.Timestamp != found)
            NoteReplacedCopy(key, row, copy, isCrossShardMigration);
        foreach (var others in _copiesBeingLogged ?? [])
        {
            if (others.TryGetValue(key, out var older) && !older.IsTombstone && older.Timestamp < copy.Timestamp)
                NoteDeleteUnder(key, older.Timestamp with { Counter = older.Timestamp.Counter + 1 });
        }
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

    /// <summary>The change is in the log and names the delete, so no later one has to.</summary>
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
        if (_deletesUnderRows is not { Count: > 0 } held)
            return null;

        // A key that was deleted again needs no entry: its row is the delete. Plain values lose to
        // it by their stamp, but a copied row may be a counter the leaf does not know as one yet.
        foreach (var key in held.Keys.Where(key => !DeclaresKey(key)
            || !Cache.TryPeekRow(key, out var row, out _) || row.IsTombstone
            || (_unnamedDeletes?.Contains(key) != true && !row.IsMigrated && !IsCrdtRow(key))).ToArray())
        {
            held.Remove(key);
            _unnamedDeletes?.Remove(key);
        }

        return new(held);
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

        NoteDeleteUnder(change.Key, delete);
        // A change logged beside this one can stand behind it in the log. The delete removed that one.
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
