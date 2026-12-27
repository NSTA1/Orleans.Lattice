using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// CRDT changes that land in the log late (issue #7082). A change is still being logged when its leaf opens on another
/// silo. The leaf does not know of it, and if the first silo's clock was ahead, its stamp is newer than that of a delete
/// that comes after it. By the stamps the next opening kept the row, with all that the delete had removed.
/// <para>
/// A leaf gives a delete a stamp above all that it knows, and one that leaves a newer row alone says so or does not list
/// the key. So a newer row that does not know the delete has a late change in it, and the delete removes the row all the
/// same. The late change is gone with it if it stands before the delete in the key's own part of the log.
/// </para>
/// </summary>
/// <remarks>
/// The model is <c>spec/wal/WalDeleteOrder.tla</c>, variants <c>LateRecord</c> and <c>LateSnapshot</c>. An opening applies
/// range deletes last, so there a confirmed change that came after the delete looks the same unless it names the delete.
/// Each change says whether it knows of one (<see cref="WalRecord.KnowsDeletes"/>). Where it does not, the row is left as
/// it is (<see cref="_unplacedChanges"/>), as before.
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// What a row held before a change was added that does not name the delete known under it, and that delete. If the
    /// delete is read after the change, the change was there first and is gone too. Forgotten with the next store of the row.
    /// </summary>
    private Dictionary<string, (HybridLogicalClock Delete, LwwValue<byte[]> Row, LatticeMergeMode? Kind)>? _rowsBeforeLateChanges;

    /// <summary>
    /// By key, up to which stamp a delete may have come before something in the row that does not name it: the newest change
    /// that does not say what it knows, as from v10.6.0, or that comes from another region or shard, the row that was
    /// cleaned up last, or a plain value that a counter began with (<see cref="NoteCopyUnder(string)"/>). A snapshot takes them
    /// along (<see cref="LeafSnapshotBlob.UnplacedChanges"/>). Most of them are done with once the leaf has read its log.
    /// </summary>
    private Dictionary<string, HybridLogicalClock>? _unplacedChanges;

    /// <summary>
    /// Deletes that have left a row of an old snapshot alone. While the leaf reads on, a newer one can follow, and with an older
    /// one noted it would no longer judge the changes in between by the row (<see cref="WasDeletedSince"/>).
    /// </summary>
    private Dictionary<string, HybridLogicalClock>? _deletesToNoteOnceRead;

    /// <summary>Call once the log has been read, when no delete can follow. <paramref name="opens"/> is not set for a leaf that is open already.</summary>
    private void SettleLateChangesOnceRead(bool opens)
    {
        _rowsBeforeLateChanges = null;
        foreach (var (key, delete) in _deletesToNoteOnceRead ?? [])
        {
            if (IsNewerCrdtRow(key, delete, out _))
                NoteDeleteUnder(key, delete);
        }

        _deletesToNoteOnceRead = null;
        if (opens)
            _unplacedChanges = null;
    }

    private void NoteUnplacedChange(string key, HybridLogicalClock stamp)
    {
        if (_unplacedChanges?.TryGetValue(key, out var held) != true || held < stamp)
            (_unplacedChanges ??= new(StringComparer.Ordinal))[key] = stamp;
    }

    /// <summary>Call when the row of <paramref name="key"/> is replaced or removed.</summary>
    private void ForgetLateChange(string key, bool isDeleted)
    {
        _rowsBeforeLateChanges?.Remove(key);
        if (!isDeleted)
            return;
        _unplacedChanges?.Remove(key);
        _stampsBeforeEarlyCommits?.Remove(key);
    }

    internal static bool SaysWhatWasDeleted(in LatticeMutation change) => change.KnowsDeletes || change.BuildsOnDelete is not null;

    private (HybridLogicalClock Delete, LwwValue<byte[]> Row, LatticeMergeMode? Kind)? RowBeforeLateChange(string key) =>
        _rowsBeforeLateChanges?.TryGetValue(key, out var before) == true ? before : null;

    /// <summary>
    /// Call once a replayed <paramref name="change"/> is in the row, with what the row held <paramref name="before"/> and
    /// what <see cref="RowBeforeLateChange"/> said then.
    /// </summary>
    private void NoteLateChange(
        in LatticeMutation change, in LwwValue<byte[]> before, LatticeMergeMode? kind,
        (HybridLogicalClock Delete, LwwValue<byte[]> Row, LatticeMergeMode? Kind)? earlier)
    {
        var isOthers = !string.IsNullOrEmpty(RowOrigin(change.OriginClusterId)) || IsOtherShards(change);
        if (isOthers || !SaysWhatWasDeleted(change))
            NoteUnplacedChange(change.Key, change.Timestamp);
        if (!isOthers && NotedDeleteUnder(change.Key) is { } delete && !(change.BuildsOnDelete >= delete) && !HoldsUntoldCopy(change.Key, before))
            (_rowsBeforeLateChanges ??= new(StringComparer.Ordinal))[change.Key] = earlier?.Delete == delete ? earlier.Value : (delete, before, kind);
    }

    /// <summary>
    /// Whether the row of <paramref name="key"/> is newer than <paramref name="delete"/> only because a late change is in it.
    /// <paramref name="known"/> is the newest delete that the row is known to stand on. A commit applied early makes a row
    /// newer too, and of a copy, or a row from an old snapshot, the leaf does not know what had been deleted under it.
    /// </summary>
    private bool HidesLateChange(string key, HybridLogicalClock delete, HybridLogicalClock? known) =>
        !(known >= delete) && IsNewerCrdtRow(key, delete, out var row)
        && string.IsNullOrEmpty(row.OriginClusterId) && !row.IsMigrated && !HoldsUntoldCopy(key, row)
        && _rowsOfOtherShards?.Contains(key) != true && _stampsBeforeEarlyCommits?.ContainsKey(key) != true
        && !(_unplacedChanges?.TryGetValue(key, out var unplaced) == true && unplaced >= delete);

    private bool IsNewerCrdtRow(string key, HybridLogicalClock delete, out LwwValue<byte[]> row) =>
        Cache.TryPeekRow(key, out row, out _) && !row.IsTombstone && row.Timestamp >= delete && IsCrdtRow(key) && !HasReplacedWhatIsOlder(key, row);

    /// <summary>
    /// The same where the place of the <paramref name="delete"/> in the log says nothing: for a range delete, and for one
    /// that a later change names. A change made once the delete was cleaned up may not name it.
    /// </summary>
    private bool HidesLateChangeInAnyOrder(string key, HybridLogicalClock delete, HybridLogicalClock? known) =>
        HidesLateChange(key, delete, known) && !MayHaveBeenCleanedUp(delete);

    /// <summary>
    /// Stores the <paramref name="tombstone"/> of a delete that is read, also where a late change has made the row newer.
    /// A delete that came from elsewhere, or of v10.6.0, does not tell what it left alone, and goes by its stamp.
    /// </summary>
    private void StoreReplayedDelete(in LatticeMutation delete, string key, in LwwValue<byte[]> tombstone)
    {
        var isSingle = delete.EndExclusiveKey is null;
        if (!IsOwnDeleteWithScope(delete) || !string.IsNullOrEmpty(tombstone.OriginClusterId) || IsOtherShards(delete))
        {
            MergeIntoProjection(key, tombstone);
            return;
        }

        // A single delete is in the same part of the log as the change, so their order there is known.
        if (isSingle && RowBeforeLateChange(key) is { } before && before.Delete == delete.Timestamp)
        {
            RemoveEntry(key);
            MergeIntoProjection(key, before.Row.Timestamp == default ? tombstone : before.Row);
            if (before.Kind is { } kind && !before.Row.IsTombstone && before.Row.Timestamp != default)
                Cache.SetMergeMode(key, kind);
            return;
        }

        if (isSingle ? HidesLateChange(key, delete.Timestamp, NotedDeleteUnder(key)) : HidesLateChangeInAnyOrder(key, delete.Timestamp, NotedDeleteUnder(key)))
            RemoveEntry(key);
        else if (IsNewerCrdtRow(key, delete.Timestamp, out var row))
        {
            // The next change has to name it, or it would be taken for a late one.
            if (row.Timestamp > _deletesUnknownUpTo || NotedDeleteUnder(key) is not null)
                NoteDeleteUnder(key, delete.Timestamp);
            else if (!(_deletesToNoteOnceRead?.TryGetValue(key, out var newest) == true && newest >= delete.Timestamp))
                (_deletesToNoteOnceRead ??= new(StringComparer.Ordinal))[key] = delete.Timestamp;
        }

        MergeIntoProjection(key, tombstone);
    }

    internal static bool IsOwnDeleteWithScope(in LatticeMutation delete) =>
        delete is { DeleteScope: not null, IsMerge: false, IsBackstop: false } && (delete.EndExclusiveKey is null || delete.MatchedKeys is not null);

    /// <summary>The notes a snapshot takes along.</summary>
    private Dictionary<string, HybridLogicalClock>? CaptureUnplacedChanges()
    {
        foreach (var key in _unplacedChanges?.Keys ?? Enumerable.Empty<string>())
        {
            if (!DeclaresKey(key))
                _unplacedChanges!.Remove(key);
        }

        Dictionary<string, HybridLogicalClock>? captured = _unplacedChanges is { Count: > 0 } held ? new(held, StringComparer.Ordinal) : null;
        foreach (var key in _stampsBeforeEarlyCommits?.Keys ?? Enumerable.Empty<string>())
        {
            if (Cache.TryPeekRow(key, out var row, out _) && !row.IsTombstone)
                (captured ??= new(StringComparer.Ordinal))[key] = row.Timestamp;
        }

        return captured;
    }
}
