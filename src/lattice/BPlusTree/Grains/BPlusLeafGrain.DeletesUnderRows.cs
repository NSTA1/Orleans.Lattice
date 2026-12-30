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
    /// Keys whose delete removed a counter, set or map, as a snapshot or the leaf that handed the row over says it: the cache knows that
    /// only of rows it held itself. A plain value that is written over such a delete replaced a counter too (issue #7169). Not used to judge
    /// the changes of the log: until all of it is read, a late change can still be new to the row.
    /// </summary>
    private HashSet<string>? _deletedCounters;

    /// <summary>
    /// Rows stamped up to here may stand on a delete that <see cref="_deletesUnderRows"/> lacks: they
    /// come from another leaf, or from a snapshot of a build that did not record it.
    /// </summary>
    private HybridLogicalClock _deletesUnknownUpTo;

    /// <summary>
    /// The newest stamp of a row that was cleaned up. The leaf no longer knows of such a delete, and an opening from an
    /// older snapshot reads the changes from before it again. Not stored: the clean-up's record says it, and an opening
    /// that starts behind that starts behind the changes too, which are in the same log partition.
    /// </summary>
    private HybridLogicalClock _newestRemoved;

    private void NoteRemoved(HybridLogicalClock stamp)
    {
        if (stamp > _newestRemoved)
            _newestRemoved = stamp;
    }

    /// <summary>
    /// Call before a change stamped <paramref name="stamp"/> starts the row of <paramref name="key"/> anew: a row of it
    /// can have been deleted and cleaned up (issue #7078). The stamp the leaf remembers can be another key's, so a change
    /// that is not newer, or whose stamp is not known yet, does not name it.
    /// </summary>
    private void NoteRemovedUnder(string key, HybridLogicalClock stamp)
    {
        if (_newestRemoved != default && stamp > _newestRemoved)
            NoteDeleteUnder(key, _newestRemoved);
    }

    /// <summary>
    /// The delete that a change of <paramref name="key"/> stamped <paramref name="stamp"/> has to name;
    /// <paramref name="row"/> is what the key holds. Every change names it, not only the first after it: an
    /// opening can start between two of them, and read a change there that landed late and that the delete had
    /// removed (issue #7080). A batch's change, which has no stamp of its own yet, passes <see langword="default"/>.
    /// <paramref name="sent"/> is the delete a copy names, and <paramref name="isPlain"/> is set for one that says it is no CRDT value.
    /// </summary>
    private HybridLogicalClock? DeleteUnder(string key, in LwwValue<byte[]> row, HybridLogicalClock stamp, HybridLogicalClock? sent = null, bool isPlain = false)
    {
        // A copy brings the delete it stood on where it comes from.
        if (sent is { } there)
            NoteDeleteUnder(key, there);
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

            if (!isPlain)
                NoteRemovedUnder(key, stamp);
        }

        return _deletesUnderRows?.TryGetValue(key, out var delete) == true ? delete : null;
    }

    /// <summary>
    /// Whether <paramref name="row"/> is a plain value that was written here, or that replaced a CRDT value. It replaced all
    /// that is older, so a change older than the plain value a row began with is not in the row, and is never added to it
    /// (issue #7169). Of a copy the leaf does not know what it stands for.
    /// </summary>
    private bool HasReplacedWhatIsOlder(string key, in LwwValue<byte[]> row) =>
        !row.IsTombstone && row.Timestamp != default && (Cache.HasReplacedCrdtRow(key) || (!row.IsMigrated && Cache.GetMergeMode(key) is null));

    /// <summary>Call before a CRDT change is added to <paramref name="row"/>, and before it is logged, so that it names the plain value like a delete.</summary>
    private void NotePlainValueUnder(string key, in LwwValue<byte[]> row)
    {
        if (!HasReplacedWhatIsOlder(key, row))
            return;
        NoteDeleteUnder(key, row.Timestamp);
        if (_stampsBeforeEarlyCommits?.ContainsKey(key) == true)
            _stampsBeforeEarlyCommits[key] = row.Timestamp;
    }

    /// <summary>
    /// A batch has ended whose plain <paramref name="value"/> another shard, or the tree that is being copied, passed on. The row does not say that it
    /// is a plain one, as of any copy, but the batch does: it replaced all that is older, so an older copy that follows is not added to it.
    /// </summary>
    private void NotePassedOnPlainValue(string key, in LwwValue<byte[]> value)
    {
        if (value is { IsTombstone: false, IsMigrated: true } && Cache.TryPeekRow(key, out var row, out _) && row.Timestamp == value.Timestamp)
            NoteDeleteUnder(key, value.Timestamp);
    }

    /// <summary>
    /// Whether another cluster's plain <paramref name="row"/> is what the changes in this leaf's row were made on. A region is filled by an import while
    /// batches of the other cluster arrive already, and a change can come before the row that it was made on. The two are no rivals then, although the
    /// change is newer: both count. Not if this leaf knows something under its row that is as new as that one: the changes stand on that. Nor if it cannot
    /// know, as after a snapshot of v10.6.0: such a row is not one of a region that is being filled.
    /// </summary>
    /// <remarks>Only where a tree is declared to hold plain values. One that is declared as a CRDT joins what it gets in any case.</remarks>
    private bool WereChangesMadeOn(string key, in LwwValue<byte[]> row) =>
        !row.IsTombstone && row.OriginClusterId is { Length: > 0 } cluster && cluster != LocalOrigin && row.Value is { Length: > 0 }
        && Cache.GetMergeMode(key) is { } kind && kind != LatticeMergeMode.LwwRegister
        && Cache.TryPeekRow(key, out var own, out _) && !own.IsTombstone && row.Timestamp <= own.Timestamp && own.Timestamp > _deletesUnknownUpTo
        && !(NotedDeleteUnder(key) >= row.Timestamp)
        && IsStateOf(ResolveCrdtShapeRegistry().TryGet(LogicalTreeId(state.State.TreeId!), kind), row.Value);

    private bool BringsWhatChangesWereMadeOn(Dictionary<string, LwwValue<byte[]>> rows)
    {
        if (DeclaredMergeMode() is not LatticeMergeMode.LwwRegister)
            return false;
        foreach (var (key, row) in rows)
        {
            if (WereChangesMadeOn(key, row))
                return true;
        }

        return false;
    }

    /// <summary>
    /// Stores an imported row once it is logged: as <paramref name="value"/>, which holds this leaf's changes too if they were <paramref name="sent"/>'s, and
    /// what has been added to the row meanwhile. The log has that before the import then, where it would replace what it was made on. So the joined row has to be
    /// logged too, with <see cref="LogRowsLeftByCommitsAsync"/>.
    /// </summary>
    private void StoreImported(string key, LwwValue<byte[]> value, in LwwValue<byte[]> sent, ref Dictionary<string, LwwValue<byte[]>>? stranded, ref HybridLogicalClock newest)
    {
        var isJoined = value.Timestamp != sent.Timestamp;
        var isNew = false;
        if (WereChangesMadeOn(key, sent) && Cache.TryGetRow(key, out var row)
            && TryJoinMigratedCrdtRow(key, row, sent, told: null, knowsDeletes: true, out var joined, out _))
        {
            isNew = !joined.Value.AsSpan().SequenceEqual(value.Value);
            (value, isJoined) = (joined, true);
            if (joined.Timestamp > newest)
                newest = joined.Timestamp;
        }

        var kind = isJoined ? Cache.GetMergeMode(key) : null;
        StoreAdmittedEntry(key, value, ref stranded, isMerge: true);
        if (kind is not { } mode || !Cache.TryPeekRow(key, out var now, out _) || now.Timestamp != value.Timestamp)
            return;
        Cache.SetMergeMode(key, mode);
        NoteDeleteUnder(key, sent.Timestamp);
        if (isNew)
            (_rowsToTell ??= []).Add(RowLeftByCommit(key, now, mode, sent.Timestamp));
    }

    /// <summary>Whether the CRDT row of <paramref name="key"/> lives on a delete that is newer than <paramref name="stamp"/>.</summary>
    private bool IsBelowDeleteUnder(string key, HybridLogicalClock stamp) =>
        _deletesUnderRows?.TryGetValue(key, out var delete) == true && stamp < delete;

    /// <summary>The newest delete noted under the row of <paramref name="key"/>.</summary>
    private HybridLogicalClock? NotedDeleteUnder(string key) =>
        _deletesUnderRows?.TryGetValue(key, out var delete) == true ? delete : null;

    /// <summary>
    /// Whether <paramref name="delete"/> removed what a record holds that is read. One of the same stamp too, as a joined
    /// copy can have: it is logged before the delete arrives. So can a change that expired, because the row was cleaned
    /// up at its own stamp (issue #7142). A copy that does not say what had been deleted under it is left alone then, because the leaf
    /// may have noted the copy's own stamp (<see cref="NoteWhatWasPassedOver"/>).
    /// </summary>
    internal static bool IsRemovedBy(in LatticeMutation change, HybridLogicalClock delete) =>
        (change.Timestamp < delete || ((change.KnowsDeletes || change.Delta is not null) && change.Timestamp == delete))
        && !(change.BuildsOnDelete >= delete);

    /// <summary>
    /// Whether a row stamped <paramref name="stamp"/>, which knows of the delete <paramref name="own"/>, was put on the
    /// newer <paramref name="delete"/>. A delete removes a row of the same stamp, so one that is only as new was put on
    /// it if it names it.
    /// </summary>
    private static bool StandsOn(HybridLogicalClock stamp, HybridLogicalClock? own, HybridLogicalClock? delete) =>
        delete is not { } newest || stamp > newest || (stamp == newest && own == newest);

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

        // A plain value has replaced all that is older (issue #7146).
        if (Cache.TryPeekRow(change.Key, out var plain, out _) && plain.Timestamp > change.Timestamp && HasReplacedWhatIsOlder(change.Key, plain))
            return true;

        if (_deletesUnderRows?.TryGetValue(change.Key, out var delete) == true)
            return IsRemovedBy(change, delete);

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

    /// <summary>
    /// For a snapshot: <see cref="CaptureDeletesUnderRows"/>, and without a stamp the deleted rows that had been a counter, set or map. Their own stamp says when.
    /// </summary>
    private Dictionary<string, HybridLogicalClock>? CaptureDeletesForSnapshot()
    {
        var captured = CaptureDeletesUnderRows();
        _deletedCounters?.RemoveWhere(key => !DeclaresKey(key) || !Cache.TryPeekRow(key, out var row, out _) || !HoldsOnDeletedCounter(key, row));
        foreach (var key in Cache.ReplacedCrdtRows.Concat(_deletedCounters ?? []))
        {
            if (DeclaresKey(key) && Cache.TryPeekRow(key, out var row, out _))
                (captured ??= [])[key] = row.IsTombstone ? default : row.Timestamp;
        }

        return captured;
    }

    private bool HoldsOnDeletedCounter(string key, in LwwValue<byte[]> row) =>
        _deletedCounters?.Contains(key) == true && (row.IsTombstone || Cache.GetMergeMode(key) is null);

    private void AdoptDeletesUnderRows(LeafSnapshotBlob blob)
    {
        _deletesUnderRows = blob.DeletesUnderRows?.Where(static under => under.Value != default).ToDictionary() is { Count: > 0 } known ? known : null;
        _unnamedDeletes = _deletesUnderRows is null ? null : [.. _deletesUnderRows.Keys];
        _deletedCounters = blob.DeletesUnderRows?.Where(static under => under.Value == default).Select(static under => under.Key).ToHashSet();
        var captured = new HybridLogicalClock { WallClockTicks = blob.CapturedAtTicks };
        _deletesUnknownUpTo = blob.DeletesUnknownUpTo ?? HybridLogicalClock.Merge(state.State.Clock, captured);
    }

    /// <summary>
    /// A change that names a batch's plain value was made on it, so that batch was confirmed before. An opening reads its end
    /// only after all changes, and the value would lose to them (issue #7172).
    /// </summary>
    private void TakeBatchValueItWasMadeOn(string key, HybridLogicalClock named)
    {
        foreach (var batch in _batchesByKey.Of(key) ?? [])
        {
            if (_pendingTx!.GetValueOrDefault(batch)?.TryGetValue(key, out var value) == true && !value.IsTombstone && value.Timestamp == named
                && !IsCrdtChange(batch, key))
            {
                MergeIntoProjection(key, value);
                return;
            }
        }
    }

    /// <summary>Drops what a replayed change was not added to, before it is added.</summary>
    private void DropWhatWasDeletedUnder(in LatticeMutation change)
    {
        if (change.BuildsOnDelete is not { } delete)
            return;
        TakeBatchValueItWasMadeOn(change.Key, delete);

        // A change logged beside this one can stand behind it in the log. The delete removed that one. Every
        // later change names the same delete, and one entry is enough.
        var ownDelete = NotedDeleteUnder(change.Key);
        var isNew = !(ownDelete >= delete) || _unnamedDeletes?.Contains(change.Key) == true;
        NoteDeleteUnder(change.Key, delete);
        if (isNew)
            RememberDelete(new() { Kind = MutationKind.Delete, Key = change.Key, Timestamp = delete, DeleteScope = DeleteScope.NoneOpen }, LwwValue<byte[]>.Tombstone(delete));
        if (HidesWhatWasDeleted(change, ownDelete, delete)
            || (!change.IsMerge && !IsOtherShards(change) && HidesLateChangeInAnyOrder(change.Key, delete, ownDelete)))
        {
            ReplaceWithDelete(change.Key, delete);
            return;
        }

        if (!Cache.TryPeekRow(change.Key, out var row, out _) || row.IsTombstone || row.Timestamp > delete
            || (row.Timestamp == delete && (ownDelete == delete || !IsCrdtRow(change.Key) || HasReplacedWhatIsOlder(change.Key, row) || HoldsUntoldCopy(change.Key, row))))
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
