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
        !row.IsTombstone && row.Timestamp != default && (Cache.HasReplacedCrdtRow(key) || (!row.IsMigrated && Cache.GetMergeMode(key) is null && !MayBePeersWholeState(row)));

    /// <summary>A snapshot of v10.6.0 does not say of a row with another cluster's name whether it is that one's whole state (<see cref="IsPeersWholeState"/>). If it is, a change dropped for it is lost.</summary>
    private bool MayBePeersWholeState(in LwwValue<byte[]> row) =>
        row.Timestamp <= _deletesUnknownUpTo && row.OriginClusterId is { Length: > 0 } && IsCrdtTree;

    /// <summary>
    /// Whether the record is what the receiver of another cluster's whole state writes, in a tree that declares a CRDT kind: that state joined with the row (<c>ReplicationApplier</c>). It looks like
    /// a plain value and has replaced nothing. So no change is cancelled for it, and one that it lacks counts although it is older (issue #7131). A caller's own plain write is refused in such a tree, and one from
    /// before it was declared has this cluster's name. <see cref="WalCommitLogWriter"/> puts that on each record without one.
    /// </summary>
    private bool IsPeersWholeState(in LatticeMutation write) =>
        write is { Kind: MutationKind.Set, Mode: not LatticeMergeMode.LwwRegister, IsPrepared: false, IsBackstop: false, IsMerge: false, IsTombstone: false, Delta: null, JoinedAs: null }
        && RowOrigin(write.OriginClusterId) is not null;

    /// <summary>Call before such a state is stored. It stands on the delete or the plain value, from before the tree was declared, that the key held: what another cluster changed before that is gone.</summary>
    private void NoteDeleteUnderWholeState(string key)
    {
        if (!Cache.TryPeekRow(key, out var row, out _))
            return;
        if (row.IsTombstone)
            NoteDeleteUnder(key, row.Timestamp);
        else
            NotePlainValueUnder(key, row);
    }

    /// <summary>Call after such a state was stored. The row is of the declared kind, and no plain value.</summary>
    private void NoteKindOfWholeState(string key, HybridLogicalClock stamp)
    {
        if (Cache.TryPeekRow(key, out var row, out _) && !row.IsTombstone && row.Timestamp == stamp)
            Cache.SetMergeMode(key, ResolveMergeMode());
    }

    /// <summary>
    /// Whether the change that comes in was made in another cluster, before the delete or plain value that <paramref name="row"/> is or stands on.
    /// There the change came first and is gone, so it is not added here either (issue #7131). A change that only says an older stamp and no other
    /// cluster was made just now.
    /// </summary>
    private bool IsRemovedBeforeItCame(string key, in LwwValue<byte[]> row)
    {
        if (!IsMadeElsewhere(out var madeAt))
            return false;
        if (row.IsTombstone || HasReplacedWhatIsOlder(key, row))
            return madeAt <= ReplacedAt(key, row.Timestamp);
        return _deletesUnderRows?.TryGetValue(key, out var removedUpTo) == true && madeAt <= ReplacedAt(key, removedUpTo);
    }

    /// <summary>Whether the change that comes in is another cluster's, which made it at <paramref name="madeAt"/>.</summary>
    private bool IsMadeElsewhere(out HybridLogicalClock madeAt)
    {
        madeAt = LatticeHlcOverrideContext.Current ?? default;
        return madeAt != default && LatticeOriginContext.Current is { Length: > 0 } origin && origin != LocalOrigin;
    }

    /// <summary>Call before a CRDT change is added to <paramref name="row"/>, and before it is logged, so that it names the plain value like a delete.</summary>
    private void NotePlainValueUnder(string key, in LwwValue<byte[]> row)
    {
        if (HasReplacedWhatIsOlder(key, row))
            NoteValueUnder(key, row.Timestamp);
    }

    /// <summary>The same for a plain value stamped <paramref name="stamp"/> that is known to have replaced all that is older, also if it came here in a copy.</summary>
    private void NoteValueUnder(string key, HybridLogicalClock stamp)
    {
        NoteDeleteUnder(key, stamp);
        if (_stampsBeforeEarlyCommits?.ContainsKey(key) == true)
            _stampsBeforeEarlyCommits[key] = stamp;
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
        if (change is { ExpiresAtTicks: not 0, IsTombstone: false } && AddsNothingTo(plain, new() { Timestamp = change.Timestamp, ExpiresAtTicks = change.ExpiresAtTicks }))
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
    /// only after all changes, and the value would lose to them (issue #7172). <see langword="true"/> if it is such a value, which is then under the change and was not deleted there.
    /// </summary>
    private bool TakeBatchValueItWasMadeOn(string key, HybridLogicalClock named)
    {
        foreach (var batch in _batchesByKey.Of(key) ?? [])
        {
            if (_pendingTx!.GetValueOrDefault(batch)?.TryGetValue(key, out var value) == true && !value.IsTombstone && value.Timestamp == named
                && !IsCrdtChange(batch, key))
            {
                MergeIntoProjection(key, value);
                return true;
            }
        }

        return false;
    }

    /// <summary>Drops what a replayed change was not added to, before it is added.</summary>
    private void DropWhatWasDeletedUnder(in LatticeMutation change)
    {
        if (change.BuildsOnDelete is not { } delete)
            return;
        if (IsOtherShards(change) && OtherShardsCopies.IsToldPlainValue(change))
        {
            // It is not noted, but it replaces what is known only from another shard and older, which would be joined with it in a tree that declares a counter, set or map.
            if (Cache.TryPeekRow(change.Key, out var older, out _) && !older.IsTombstone && older.Timestamp < change.Timestamp && IsCrdtRow(change.Key))
                RemoveEntry(change.Key);
            return;
        }

        // A record of the same stamp is that value itself, logged once more when the batch ended.
        var isBatchsValue = change.Timestamp != delete && TakeBatchValueItWasMadeOn(change.Key, delete);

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

        if (!Cache.TryPeekRow(change.Key, out var row, out _) || row.IsTombstone || row.Timestamp > delete)
            return;

        // The copied plain value that names itself: it is the whole value, and what else a joined row has at its stamp is gone. Not by a delete, which would win over it there.
        if (change.Timestamp == delete && row.Timestamp == delete && change.Value is { } whole && IsCrdtRow(change.Key))
        {
            if (!whole.AsSpan().SequenceEqual(row.Value))
                RemoveEntry(change.Key);
            return;
        }

        // A row that had expired when the change was made. A change that was added to it would have its expiry.
        if (row.Timestamp == delete && change.ExpiresAtTicks == 0 && CountsAsDeleted(row, change.Timestamp))
        {
            ReplaceWithDelete(change.Key, delete);
            return;
        }

        if (row.Timestamp == delete && (isBatchsValue || ownDelete == delete || !IsCrdtRow(change.Key) || HasReplacedWhatIsOlder(change.Key, row) || HoldsUntoldCopy(change.Key, row)))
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
