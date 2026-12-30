using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Changes of batches that a delete has removed since (issue #7044). A snapshot can hold more of the log than it claims.
/// A leaf that opens from it then reads a prepare again whose batch has long ended, asks how, and adds the change once
/// more. That brings back what was deleted. So the snapshot names the changes that a delete has removed.
/// </summary>
/// <remarks>
/// Any other change is added again, to a row that has it. It has to be: a change with an expiry that is read again before
/// it puts that on the row, and the batch's takes it off, as it did the first time.
///
/// It names what is settled, not how far the leaf has read and what is open. A name that is missing brings a deleted
/// amount back, as before; the other way round it would lose a change. The model
/// <c>spec/wal/WalDeleteOrder.tla</c>, variant <c>BatchSnapshot</c>, says the same by <c>taken</c> and <c>open</c>.
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// The CRDT changes this activation has settled, or passed over, with an offset their prepare does not stand above, and
    /// the stamp of the row that then held them; zero for one that a delete had removed. Kept until a snapshot claims it
    /// and the leaf's own position has passed it: a leaf that is open reads on from there, and may read it again.
    /// Also how far the leaf had read the partition of its shard's ends by then: the batch's end stands behind that. That is -1 for one that
    /// an opening settles. It can begin behind the end already, and hear from the registry how the batch ended.
    /// </summary>
    private Dictionary<(Guid Batch, string Key), (long Offset, HybridLogicalClock HeldAt, long EndsRead)>? _settledChanges;

    /// <summary>
    /// By key, the offset and stamp of the record of the newest row that came here from another leaf. One for each such key,
    /// until the leaf's position has passed the record. They are apart from the changes, so that many rows push out none of those.
    /// </summary>
    private Dictionary<string, (long Offset, HybridLogicalClock HeldAt, long EndsRead)>? _copiesTakenIn;

    private const int FirstSweepOfSettledChanges = 1_000;
    private const int MaxSettledChanges = 20_000;
    private int _sweepSettledChangesAt = FirstSweepOfSettledChanges;
    private int _sweepCopiesAt = FirstSweepOfSettledChanges;

    /// <summary>Those the snapshot has named that the leaf opens from, until it has read its log.</summary>
    private HashSet<(Guid Batch, string Key)>? _settledBySnapshot;

    /// <summary>
    /// Changes that are in the rows of the snapshot the leaf opens from, with the stamp of the row that held each when it was settled, until
    /// the leaf reads their prepare. From then on they are among <see cref="_settledChanges"/>, as if this activation had settled them. So are those that
    /// an open batch needs, once the leaf has opened (<see cref="KeepHeldChangesStillNeeded"/>).
    /// </summary>
    private Dictionary<(Guid Batch, string Key), HybridLogicalClock>? _heldBySnapshot;

    /// <summary>
    /// How many changes in its rows a snapshot names at most, about 60 KB. One that it does not name can be added once more to a plain
    /// value that a batch has written since, as before. As many again that an open batch needs: if there are more, it names none of them and says so.
    /// </summary>
    internal const int MaxSettledChangesInSnapshot = 1_000;

    /// <summary>How much of such names a new leaf's row holds at most: the store refuses a row that is too large.</summary>
    internal const int MaxSettledChangeBytesAtBirth = 16 * 1024;

    /// <summary>
    /// In place of a batch: an open batch needs changes of this key that are not named, because they were too many. The leaf then gives up the key's
    /// log partition at its next division, as if they did not fit into the birth. The next leaf takes in all that it reads there, as on v10.6.0.
    /// </summary>
    private static readonly Guid NotAllNamed = Guid.Empty;

    /// <summary>By log partition, the highest offset of a prepare this activation has taken in.</summary>
    private Dictionary<int, long>? _highestPrepares;

    private int PartitionOfKey(string key, int partitions) => WalPartitionHash.Compute(key, Math.Max(1, partitions));

    /// <summary>A prepare was taken in. Its offset is negative if the log did not say it.</summary>
    private void NoteHighestPrepare(int partition, long offset)
    {
        if (offset < 0)
            offset = long.MaxValue;
        _highestPrepares ??= [];
        if (!_highestPrepares.TryGetValue(partition, out var highest) || highest < offset)
            _highestPrepares[partition] = offset;
    }

    /// <summary>The rows hold what the batch did to <paramref name="key"/> from now on, unless a delete has just <paramref name="removed"/> it.</summary>
    private void NoteChangeSettled(Guid batch, string key, bool removed = false) =>
        KeepSettledChange(
            batch, key,
            _highestPrepares?.TryGetValue(PartitionOfKey(key, _options?.WalPartitions ?? 1), out var highest) == true ? highest : long.MaxValue,
            !removed && Cache.TryPeekRow(key, out var row, out _) ? row.Timestamp : default,
            _replayBarrierSatisfied ? GetCurrentCheckpointForPartition(CommitPartition(_options?.WalPartitions ?? 1)) : -1);

    /// <summary>
    /// Drops those the leaf's position has passed when many have come together. If the limit is reached all the same it begins anew: what it forgets can come
    /// back once deleted, as before. Of those that an open batch needs (<see cref="OldestWaiting"/>) it notes then that they are not known any more.
    /// </summary>
    private void KeepSettledChange(Guid batch, string key, long offset, HybridLogicalClock heldAt = default, long endsRead = -1) =>
        Keep(_settledChanges ??= [], (batch, key), static ((Guid, string Key) change) => change.Key, offset, heldAt, endsRead, ref _sweepSettledChangesAt);

    private void Keep<TKey>(
        Dictionary<TKey, (long Offset, HybridLogicalClock HeldAt, long EndsRead)> settled, TKey entry, Func<TKey, string> keyOf,
        long offset, HybridLogicalClock heldAt, long endsRead, ref int sweepAt)
        where TKey : notnull
    {
        var isKnown = settled.TryGetValue(entry, out var known);
        if (isKnown || settled.Count < sweepAt)
        {
            settled[entry] = (Math.Max(known.Offset, offset), known.HeldAt > heldAt ? known.HeldAt : heldAt, isKnown ? Math.Min(known.EndsRead, endsRead) : endsRead);
            return;
        }

        var waiting = OldestWaiting(BatchesOpenFrom(string.Empty));
        foreach (var (claimed, (at, held, _)) in settled)
        {
            var key = keyOf(claimed);
            if (at <= GetPersistedCheckpointForPartition(PartitionOfKey(key, _options?.WalPartitions ?? 1)) && !IsNeeded(waiting, key, held))
                settled.Remove(claimed);
        }

        if (settled.Count >= MaxSettledChanges)
        {
            foreach (var (claimed, (_, held, _)) in settled)
            {
                if (IsNeeded(waiting, keyOf(claimed), held))
                    KeepNewer(_heldBySnapshot ??= [], (NotAllNamed, keyOf(claimed)), held);
            }

            settled.Clear();
        }

        sweepAt = Math.Clamp(settled.Count * 2, FirstSweepOfSettledChanges, MaxSettledChanges);
        settled[entry] = (offset, heldAt, endsRead);
    }

    /// <summary>Whether a delete has removed what this prepare's batch did to its key, so that it is not taken in again.</summary>
    private bool IsSettledChange(in LatticeMutation prepare, long? offset)
    {
        if (!prepare.IsPrepared || prepare.Delta is null || (_settledBySnapshot is null && _settledChanges is null && _copiesTakenIn is null && _settledAtBirth is null))
            return false;
        if (WasSettledBeforeBirth(prepare, offset))
            return true;
        var change = (prepare.TransactionId, prepare.Key);
        (long Offset, HybridLogicalClock HeldAt, long EndsRead)? removed =
            _settledChanges?.TryGetValue(change, out var settled) == true && WasRemovedSince(prepare.Key, settled.HeldAt)
                && (settled.HeldAt == default || prepare.Timestamp <= settled.HeldAt) ? settled : null;
        if (removed is not null || _settledBySnapshot?.Contains(change) == true)
            return !WasPreparedAfterDelete(prepare, isBehindFirst: removed is { } first && first.HeldAt == default && offset > first.Offset);
        return offset is { } at && WasInRemovedCopy(prepare, at);
    }

    /// <summary>
    /// Whether a batch prepared this change again after the key was deleted, because the first prepare was given up. The
    /// delete removed only the first. The second names the delete, whatever its clock says. One that a silo of v10.6.0
    /// logged does not: it is told by its place behind the first and by its stamp. A leaf that the batch was handed on by can
    /// have logged the first once more behind the delete, and that copy has the first one's stamp.
    /// </summary>
    private bool WasPreparedAfterDelete(in LatticeMutation prepare, bool isBehindFirst) =>
        DeleteUnderPrepare(prepare.Key) is { } delete
        && (prepare.BuildsOnDelete >= delete || (isBehindFirst && prepare.BuildsOnDelete is null && prepare.Timestamp > delete));

    /// <summary>
    /// A row came here from another leaf. The changes of the batches that had ended there are in it, but the row does not
    /// name them, and their prepares stand below it in the same log partition.
    /// </summary>
    private void NoteCopyTakenIn(string key, long offset, HybridLogicalClock stamp) =>
        Keep(_copiesTakenIn ??= new(StringComparer.Ordinal), key, static copied => copied, offset, stamp, endsRead: -1, ref _sweepCopiesAt);

    /// <summary>
    /// Whether this prepare's change was in such a row, which a delete has removed since (issue #7162), or was removed before the row came. A batch
    /// that was still open there has a marker here, and one that is open here is not over.
    /// </summary>
    private bool WasInRemovedCopy(in LatticeMutation prepare, long offset) =>
        _copiesTakenIn?.TryGetValue(prepare.Key, out var copy) == true
        && offset < copy.Offset && prepare.Timestamp <= copy.HeldAt
        && (WasRemovedSince(prepare.Key, copy.HeldAt) || prepare.Timestamp < NotedDeleteUnder(prepare.Key))
        && _pendingTx?.GetValueOrDefault(prepare.TransactionId)?.ContainsKey(prepare.Key) != true
        && !AwaitsValueOfOpenBatch(prepare.TransactionId, prepare.Key);

    private bool AwaitsValueOfOpenBatch(Guid batch, string key) =>
        !IsTerminalWitnessed(batch, key) && Markers().Any(open => open.Key == key && open.Value.Contains(batch));

    /// <summary>
    /// The CRDT changes that an opening has dropped because a batch deletes their key and was prepared later. Not those that
    /// an ordinary delete dropped: the row that such a change left over that delete tells that it came after it.
    /// </summary>
    private HashSet<(Guid Batch, string Key)>? _changesRemovedByBatches;

    /// <summary>
    /// Whether this is the row that a batch's end left, and the end of a later batch that deletes the key has been applied
    /// already. An opening can do that before it reads the row. All else in the row has a record of its own.
    /// </summary>
    private bool WasLoggedForRemovedChange(in LatticeMutation row) =>
        (row.IsRowLeftByCommit || row.IsBackstop) && _changesRemovedByBatches?.Contains((row.TransactionId, row.Key)) == true;

    /// <summary>A batch's end has brought its change of <paramref name="key"/> with it, and the row holds that. The prepare stands below <paramref name="offset"/>, where the change was logged.</summary>
    private void NoteBroughtChangeSettled(Guid batch, string key, long offset) =>
        KeepSettledChange(batch, key, offset < 0 ? long.MaxValue : offset, Cache.TryPeekRow(key, out var row, out _) ? row.Timestamp : default);

    private bool WasRemovedSince(string key, HybridLogicalClock heldAt) =>
        heldAt == default || !Cache.TryPeekRow(key, out var row, out _) || row.IsTombstone || NotedDeleteUnder(key) >= heldAt
        || (row.Timestamp > heldAt && HasReplacedWhatIsOlder(key, row));

    /// <summary>
    /// Whether this open leaf has settled the batch's change of <paramref name="key"/> already and has only read its prepare again. One
    /// that was removed before the batch ended is not meant: the batch can have prepared it anew since.
    /// </summary>
    private bool IsSettledChangeReadAgain(Guid batch, string key, out HybridLogicalClock heldAt)
    {
        heldAt = _settledChanges?.TryGetValue((batch, key), out var settled) == true ? settled.HeldAt : default;
        return heldAt != default;
    }

    /// <summary>
    /// An open leaf reads its log again beside live writes. It can have read a prepare while the row still held the change, and
    /// a plain value or a delete has replaced that before the batch's end is read. The change is not to be added once more then.
    /// </summary>
    private void DropSettledChangesReplacedSince(Guid batch)
    {
        if (_settledChanges is null || _pendingTxDeltas?.TryGetValue(batch, out var changes) != true)
            return;
        foreach (var key in changes!.Keys)
        {
            if (IsSettledChangeReadAgain(batch, key, out var heldAt) && WasRemovedSince(key, heldAt))
                DropSettledChange(batch, key);
        }
    }

    /// <summary>The batch's end does nothing to <paramref name="key"/> any more, and no snapshot names the prepare as missing.</summary>
    private void DropSettledChange(Guid batch, string key)
    {
        if (!IsCrdtChange(batch, key))
            return;
        CancelChange(batch, key);
        _pendingTx?.GetValueOrDefault(batch)?.Remove(key);
        _batchesByKey.Remove([key], batch);
    }

    /// <summary>
    /// A prepare that <see cref="IsSettledChange"/> was read, and is passed over. The next snapshot may not claim it either. One that was
    /// in a copied row is not named: that is told by where it stands, and another leaf may still bring what it has of the batch.
    /// </summary>
    private void NoteSettledChangeRead(in LatticeMutation prepare)
    {
        if (IsSettledChange(prepare, offset: null))
            KeepSettledChange(prepare.TransactionId, prepare.Key, LatticeApplyOffsetContext.Current ?? long.MaxValue);
    }

    /// <summary>The settled changes that a delete has removed, for a snapshot that claims the log up to <paramref name="claims"/>. Call in the turn that copies the rows.</summary>
    private Dictionary<string, Guid[]>? CaptureSettledChanges(long[] claims)
    {
        var waiting = OldestWaiting(_settledChanges is { Count: > 0 } ? BatchesOpenFrom(string.Empty) : null);
        foreach (var ((batch, key), (offset, heldAt, _)) in _settledChanges ?? [])
        {
            // One that a pass over the log holds as open again is not over, although the snapshot claims it.
            var partition = PartitionOfKey(key, claims.Length);
            if (offset <= Math.Min(claims[partition], GetPersistedCheckpointForPartition(partition)) && !IsCrdtChange(batch, key) && !IsNeeded(waiting, key, heldAt))
                _settledChanges!.Remove((batch, key));
        }

        return SettledChangesFrom(null, claims);
    }

    /// <summary>Those from <paramref name="splitKey"/> on: also what a division passes on at the new leaf's birth.</summary>
    private Dictionary<string, Guid[]>? SettledChangesFrom(string? splitKey, long[]? claims = null)
    {
        Dictionary<string, HashSet<Guid>>? named = null;
        var removed = (_settledChanges ?? []).Where(change => WasRemovedSince(change.Key.Key, change.Value.HeldAt)
            && (claims is null || change.Value.Offset > claims[PartitionOfKey(change.Key.Key, claims.Length)])).Select(static change => change.Key);
        var removedUnread = (_heldBySnapshot ?? []).Where(change => WasRemovedSince(change.Key.Key, change.Value)).Select(static change => change.Key);
        foreach (var (batch, key) in removed.Concat(removedUnread).Concat(_settledBySnapshot ?? []))
        {
            if (string.CompareOrdinal(key, splitKey) < 0 || !DeclaresKey(key))
                continue;
            named ??= new(StringComparer.Ordinal);
            if (!named.TryGetValue(key, out var batches))
                named[key] = batches = [];
            batches.Add(batch);
        }

        return named?.ToDictionary(static change => change.Key, static change => change.Value.ToArray(), StringComparer.Ordinal);
    }

    /// <summary>
    /// The settled changes that are in the rows still, for a snapshot whose claims pass their batch's end and not their prepare. The leaf that
    /// opens from it reads such a prepare and never the end, takes the batch for open, and asks how it ended once it has read everything. If
    /// a batch has written a plain value by then, the change would be added to that. There are none unless the leaf has read one
    /// partition of the log further than another. With them those that were replaced, although they are named without a stamp too: a new leaf that
    /// has no row yet needs the stamp. Call in the turn that copies the rows.
    /// </summary>
    private SettledChangeInRow[]? CaptureSettledChangesInRows(long[] claims)
    {
        Dictionary<(Guid Batch, string Key), HybridLogicalClock>? named = null, needed = null;
        var ends = CommitPartition(claims.Length);
        var waiting = OldestWaiting(_settledChanges is { Count: > 0 } || _heldBySnapshot is { Count: > 0 } ? BatchesOpenFrom(string.Empty) : null);
        foreach (var ((batch, key), (offset, heldAt, endsRead)) in _settledChanges ?? [])
        {
            var partition = PartitionOfKey(key, claims.Length);
            if (IsNeeded(waiting, key, heldAt) && DeclaresKey(key))
                KeepNewer(needed ??= [], (batch, key), heldAt);
            else if (heldAt != default && offset > claims[partition] && (WasRemovedSince(key, heldAt) || (partition != ends && claims[ends] > endsRead)))
                Name(batch, key, heldAt);
        }

        // One can be among both: its batch's end has brought the change while the leaf opens, before the prepare is read.
        foreach (var ((batch, key), heldAt) in _heldBySnapshot ?? [])
        {
            if (IsNeeded(waiting, key, heldAt) && DeclaresKey(key))
                KeepNewer(needed ??= [], (batch, key), heldAt);
            else
                Name(batch, key, heldAt);
        }

        if (needed is { Count: > MaxSettledChangesInSnapshot })
        {
            Dictionary<(Guid Batch, string Key), HybridLogicalClock> tooMany = [];
            foreach (var ((_, key), heldAt) in needed)
                KeepNewer(tooMany, (NotAllNamed, key), heldAt);
            needed = tooMany;
        }

        foreach (var (change, heldAt) in needed ?? [])
            (named ??= [])[change] = heldAt;
        return named?.Select(static change => new SettledChangeInRow(change.Key.Key, change.Key.Batch, change.Value)).ToArray();

        void Name(Guid batch, string key, HybridLogicalClock heldAt)
        {
            if ((named is null || named.Count < MaxSettledChangesInSnapshot || named.ContainsKey((batch, key))) && DeclaresKey(key))
                KeepNewer(named ??= [], (batch, key), heldAt);
        }
    }

    private static void KeepNewer(Dictionary<(Guid Batch, string Key), HybridLogicalClock> held, (Guid Batch, string Key) change, HybridLogicalClock heldAt)
    {
        if (!held.TryGetValue(change, out var known) || known < heldAt)
            held[change] = heldAt;
    }

    /// <summary>Call when a prepare is read, before anything is made of it.</summary>
    private void NoteHeldChangeRead(in LatticeMutation prepare)
    {
        if (_heldBySnapshot?.Remove((prepare.TransactionId, prepare.Key), out var heldAt) == true)
            KeepSettledChange(prepare.TransactionId, prepare.Key, LatticeApplyOffsetContext.Current ?? long.MaxValue, heldAt);
    }

    /// <summary>
    /// Call once the leaf has opened. It never reads a prepare that the snapshot claims, so most of the names have served. But those that an open batch
    /// needs have to go into the next snapshot, and to a new leaf if this one divides, also the entry that says that there were too many.
    /// </summary>
    private void KeepHeldChangesStillNeeded()
    {
        if (_heldBySnapshot is not { Count: > 0 } held)
            return;
        _heldBySnapshot = null;
        var waiting = OldestWaiting(BatchesOpenFrom(string.Empty));
        foreach (var ((batch, key), heldAt) in held)
        {
            if (IsNeeded(waiting, key, heldAt))
                KeepSettledChange(batch, key, GetPersistedCheckpointForPartition(PartitionOfKey(key, _options?.WalPartitions ?? 1)), heldAt);
        }
    }

    /// <summary>The new leaf does not know where the prepares stand, so it keeps these until it opens again.</summary>
    private void AdoptSettledChangesAtBirth(SiblingInitialization birth)
    {
        foreach (var (key, batches) in birth.SettledChangesOfDeletedKeys ?? [])
        {
            foreach (var batch in batches)
                KeepSettledChange(batch, key, long.MaxValue);
        }

        foreach (var (key, batch, heldAt) in ButOpen(birth.SettledChangesInRows ?? [], birth))
            KeepSettledChange(batch, key, long.MaxValue, heldAt);
    }

    /// <summary>
    /// The names a new leaf may go by, each once. One that the birth has with the open batches is not to be passed over: that would lose the change.
    /// </summary>
    private static IEnumerable<SettledChangeInRow> ButOpen(IEnumerable<SettledChangeInRow> settled, SiblingInitialization birth) =>
        settled.ExceptBy(Named(birth.BatchesOpenAtBirth), static change => (change.Batch, change.Key));

    /// <summary>
    /// The settled changes that the rows from <paramref name="splitKey"/> on hold or have replaced, for the new leaf, as far as <paramref name="settledAtBirth"/> does
    /// not say it: the newest ones that fit. This leaf forgets one only after its position has passed the prepare, so the two leave none out. None that a
    /// batch in <paramref name="waiting"/> needs.
    /// </summary>
    private SettledChangeInRow[]? SettledChangesInRowsFrom(string splitKey, long[]? settledAtBirth, Dictionary<string, HybridLogicalClock> waiting) =>
        ThatFit((_settledChanges ?? []).Reverse()
            .Where(change => string.CompareOrdinal(change.Key.Key, splitKey) >= 0 && DeclaresKey(change.Key.Key) && change.Value.HeldAt != default
                && (settledAtBirth is null || change.Value.Offset > settledAtBirth[PartitionOfKey(change.Key.Key, settledAtBirth.Length)])
                && !IsNeeded(waiting, change.Key.Key, change.Value.HeldAt))
            .Select(static change => new SettledChangeInRow(change.Key.Key, change.Key.Batch, change.Value.HeldAt)));

    private static int BytesOfName(string key) => 36 + (sizeof(char) * key.Length);

    private static SettledChangeInRow[]? ThatFit(IEnumerable<SettledChangeInRow> named)
    {
        var left = MaxSettledChangeBytesAtBirth;
        return named.TakeWhile(change => (left -= BytesOfName(change.Key)) >= 0).ToArray() is { Length: > 0 } fit ? fit : null;
    }

    /// <summary>What a new leaf stores of the names for an opening before its first snapshot. One without a stamp was removed before the birth.</summary>
    private static SettledChangeInRow[]? NamesForRow(SiblingInitialization birth) =>
        ThatFit(ButOpen((birth.SettledChangesInRows ?? []).Concat((birth.SettledChangesOfDeletedKeys ?? [])
            .SelectMany(static removed => removed.Value.Select(batch => new SettledChangeInRow(removed.Key, batch, default)))), birth));

    private void AdoptSettledChanges(Dictionary<string, Guid[]>? named, SettledChangeInRow[]? held)
    {
        _settledChanges = null;
        _settledBySnapshot = null;
        _heldBySnapshot = null;
        // Nothing that is stored may keep the leaf from opening, so not even one that is named twice.
        foreach (var (key, batch, heldAt) in held ?? [])
            KeepNewer(_heldBySnapshot ??= [], (batch, key), heldAt);
        foreach (var (key, batches) in named ?? [])
        {
            foreach (var batch in batches)
                (_settledBySnapshot ??= []).Add((batch, key));
        }
    }
}
