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
    /// the stamp of the row that then held them; zero for one that a delete had removed. Kept until a snapshot claims it.
    /// </summary>
    private Dictionary<(Guid Batch, string Key), (long Offset, HybridLogicalClock HeldAt)>? _settledChanges;

    /// <summary>
    /// By key, the offset and stamp of the record of the newest row that came here from another leaf. One for each such key,
    /// until the leaf's position has passed the record. They are apart from the changes, so that many rows push out none of those.
    /// </summary>
    private Dictionary<string, (long Offset, HybridLogicalClock HeldAt)>? _copiesTakenIn;

    private const int FirstSweepOfSettledChanges = 1_000;
    private const int MaxSettledChanges = 20_000;
    private int _sweepSettledChangesAt = FirstSweepOfSettledChanges;
    private int _sweepCopiesAt = FirstSweepOfSettledChanges;

    /// <summary>Those the snapshot has named that the leaf opens from, until it has read its log.</summary>
    private HashSet<(Guid Batch, string Key)>? _settledBySnapshot;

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
            !removed && Cache.TryPeekRow(key, out var row, out _) ? row.Timestamp : default);

    /// <summary>Drops those the leaf's position has passed when many have come together. If the limit is reached all the same it begins anew: what it forgets can come back once deleted, as before.</summary>
    private void KeepSettledChange(Guid batch, string key, long offset, HybridLogicalClock heldAt = default) =>
        Keep(_settledChanges ??= [], (batch, key), static ((Guid, string Key) change) => change.Key, offset, heldAt, ref _sweepSettledChangesAt);

    private void Keep<TKey>(
        Dictionary<TKey, (long Offset, HybridLogicalClock HeldAt)> settled, TKey entry, Func<TKey, string> keyOf, long offset, HybridLogicalClock heldAt, ref int sweepAt)
        where TKey : notnull
    {
        if (settled.TryGetValue(entry, out var known) || settled.Count < sweepAt)
        {
            settled[entry] = (Math.Max(known.Offset, offset), known.HeldAt > heldAt ? known.HeldAt : heldAt);
            return;
        }

        foreach (var (claimed, (at, _)) in settled)
        {
            if (at <= GetCurrentCheckpointForPartition(PartitionOfKey(keyOf(claimed), _options?.WalPartitions ?? 1)))
                settled.Remove(claimed);
        }

        if (settled.Count >= MaxSettledChanges)
            settled.Clear();
        sweepAt = Math.Clamp(settled.Count * 2, FirstSweepOfSettledChanges, MaxSettledChanges);
        settled[entry] = (offset, heldAt);
    }

    /// <summary>Whether a delete has removed what this prepare's batch did to its key, so that it is not taken in again.</summary>
    private bool IsSettledChange(in LatticeMutation prepare, long? offset)
    {
        if (!prepare.IsPrepared || prepare.Delta is null || (_settledBySnapshot is null && _settledChanges is null && _copiesTakenIn is null))
            return false;
        var change = (prepare.TransactionId, prepare.Key);
        (long Offset, HybridLogicalClock HeldAt)? removed =
            _settledChanges?.TryGetValue(change, out var settled) == true && WasRemovedSince(prepare.Key, settled.HeldAt) ? settled : null;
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
        Keep(_copiesTakenIn ??= new(StringComparer.Ordinal), key, static copied => copied, offset, stamp, ref _sweepCopiesAt);

    /// <summary>
    /// Whether this prepare's change was in such a row, which a delete has removed since (issue #7162). A batch that was
    /// still open there has a marker here, and one that is open here is not over.
    /// </summary>
    private bool WasInRemovedCopy(in LatticeMutation prepare, long offset) =>
        _copiesTakenIn?.TryGetValue(prepare.Key, out var copy) == true
        && offset < copy.Offset && prepare.Timestamp <= copy.HeldAt && WasRemovedSince(prepare.Key, copy.HeldAt)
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
        if (_settledChanges is null || _pendingTxDeltas?.TryGetValue(batch, out var changes) != true || _pendingTx?.TryGetValue(batch, out var prepared) != true)
            return;
        foreach (var key in changes!.Keys)
        {
            if (!IsSettledChangeReadAgain(batch, key, out var heldAt) || !WasRemovedSince(key, heldAt))
                continue;
            CancelChange(batch, key);
            prepared!.Remove(key);
            _batchesByKey.Remove([key], batch);
        }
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
        foreach (var ((batch, key), (offset, _)) in _settledChanges ?? [])
        {
            // One that a pass over the log holds as open again is not over, although the snapshot claims it.
            if (offset <= claims[PartitionOfKey(key, claims.Length)] && !IsCrdtChange(batch, key))
                _settledChanges!.Remove((batch, key));
        }

        return SettledChangesFrom(null);
    }

    /// <summary>Those from <paramref name="splitKey"/> on: also what a division passes on at the new leaf's birth.</summary>
    private Dictionary<string, Guid[]>? SettledChangesFrom(string? splitKey)
    {
        Dictionary<string, HashSet<Guid>>? named = null;
        var removed = (_settledChanges ?? []).Where(change => WasRemovedSince(change.Key.Key, change.Value.HeldAt)).Select(static change => change.Key);
        foreach (var (batch, key) in removed.Concat(_settledBySnapshot ?? []))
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

    /// <summary>The new leaf does not know where the prepares stand, so it keeps these until it opens again.</summary>
    private void AdoptSettledChangesAtBirth(Dictionary<string, Guid[]>? named)
    {
        foreach (var (key, batches) in named ?? [])
        {
            foreach (var batch in batches)
                KeepSettledChange(batch, key, long.MaxValue);
        }
    }

    private void AdoptSettledChanges(Dictionary<string, Guid[]>? named)
    {
        _settledChanges = null;
        _settledBySnapshot = null;
        foreach (var (key, batches) in named ?? [])
        {
            foreach (var batch in batches)
                (_settledBySnapshot ??= []).Add((batch, key));
        }
    }
}
