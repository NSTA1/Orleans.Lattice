using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A batch writes a plain value over a counter, set or map in a tree that declares its kind, and a change that is newer keeps the value out. If
/// the batch's end comes again, the leaf can add the value. That is right only if the row holds nothing that the value should have replaced,
/// and the row cannot say so: it has only its newest stamp. So the leaf remembers for which open values the key was empty when they were prepared,
/// and forgets it if a batch that was open then ends first.
/// </summary>
/// <remarks>
/// The prepare's record says it too, as a change that names no delete says it (<see cref="WalRecord.BuildsOnDelete"/>), so a leaf that opens, or is born by
/// a division, knows it as well. The record says so only if no other batch is open on the key, as such a leaf may not learn when that one ends.
/// A prepare that a move or resize has passed on is no different: what its former owner held comes as a copy.
/// Without the knowledge the value counts as settled and a second end adds nothing. That is so once anything reaches the key that can be older than the
/// prepare: a copy, another cluster's change, or a record that the leaf had not read.
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>More values than this that were kept out are not remembered.</summary>
    internal const int MaxValuesKeptOut = 1_000;

    /// <summary>With each, whether the row that a division has handed over may still come behind the prepare in the log. It holds nothing else than the leaf that divided had.</summary>
    private Dictionary<(Guid Batch, string Key), bool>? _valuesOverNothing;

    /// <summary>The values of ended batches that were kept out and got no note, with the stamps of their prepares. A leaf that reads its log again meets them once more.</summary>
    private Dictionary<(Guid Batch, string Key), HybridLogicalClock>? _valuesKeptOut;

    /// <summary>Call once a live prepare has staged <paramref name="value"/> as the batch's plain value. A row that has expired counts as one.</summary>
    private void NoteWhatValueReplaces(Guid batch, string key, in LwwValue<byte[]> value)
    {
        if (_replayBarrierSatisfied)
            NoteWhatValueReplaces(batch, key, value, wasJudged: false);
    }

    /// <summary>
    /// The same for a prepare that is read from the log. What came before it has been read too, or lies in the snapshot or the rows the leaf was born
    /// with. A batch that had ended before the birth is judged by the donor: its note comes along if it made one.
    /// </summary>
    private void NoteWhatReplayedValueReplaces(in LatticeMutation prepare, in LwwValue<byte[]> value)
    {
        if (prepare.Delta is not null || !IsCrdtTree)
            return;
        // Another shard's record says what that shard held.
        var saysSo = prepare.BuildsOnDelete is not null && !IsOtherShards(prepare);
        var offset = LatticeApplyOffsetContext.Current;
        NoteWhatValueReplaces(prepare.TransactionId, prepare.Key, value,
            saysSo || WasSettledBeforeBirth(prepare, offset) || _valuesKeptOut?.ContainsKey((prepare.TransactionId, prepare.Key)) == true,
            offset is { } at && _settledAtBirth is { } upTo && at <= upTo[PartitionOfKey(prepare.Key, upTo.Length)]);
    }

    private void NoteWhatValueReplaces(Guid batch, string key, in LwwValue<byte[]> value, bool wasJudged, bool isFromBeforeBirth = false)
    {
        if (!IsCrdtTree)
            return;
        if (!value.IsTombstone && string.IsNullOrEmpty(value.OriginClusterId)
            && (wasJudged || !(Cache.TryPeekRow(key, out var row, out _) && !row.IsTombstone)))
            (_valuesOverNothing ??= [])[(batch, key)] = isFromBeforeBirth;
        else
            _valuesOverNothing?.Remove((batch, key));
    }

    /// <summary>
    /// What the record of a batch's prepared plain value names as the delete it stands on: <see cref="HybridLogicalClock.Zero"/> if the value replaces nothing, or
    /// <see langword="null"/> if it does, or nobody can tell. Only a tree that declares its kind needs to know.
    /// </summary>
    private HybridLogicalClock? NamedByPlainPrepare(string key) =>
        IsCrdtTree && string.IsNullOrEmpty(LatticeOriginContext.Current) && _replayBarrierSatisfied && !_batchesByKey.HasOther(key, LatticeTransactionContext.Current)
        && _changesBeingLogged is not { Count: > 0 } && !(Cache.TryPeekRow(key, out var row, out _) && !row.IsTombstone) && !IsBatchOpenSinceBirthOn(key)
            ? HybridLogicalClock.Zero : null;

    private bool IsBatchOpenSinceBirthOn(string key) => state.State.BatchesOpenAtBirth is not null && StillOpenSinceBirth().Any(open => open.Key == key);

    /// <summary>Call when something reaches <paramref name="key"/> that can be older than the batches that are open on it.</summary>
    private void NoteOlderMayBeUnderValues(string key)
    {
        if (_valuesOverNothing is not { Count: > 0 } known)
            return;
        foreach (var batch in _batchesByKey.Of(key) ?? [])
            known.Remove((batch, key));
    }

    /// <summary>The same for a row that is stored, or for what a batch that ends has prepared, if its stamp or its origin says so.</summary>
    private void NoteOlderMayBeUnderValues(string key, HybridLogicalClock stamp, string? origin)
    {
        if (_valuesOverNothing is not { Count: > 0 } known)
            return;
        foreach (var batch in _batchesByKey.Of(key) ?? [])
        {
            if (!string.IsNullOrEmpty(origin) || _pendingTx!.GetValueOrDefault(batch)?.TryGetValue(key, out var prepared) != true || stamp < prepared.Timestamp)
                known.Remove((batch, key));
        }
    }

    /// <summary>
    /// The same for a record that is read. One that is newer than a prepare holds nothing older, unless it is a copy or another cluster's. The first
    /// copy behind a prepare from before the leaf's birth is the row that the division handed over.
    /// </summary>
    private void NoteRecordUnderValues(in LatticeMutation record)
    {
        if (_valuesOverNothing is not { Count: > 0 } known || record.IsPrepared)
            return;
        if (record.IsMerge || record.IsMigrated)
        {
            foreach (var batch in _batchesByKey.Of(record.Key) ?? [])
            {
                if (known.TryGetValue((batch, record.Key), out var comesFromDivision) && comesFromDivision && record is { IsMerge: true, IsMigrated: true })
                    known[(batch, record.Key)] = false;
                else
                    known.Remove((batch, record.Key));
            }
        }

        // The row that a batch left holds its change, which can be older than the record.
        var isOfBatchFromBirth = record.IsBackstop && _openAtBirth?.Contains((record.TransactionId, record.Key)) == true;
        NoteOlderMayBeUnderValues(record.Key, isOfBatchFromBirth ? PreparedElsewhereAt(record.TransactionId, record.Key) ?? default : record.Timestamp, RowOrigin(record.OriginClusterId));
    }

    /// <summary>
    /// Whether the plain <paramref name="value"/> of a batch that ends is not in the row because a change is newer, and the row holds nothing that is
    /// older than the value. A later value or delete that has replaced it is another matter: then the row stands on that.
    /// </summary>
    private bool KeepOutWithoutNote(Guid batch, string key, in LwwValue<byte[]> value)
    {
        if (_valuesOverNothing?.ContainsKey((batch, key)) != true || value.IsTombstone || !Cache.TryPeekRow(key, out var row, out _)
            || row.Timestamp <= value.Timestamp || HasReplacedSince(key, value.Timestamp) || MayBeReplacedByOpenBatch(key, value.Timestamp))
            return false;
        if (_valuesKeptOut is { Count: >= MaxValuesKeptOut } full)
            full.Clear();
        (_valuesKeptOut ??= [])[(batch, key)] = value.Timestamp;
        return true;
    }

    /// <summary>Whether a batch that is still open writes a plain value or a delete that is newer than <paramref name="stamp"/>. It would replace the value. A change that was taken out leaves its
    /// whole value staged, and that replaces nothing.</summary>
    private bool MayBeReplacedByOpenBatch(string key, HybridLogicalClock stamp)
    {
        foreach (var batch in _batchesByKey.Of(key) ?? [])
        {
            if (!IsCrdtChange(batch, key) && !WasChangeCancelled(batch, key) && _pendingTx!.GetValueOrDefault(batch)?.TryGetValue(key, out var prepared) == true && prepared.Timestamp > stamp)
                return true;
        }

        return false;
    }

    /// <summary>Whether a delete or a plain value that is newer than <paramref name="stamp"/> has emptied the key, or lies under its row.</summary>
    private bool HasReplacedSince(string key, HybridLogicalClock stamp) =>
        !Cache.TryPeekRow(key, out var row, out _) || row.IsTombstone || HasReplacedWhatIsOlder(key, row) || NotedDeleteUnder(key) >= stamp;

    /// <summary>Whether the value that <paramref name="batch"/> brings once more was kept out here, and the key has been deleted or replaced since.</summary>
    private bool IsKeptOutValueReplaced(Guid batch, string key) =>
        _valuesKeptOut?.TryGetValue((batch, key), out var stamp) == true && HasReplacedSince(key, stamp);

    private void ForgetWhatValuesReplace(Guid batch)
    {
        if (_valuesOverNothing is not { Count: > 0 } known)
            return;
        foreach (var value in known.Keys)
        {
            if (value.Batch == batch)
                known.Remove(value);
        }
    }
}
