using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Which rows and prepares the leaf knows only from another shard's records. The log is shared by
/// all shards, and every leaf reads the range deletes of all of them. Such a delete says nothing
/// about what this shard wrote: the other shard had nothing of it, and its stamp is from a clock
/// that this shard's writes do not follow. A write acknowledged after the delete, or a batch
/// committed after it, can lie below it (issue #7052). So another shard's range delete removes
/// only what the leaf has read from another shard's records.
/// </summary>
/// <remarks>
/// A running leaf holds nothing but what its own shard logged, copied rows and copied tombstones
/// among it, so an opening ends up with the same. The records from before a key came here are read
/// too, once the shard map names this shard for it. The rows they leave are the ones meant here.
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    private HashSet<string>? _rowsOfOtherShards;

    /// <summary>This shard's own prepares among <see cref="_preparesOfOtherShards"/>: another one has told their end first (<see cref="IsOwnChangeToldByAnotherShard"/>). What they leave is this shard's row all the same.</summary>
    private HashSet<(Guid Batch, string Key)>? _ownPreparesToldByOthers;

    /// <summary>The prepares of this shard that another shard's record has ended already.</summary>
    private HashSet<(Guid Batch, string Key)>? _endedByOtherShards;

    private HashSet<(Guid Batch, string Key)>? _preparesOfOtherShards;

    /// <summary>Another shard's record is being applied, so a row it creates is that shard's.</summary>
    private bool _appliesOtherShardsRecord;

    /// <summary>
    /// The shard this leaf's records name. A leaf from before v4.0.0 has no index, nor has one that
    /// divided from it, and logs as shard 0: what shard 0 itself logged cannot be told from its own.
    /// </summary>
    private int LogsAsShard => state.State.ShardIndex ?? 0;

    private bool IsOtherShards(in LatticeMutation record) => record.ShardIndex != LogsAsShard;

    /// <summary>
    /// Call before a record that is read is applied. One of this shard ends what was known only from
    /// another, and is applied as if that shard's delete of the key had not been read.
    /// </summary>
    private void NoteWhoseRecord(in LatticeMutation record)
    {
        _appliesOtherShardsRecord = record.Kind is MutationKind.Set or MutationKind.Delete or MutationKind.DeleteRange && IsOtherShards(record);
        if (_appliesOtherShardsRecord)
        {
            // It is held back, and leaves the row as it is.
            if (IsOwnChangeToldByAnotherShard(record))
                return;
            if (!record.IsPrepared && record.Kind != MutationKind.DeleteRange && _pendingTx?.GetValueOrDefault(record.TransactionId)?.ContainsKey(record.Key) == true)
                (_endedByOtherShards ??= []).Add((record.TransactionId, record.Key));
            if (record.IsPrepared && _pendingTx?.GetValueOrDefault(record.TransactionId)?.ContainsKey(record.Key) != true)
                (_preparesOfOtherShards ??= []).Add((record.TransactionId, record.Key));
            else if (record.Kind == MutationKind.Set && !record.IsPrepared && (record.Delta is not null || record.JoinedAs is not null) && !OtherShardsCopies.IsCopy(record)
                && _rowsOfOtherShards?.Contains(record.Key) != true && Cache.ContainsKey(record.Key))
                (_changedByOtherShards ??= [])[record.Key] = record.Timestamp;
            KeepOwnRowApart(record);
            return;
        }

        if (record.Kind is not (MutationKind.Set or MutationKind.Delete))
            return;
        // A batch can still be aborted, and has done nothing then.
        if (record.IsPrepared)
        {
            _preparesOfOtherShards?.Remove((record.TransactionId, record.Key));
            if (_takenForCopied?.Remove((record.TransactionId, record.Key)) == true)
                _settledChanges?.Remove((record.TransactionId, record.Key));
            return;
        }

        if (OtherShardsCopies.HadLost(record))
            return;
        DropWhatOthersAdded(record);
        if (OtherShardsCopies.IsCopy(record))
        {
            DropPreparesInCopy(record);
            if (IsBelowLateCopy(record.Key, record.IsMigrated, record.Timestamp))
                return;
        }

        EndWhatIsOtherShards(record.Key, record.Timestamp, isPlain: !record.IsMerge && record is { Delta: null, JoinedAs: null }, isIncrease: record.Delta is not null, isTold: OtherShardsCopies.IsToldChange(record));
    }

    /// <summary>
    /// What this shard has done to a key itself, where another shard's record has been applied to the row too. A running leaf does not read the other's records, so it held this alone, until a page of the row came. <c>Row</c> is empty as long
    /// as this shard had nothing. Only while the leaf opens.
    /// </summary>
    private Dictionary<string, (LwwValue<byte[]> Row, LatticeMergeMode Kind, HybridLogicalClock? Under)>? _ownPartsOfRows;

    /// <summary>
    /// Call before a <paramref name="record"/> of another shard that is read is applied to a row of this one: what that adds is not noted anywhere in the row.
    /// </summary>
    private void KeepOwnRowApart(in LatticeMutation record)
    {
        if (!_replayBarrierSatisfied && record is { Kind: MutationKind.Set, IsPrepared: false, IsTombstone: false } and ({ Delta: not null } or { JoinedAs: not LatticeMergeMode.LwwRegister })
            && !MayBeReplicated && _rowsOfOtherShards?.Contains(record.Key) != true && _ownPartsOfRows?.ContainsKey(record.Key) != true
            && Cache.TryPeekRow(record.Key, out var row, out _) && !row.IsTombstone)
            (_ownPartsOfRows ??= new(StringComparer.Ordinal))[record.Key] = (row, Cache.GetMergeMode(record.Key) ?? LatticeMergeMode.LwwRegister, NotedDeleteUnder(record.Key));
    }

    /// <summary>
    /// Call before a <paramref name="record"/> of this shard that is read is applied. A page that says what had been deleted or written over, and the row that a batch's end has left, are all that the open leaf had, but for what it
    /// has logged itself beside them. So what another shard's records have added goes before: it can have been replaced under a change that has a newer stamp.
    /// </summary>
    private void DropWhatOthersAdded(in LatticeMutation record)
    {
        // A leaf that reads on has written to the row itself meanwhile.
        if (_replayBarrierSatisfied)
            return;
        var key = record.Key;
        (LwwValue<byte[]> Row, LatticeMergeMode Kind, HybridLogicalClock? Under) own = default;
        var isKept = _ownPartsOfRows?.Remove(key, out own) == true;
        if (isKept && record.IsTombstone && IsLeftByAnEnd(record))
        {
            // The end of a batch logs what it deleted before the row that it leaves. That row goes by this shard's part, without what was deleted.
            _ownPartsOfRows![key] = own.Row.Timestamp > record.Timestamp ? own : (default, default, record.Timestamp);
            return;
        }

        var isOthers = _rowsOfOtherShards?.Contains(key) == true;
        if ((!isKept && !isOthers) || MayBeReplicated || record.IsTombstone || !Cache.TryPeekRow(key, out var row, out _) || row.IsTombstone)
            return;
        if ((OtherShardsCopies.IsCopy(record) || record.IsRowLeftByCommit) && !record.IsBackstop)
        {
            if (record is not { KnowsDeletes: true, JoinedAs: { } and not LatticeMergeMode.LwwRegister } || (!isKept && row.Timestamp > record.Timestamp))
                return;
            _wasACopy = LeavesACopy(record);
            RemoveEntry(key);
            // What the other shard had deleted goes too: this one's page can stand on less.
            _deletesUnderRows?.Remove(key);
            if (own.Row.Timestamp == default)
                return;
            if (own.Under is { } under)
                NoteDeleteUnder(key, under);
            MergeIntoProjection(key, own.Row);
            if (own.Kind != LatticeMergeMode.LwwRegister)
                Cache.SetMergeMode(key, own.Kind);
            return;
        }

        var (state, kind) = record switch
        {
            { IsBackstop: true, JoinedAs: { } joinedAs and not LatticeMergeMode.LwwRegister } => (record.Value, joinedAs),
            { Delta: not null, Mode: not LatticeMergeMode.LwwRegister } => (StateOf(key, record.Delta, record.Mode), record.Mode),
            _ => (null, default),
        };
        if (state is null || (own.Kind != kind && own.Kind != LatticeMergeMode.LwwRegister))
            return;
        // A batch's row has its own expiry, not the one of what other shards did. It is all there is if this shard's row had expired before, or is older than what the row says was replaced elsewhere.
        var startsAnew = record.Delta is null
            && (record.BuildsOnDelete >= own.Row.Timestamp || AddsNothingTo(new() { Timestamp = record.Timestamp, ExpiresAtTicks = record.ExpiresAtTicks }, own.Row));
        if (record.Delta is null)
            row = row with { ExpiresAtTicks = startsAnew ? record.ExpiresAtTicks : Math.Max(own.Row.ExpiresAtTicks, record.ExpiresAtTicks) };
        var before = !startsAnew && own.Row.Value is { Length: > 0 } held ? JoinedStates(RequireShape(key, kind), held, state) : state;
        // With the stamp of what this shard has done itself, or a page would not see that it was replaced elsewhere since.
        var at = own.Row.Timestamp > record.Timestamp ? own.Row.Timestamp : record.Timestamp;
        (_ownPartsOfRows ??= new(StringComparer.Ordinal))[key] = (row with { Value = before, Timestamp = at }, kind, record.BuildsOnDelete > (own.Under ?? default) ? record.BuildsOnDelete : own.Under);
    }

    /// <summary>Whether the record that is applied leaves a copy, as the row said that has just gone (<see cref="DropWhatOthersAdded"/>).</summary>
    private bool _wasACopy;

    private byte[] StateOf(string key, byte[] delta, LatticeMergeMode kind)
    {
        var shape = RequireShape(key, kind);
        var state = shape.CreateEmpty();
        shape.MergeDelta(state, shape.DeserializeDelta(delta));
        return shape.SerializeState(state);
    }

    /// <summary>
    /// This shard has written, changed or deleted <paramref name="key"/> itself with this <paramref name="stamp"/>, or logged a copy that counts:
    /// what was known only from another shard ends (<see cref="OtherShardsCopies"/>).
    /// </summary>
    private void EndWhatIsOtherShards(string key, HybridLogicalClock stamp, bool isPlain, bool isIncrease, bool isTold = false)
    {
        if (_rowsOfOtherShards?.Remove(key) != true || !Cache.TryPeekRow(key, out var row, out _) || !OtherShardsCopies.EndsBefore(stamp, isPlain, isTold, row))
            return;
        RemoveEntry(key);
        // What was deleted under that row is said of it alone. It can have the very stamp of what this shard logs next, which stands on less.
        if (isPlain)
            _deletesUnderRows?.Remove(key);
        if (isIncrease && row.IsTombstone)
            NoteDeleteUnder(key, OtherShardsCopies.DeleteUnder(stamp, row.Timestamp));
    }

    /// <summary>Call before a batch's commit that is read is applied: the same for what this shard had prepared in it.</summary>
    private void EndWhatIsOtherShards(Guid batch)
    {
        if (_rowsOfOtherShards is not { Count: > 0 } || _pendingTx?.TryGetValue(batch, out var prepared) != true)
            return;
        foreach (var (key, value) in prepared!)
        {
            // Another shard's row can hold what the batch did, or say that it stands on this very delete or value. Then it has come after it.
            if (!IsPrepareOfOtherShards(batch, key) && _endedByOtherShards?.Contains((batch, key)) != true && !(NotedDeleteUnder(key) >= value.Timestamp))
                EndWhatIsOtherShards(key, value.Timestamp, isPlain: !IsCrdtChange(batch, key), isIncrease: IsCrdtChange(batch, key));
        }
    }

    /// <summary>
    /// Call before a <paramref name="record"/> that is read is applied to its row. If another shard's late copy replaces one of this shard, the
    /// row is known only from the other from then on.
    /// </summary>
    private void NoteCopyReplacedBy(in LatticeMutation record)
    {
        if (record.IsMerge && IsOtherShards(record) && Cache.TryPeekRow(record.Key, out var row, out _) && IsStillACopy(row) && record.Timestamp > row.Timestamp)
            (_rowsOfOtherShards ??= []).Add(record.Key);
    }

    /// <summary>
    /// Whether the row is a copy once <paramref name="record"/> has been applied to it. Nearly every record is no copy, and then the row is not looked up. The row that the end of a batch left is one if it was before, but
    /// the record does not say so: taken for a write of this shard, it would refuse the newer delete that the shard it came from still passes on. If there was no row yet, the batch's prepare says it: it was passed on.
    /// </summary>
    private bool LeavesACopy(in LatticeMutation record) => _wasACopy || (!OtherShardsCopies.IsCopy(record)
        ? record.IsMigrated || (IsLeftByAnEnd(record) && !IsOtherShards(record)
            && (Cache.TryPeekRow(record.Key, out var left, out _) ? left.IsMigrated : IsPreparedByCopy(record)))
        : OtherShardsCopies.LeavesACopy(record, IsOtherShards(record), Cache.TryPeekRow(record.Key, out var row, out _), IsStillACopy(row), row.Timestamp));

    /// <summary>Whether the prepare of what the <paramref name="record"/> holds was passed on. A row that is logged once more names no batch (<see cref="TellRowAgain"/>), and has the stamp of its prepare.</summary>
    private bool IsPreparedByCopy(in LatticeMutation record)
    {
        if (record.TransactionId != default)
            return _pendingTx?.GetValueOrDefault(record.TransactionId)?.TryGetValue(record.Key, out var own) == true && own.IsMigrated;
        foreach (var batch in _batchesByKey.Of(record.Key) ?? [])
        {
            if (_pendingTx?.GetValueOrDefault(batch)?.TryGetValue(record.Key, out var prepared) == true && prepared.IsMigrated && prepared.Timestamp == record.Timestamp && prepared.IsTombstone == record.IsTombstone)
                return true;
        }

        return false;
    }

    internal static bool IsLeftByAnEnd(in LatticeMutation record) => record.IsRowLeftByCommit
        || (record is { IsTombstone: true, IsPrepared: false, IsBackstop: false, IsMerge: false, DeleteScope: not null } && record.TransactionId != default);

    /// <summary>
    /// Whether the row is another shard's single copy that is newer than a copy of this shard with this <paramref name="stamp"/>. The newer of the two
    /// counts, whichever was logged first. What a range delete left is no copy: one that follows was sent after it. If the leaf started with the
    /// tombstone it does not know, and the older copy that came was refused by the open leaf.
    /// </summary>
    private bool IsBelowLateCopy(string key, bool isMigrated, HybridLogicalClock stamp) =>
        isMigrated && _rowsOfOtherShards?.Contains(key) == true && Cache.TryPeekRow(key, out var late, out _) && stamp < late.Timestamp && late.IsMigrated
        && !(late.IsTombstone && _rangeDeletesOfOthers?.TryGetValue(key, out var at) == true && at == late.Timestamp);

    /// <summary>
    /// The stamps of the range deletes of other shards that this activation has read and applied to rows of theirs. The tombstone does not say what left it,
    /// and it matters for an older copy that follows: under a single delete that came late it stays deleted, but after a range delete it was sent and counts.
    /// </summary>
    private Dictionary<string, HybridLogicalClock>? _rangeDeletesOfOthers;

    /// <summary>Call before a <paramref name="row"/> is stored.</summary>
    private void NoteWhoseRow(string key, in LwwValue<byte[]> row)
    {
        if (!_appliesOtherShardsRecord)
        {
            // Under a newer copy of the other shard the row stays that one's, and so it does if this shard's write has lost to it.
            if (_rowsOfOtherShards?.Contains(key) == true && !IsBelowLateCopy(key, row.IsMigrated, row.Timestamp)
                && !(Cache.TryPeekRow(key, out var held, out _) && held.Timestamp > row.Timestamp))
                _rowsOfOtherShards.Remove(key);
        }
        else if (!Cache.ContainsKey(key))
            (_rowsOfOtherShards ??= []).Add(key);
    }

    private string[]? CaptureRowsOfOtherShards() => _rowsOfOtherShards is { Count: > 0 } keys ? [.. keys] : null;

    /// <summary>The keys of a batch that is about to be committed whose rows will be another shard's.</summary>
    private string[]? TakePreparesOfOtherShards(Guid batch, Dictionary<string, LwwValue<byte[]>> prepared) =>
        _preparesOfOtherShards is not { Count: > 0 } prepares ? null
            : [.. prepared.Keys.Where(key => prepares.Remove((batch, key))
                && (!Cache.ContainsKey(key) || _rowsOfOtherShards?.Contains(key) == true))];

    /// <summary>
    /// Whether the row of <paramref name="key"/> is out of reach for <paramref name="delete"/>, because
    /// another shard logged it. While the slot is still moving here, a counter that was copied without a word on what had been deleted under
    /// it, and not changed here since, is not: the next copy would be added to the deleted amount. Once the map gives the slot to this shard the last
    /// copy has come, and it had all that the other shard deleted before.
    /// </summary>
    private bool IsOutOfReach(in LatticeMutation delete, string key) =>
        IsOtherShards(delete) && _rowsOfOtherShards?.Contains(key) != true
        && (_mapOfReading?.Resolve(key) == LogsAsShard
            || !(Cache.TryPeekRow(key, out var row, out _) && row.IsMigrated && HoldsUntoldCopy(key, row) && IsCrdtRow(key)));

    /// <summary>The map that the leaf judges records by while it reads the log. Let go once it has, since it has a number for each slot of the tree.</summary>
    private ShardMap? _mapOfReading;

    /// <summary>
    /// Whether a single row that another shard logged as a copy says nothing here, since this shard has
    /// written or deleted the key itself. The other shard can have logged one that came to it late, with a stamp
    /// above what was written here since (issue #7067). Where this shard has no more than a copy too, the newer of
    /// the two counts, as anywhere. Copies only: older silos logged every other single delete as shard 0's
    /// (issue #4929), and it can be this shard's.
    /// </summary>
    private bool IsOverOwnRow(in LatticeMutation record) =>
        (record.IsMerge || record.IsRowLeftByCommit) && IsOtherShards(record) && _rowsOfOtherShards?.Contains(record.Key) != true
        && OtherShardsCopies.IsPassedOver(record, Cache.TryPeekRow(record.Key, out var row, out _), IsStillACopy(row), IsCrdtRow(record.Key), row);

    /// <summary>
    /// Call when this shard's <paramref name="copy"/> of a row is read. What another shard has prepared for the key before it is done in the copy, and the
    /// batch's end, which can be read much later, must not do it once more (issue #7131). At once and not at that end: the leaf can store its row in
    /// between, and its next opening then takes the prepare and the end from there without reading the copy. A batch that was still open is none of
    /// these: a move passes on every open prepare before it copies a row (<see cref="PreparedBucketSweep"/>, and the forward of each later one), as
    /// v10.6.0 did, and this shard has logged that prepare itself then. Not so a delete: releases before 10.2.0 logged every one as
    /// shard 0's (issue #4929), and it can be this shard's.
    /// </summary>
    private void DropPreparesInCopy(in LatticeMutation copy)
    {
        if (_preparesOfOtherShards is not { Count: > 0 } prepares || _batchesByKey.Of(copy.Key) is not { } batches)
            return;
        foreach (var batch in batches.ToArray())
        {
            if (!prepares.Contains((batch, copy.Key)) || _pendingTx?.GetValueOrDefault(batch) is not { } prepared || !prepared.TryGetValue(copy.Key, out var change))
                continue;
            // The copy says that the batch was open when it was made. Its end counts here then, as if this shard had logged the prepare too.
            if (copy.DeleteScope?.OpenBatches?.AsSpan().Contains(batch) == true)
            {
                prepares.Remove((batch, copy.Key));
                continue;
            }

            if (change.IsTombstone || change.Timestamp > copy.Timestamp
                || (IsPlainPrepare(batch, copy.Key) && OtherShardsCopies.MayCountUnder(copy, change.Timestamp, ResolveMergeMode())))
                continue;
            // A coordinator of v10.6.0 does not pass a prepare on that the source knows by its name only, and its copy does not say what is missing. Counted twice, a change adds nothing.
            if (!copy.KnowsDeletes && IsChangeNamedOpen(batch, copy.Key))
            {
                (_changesNotInCopy ??= []).Add((batch, copy.Key));
                continue;
            }

            // Nor does it say that an older batch's change is still open which this one ends with its own value. That one is taken out at its end then (DropPreparesUnderOwnRows).
            var isItsValue = change.Timestamp == copy.Timestamp && IsPlainPrepare(batch, copy.Key) && copy.Value is { } sent && sent.AsSpan().SequenceEqual(change.Value);
            if (isItsValue)
                CancelChangesOlderThanValue(batch, copy.Key, change);
            else if (EndsOlderChange(batch, copy.Key, change))
                continue;

            // The copy is the batch's very value, and need not say that it is a plain one. What is older here goes, as when the batch ended, and so does a row with its stamp
            // that has more in it: the copy of a shard in between was joined with what is older. That row's mark stays, since a copy that comes back need not have it.
            if (isItsValue && Cache.TryPeekRow(copy.Key, out var row, out _) && !row.IsTombstone
                && (row.Timestamp < change.Timestamp || (row.Timestamp == change.Timestamp && !change.Value.AsSpan().SequenceEqual(row.Value))))
            {
                RemoveEntry(copy.Key);
                if (row.Timestamp == change.Timestamp)
                    MergeIntoProjection(copy.Key, change with { IsMigrated = IsStillACopy(row) });
            }

            if (IsCrdtChange(batch, copy.Key) && !(copy.BuildsOnDelete >= change.Timestamp))
                (_takenForCopied ??= []).Add((batch, copy.Key));
            DropPrepareInCopy(batch, copy.Key, prepared);
        }
    }

    /// <summary>
    /// Call before the end of a <paramref name="batch"/> is applied. The same for a leaf that has been open and reads the other shard's prepare behind its own copy:
    /// its row is newer and its own, so the copy it was made on had what the batch did.
    /// </summary>
    private void DropPreparesUnderOwnRows(Guid batch)
    {
        if (_preparesOfOtherShards is not { Count: > 0 } prepares || _pendingTx?.GetValueOrDefault(batch) is not { } prepared)
            return;
        foreach (var (key, change) in prepared)
        {
            if (_changesNotInCopy?.Contains((batch, key)) == true || change.IsTombstone || !prepares.Contains((batch, key)) || _rowsOfOtherShards?.Contains(key) == true
                || !Cache.TryPeekRow(key, out var row, out _) || row.Timestamp < change.Timestamp)
                continue;
            // Unless the copy said that the batch was still open, and no end of it has been read: the opening ends it now, as its end would have.
            if (_replacementsOpenElsewhere?.ContainsKey((batch, key)) == true)
                continue;

            // As in the copy: what was added since lies on top of the batch's value.
            if (IsPlainPrepare(batch, key) && !row.IsTombstone && row.Timestamp > change.Timestamp && IsCrdtRow(key))
            {
                if (!IsCrdtTree)
                    continue;
                JoinUnderSum(batch, key, change, row);
            }

            CancelChangesOlderThanValue(batch, key, change);
            DropPrepareInCopy(batch, key, prepared);
        }
    }

    /// <summary>
    /// A batch that has ended wrote the plain <paramref name="value"/>, which is under this shard's newer row. An older batch's change does not count any more, also one that this shard
    /// took over open and has logged itself: the row came with a stamp above the value, so what was prepared here since is newer.
    /// </summary>
    private void CancelChangesOlderThanValue(Guid batch, string key, in LwwValue<byte[]> value)
    {
        if (IsPlainPrepare(batch, key) && GoesByPrepares(batch, key))
            CancelOlderChanges(key, value, isOtherShards: false);
    }

    /// <summary>Whether another batch's change of <paramref name="key"/> is open that the end of this <paramref name="batch"/>, with its plain <paramref name="value"/>, takes out.</summary>
    private bool EndsOlderChange(Guid batch, string key, LwwValue<byte[]> value) =>
        _pendingTxDeltas is { Count: > 0 } && IsPlainPrepare(batch, key) && GoesByPrepares(batch, key)
        && _batchesByKey.Of(key)?.Exists(other => IsCrdtChange(other, key) && _pendingTx?.GetValueOrDefault(other)?.TryGetValue(key, out var change) == true
            && IsBeforeBatchDelete(other, key, change, value)) == true;

    /// <summary>
    /// A batch's plain <paramref name="value"/> in a tree that declares a counter, set or map, as only a silo of v10.6.0 takes one, ends under a <paramref name="row"/> that is newer. It is joined
    /// with that, as one is that comes with the end, unless something under the row has replaced it. By the newer stamp alone it would be lost. A replay does the same
    /// again. An open leaf logs the row too, since a backup or another owner need not have the prepare.
    /// </summary>
    private void JoinUnderSum(Guid batch, string key, in LwwValue<byte[]> value, in LwwValue<byte[]> row)
    {
        var kind = ResolveMergeMode();
        if (HasReplacedWhatIsOlder(key, row) || NotedDeleteUnder(key) >= value.Timestamp || !TryJoinCrdtStateIntoRow(key, kind, value.Value!, out var joined) || joined.AsSpan().SequenceEqual(row.Value))
            return;
        var sum = row with { Value = joined, Timestamp = row.Timestamp with { Counter = row.Timestamp.Counter + 1 } };
        MergeIntoProjection(key, sum);
        Cache.SetMergeMode(key, kind);
        if (_replayBarrierSatisfied)
            (_rowsToTell ??= []).Add(RowLeftByCommit(key, sum, kind, NotedDeleteUnder(key)) with { TransactionId = batch });
    }

    /// <summary>Whether the batch writes a plain value. A change that was cancelled is none, although its whole value is held on.</summary>
    private bool IsPlainPrepare(Guid batch, string key) => !IsCrdtChange(batch, key) && !WasChangeCancelled(batch, key);

    /// <summary>
    /// The changes of open batches that count over a copy that did not say that they were missing. The row that is left at the batch's end is logged
    /// (<see cref="NoteRowLeftByCommit"/>): whoever reads the log alone, as a backup does, takes the change for done in the copy.
    /// </summary>
    private HashSet<(Guid Batch, string Key)>? _changesNotInCopy;

    /// <summary>
    /// The changes that were dropped because a copied row did not say that their batch was open. A write that a move passes on before it has passed on the open batches leaves such a row. If this shard has logged
    /// the prepare itself behind it, the change is not in the row, and the prepare counts again: as settled it would be passed over, and the change would be gone from this opening on.
    /// </summary>
    private HashSet<(Guid Batch, string Key)>? _takenForCopied;

    /// <summary>Whether the batch changes a counter, set or map and was named to this shard as open on the key, which a move does before it copies the row.</summary>
    private bool IsChangeNamedOpen(Guid batch, string key) => IsCrdtChange(batch, key) && TryGetShadowedSagas(key, out var open) && open.Contains(batch);

    /// <summary>
    /// Whether another shard's <paramref name="delete"/> says nothing over the row that is here. What it removes of that shard's prepares is taken out by itself then
    /// (<see cref="DropPrepareInCopy"/>), and the row stays.
    /// </summary>
    private bool IsPassedOverHere(in LatticeMutation delete, string key) =>
        IsOtherShards(delete) && Cache.ContainsKey(key) && (delete.Kind == MutationKind.DeleteRange ? IsOutOfReach(delete, key) : IsOverOwnRow(delete));

    private void DropPrepareInCopy(Guid batch, string key, Dictionary<string, LwwValue<byte[]>> prepared)
    {
        if (IsCrdtChange(batch, key))
        {
            CancelChange(batch, key);
            return;
        }

        SettleReplayWorkOfPrepare(batch, key);
        // The batch can have been open still: a plain value under a newer row is not passed on by a move. Nothing else says that its end does nothing here, and
        // a snapshot can name the batch, so every leaf that opens from it would refuse to read the key (issue #7131).
        RecordTerminalWitness(batch, key);
        prepared.Remove(key);
        _preparesOfOtherShards?.Remove((batch, key));
        _batchesByKey.Remove(key, batch);
    }

    /// <summary>
    /// What a direct write or delete of <paramref name="key"/> stamped <paramref name="stamp"/> has to record if it loses to a row that is known only from another shard
    /// (<see cref="OtherShardsCopies.HadLost"/>); <see langword="null"/> as good as always.
    /// </summary>
    private DeleteScope? ScopeIfLostToOtherShard(string key, HybridLogicalClock stamp) =>
        _rowsOfOtherShards is { Count: > 0 } rows && rows.Contains(key) && Cache.TryPeekRow(key, out var row, out _) && row.Timestamp > stamp ? new() { SparedKeys = [key] } : null;

    /// <summary>
    /// Whether this shard's <paramref name="copy"/> is the very row that is here, by its stamp, and the row has more in it. The leaf has read what the other shard had done to the key since it took the
    /// slot, and has put it on what it held itself before the slot left (<see cref="_changedByOtherShards"/>). A batch that had replaced that can end later in what is read. The copy that came back is
    /// the whole row, and is not added to it. What this shard has added itself is not meant: that can be missing in a copy with the same stamp. A tree that declares its kind joins: nobody replaces
    /// a value there.
    /// </summary>
    private bool IsRowWithoutWhatWasAdded(in LatticeMutation copy) =>
        copy is { Kind: MutationKind.Set, IsTombstone: false, Value: not null } && _changedByOtherShards?.TryGetValue(copy.Key, out var changedAt) == true && changedAt == copy.Timestamp
        && OtherShardsCopies.IsCopy(copy) && !IsOtherShards(copy) && !IsCrdtTree
        && Cache.TryPeekRow(copy.Key, out var row, out _) && row is { IsTombstone: false, Value: not null } && row.Timestamp == copy.Timestamp
        && Cache.GetMergeMode(copy.Key) is { } kind and not LatticeMergeMode.LwwRegister && !IsAllIn(copy.Key, kind, row.Value, copy.Value);

    /// <summary>The rows of this shard that another shard's change was put on while the log was read, and the stamp of the last one. Nearly always none.</summary>
    private Dictionary<string, HybridLogicalClock>? _changedByOtherShards;

    /// <summary>Whether another shard's copy is older than the delete that the row is: it says nothing, and does not make a counter of the row.</summary>
    private bool IsUnderNewerDelete(in LatticeMutation record) =>
        OtherShardsCopies.IsCopy(record) && IsOtherShards(record) && Cache.TryPeekRow(record.Key, out var row, out _) && row.IsTombstone && record.Timestamp < row.Timestamp;

    /// <summary>
    /// Whether the record is what the end of a batch brought to another shard, for a change that was prepared here and whose end this shard has still to apply. That end adds it, in the order in which this
    /// shard knows the ends: added before, it would lift the row above the value or delete of a batch that is still open here, and which then removes nothing of what is under it. One from before the delete that the change was
    /// made on removes nothing anyway. From then on the prepare counts as the other shard's, so what that shard has logged since, and the row that comes back with the slot, settle it.
    /// </summary>
    private bool IsOwnChangeToldByAnotherShard(in LatticeMutation record) =>
        record is { IsBackstop: true, IsTombstone: false, JoinedAs: { } kind } && kind != LatticeMergeMode.LwwRegister && IsOtherShards(record)
        && _pendingTxDeltas?.GetValueOrDefault(record.TransactionId)?.ContainsKey(record.Key) == true && !IsPrepareOfOtherShards(record.TransactionId, record.Key)
        && MayBeReplacedByOpenBatch(record.Key, record.BuildsOnDelete.GetValueOrDefault());

    /// <summary>
    /// Whether the record is what the end of a batch brought to another shard, and is passed over under this shard's newer row, while the change was prepared here too. The row need not have it: this shard was given the slot back
    /// before the end, and somebody wrote here. So the change is not settled, and this shard's own end adds it.
    /// </summary>
    private bool IsOwnChangeMissing(in LatticeMutation record) =>
        record is { IsBackstop: true, IsTombstone: false, JoinedAs: { } kind } && kind != LatticeMergeMode.LwwRegister && IsOtherShards(record)
        && _pendingTxDeltas?.GetValueOrDefault(record.TransactionId)?.ContainsKey(record.Key) == true && !IsPrepareOfOtherShards(record.TransactionId, record.Key)
        && Cache.TryPeekRow(record.Key, out var row, out _) && !row.IsTombstone && row.Timestamp > record.Timestamp;

    private bool IsPrepareOfOtherShards(Guid batch, string key) => _preparesOfOtherShards?.Contains((batch, key)) == true;
}
