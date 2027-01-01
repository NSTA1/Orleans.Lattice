using System.Runtime.InteropServices;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// What the row of a key is made of while a batch is open that deletes the key or writes it as a plain value: something that lies under, and the changes on it. A batch that
/// ends takes out what came before it, and nothing else, also if the row has a newer stamp (issue #7131). The live leaf keeps the same for each such batch
/// (<c>ChangesBeside</c>). Here all rows are read before the first end, so it is kept for the key.
/// </summary>
internal sealed partial class SnapshotProjectionFolder
{
    /// <summary>Once a row holds this many changes, those that no batch on the key parts are kept as their sum. A long tail can have very many of a counter.</summary>
    internal int MaxChangesKeptSingly { get; init; } = 128;

    /// <summary>A change that has ended, with its prepare and the delete or plain value that it names. One that no batch made has its own stamp.</summary>
    /// <param name="OpenThen">The batches that replace the key and were open when it ended, if its row says so. The others had ended, and do not take it out if they are values that go by the ends.</param>
    /// <param name="SumFrom">Set for a sum of changes, which is one change in <c>Read</c>: where the oldest of them stands. The newest stands at the stamp of <c>Prepared</c>.</param>
    /// <param name="Read">The change as it was read from <c>Delta</c>, if it still is known.</param>
    private readonly record struct EndedChange(LwwValue<byte[]> Prepared, HybridLogicalClock? Named, byte[] Delta, LatticeMergeMode Mode, Guid[]? OpenThen = null, HybridLogicalClock? SumFrom = null, object? Read = null)
    {
        /// <summary>A batch's delete or value that was prepared later than this removes the change (<see cref="BPlusLeafGrain.IsBeforeBatchDelete(HybridLogicalClock?, in LwwValue{byte[]}, in LwwValue{byte[]})"/>).</summary>
        internal HybridLogicalClock Place => Named > Prepared.Timestamp ? Named.Value : Prepared.Timestamp;
    }

    /// <param name="Under">What lies under the changes. A batch's value or delete can have a newer stamp here than its prepare.</param>
    /// <param name="Place">When that was: the stamp of the prepare for a batch's.</param>
    /// <param name="Row">The stamp of the row that this was noted for.</param>
    /// <param name="Changes">The changes in their order.</param>
    /// <param name="SumAt">With how many changes they are summed up next.</param>
    private readonly record struct RowParts(LwwValue<byte[]> Under, HybridLogicalClock Place, HybridLogicalClock Row, List<EndedChange> Changes, int SumAt = 0);

    private readonly Dictionary<string, RowParts> _rowParts = [];

    /// <summary>All prepared changes, also those that do not count any more. The other prepares replace the key.</summary>
    private readonly HashSet<(Guid TxId, string Key)> _preparedChanges = [];

    /// <summary>What the leaf has told that an open batch leaves of the row: with its snapshot, or in the record of the row. It goes before <see cref="_rowParts"/>.</summary>
    private readonly Dictionary<(Guid Batch, string Key), BatchOpenElsewhere> _whatStays = [];

    /// <summary>What the leaf knew of the seeded rows. Call after the last <see cref="SeedRow"/>.</summary>
    public void SeedWhatStays(BatchOpenElsewhere[]? told)
    {
        foreach (var one in told ?? [])
        {
            if (one.ReplacesAt is null)
                continue;
            if (one.OnRow is not null)
                _whatStays[(one.Batch, one.Key)] = one;
            if (DeclaredKind is null)
                _toldByCopies[(one.Batch, one.Key)] = one;
        }
    }

    /// <summary>A change is in the row now, <paramref name="left"/>, that lay under it before.</summary>
    private void FollowRow(string key, HybridLogicalClock before, HybridLogicalClock left, HybridLogicalClock changedAt, byte[] delta, LatticeMergeMode mode)
    {
        foreach (var batch in _whatStays.Count == 0 ? [] : _batchesByKey.Of(key) ?? [])
        {
            if (!_whatStays.TryGetValue((batch, key), out var told) || told.OnRow != before)
                continue;
            _whatStays[(batch, key)] = changedAt < told.ReplacesAt ? told with { OnRow = left, HoldsOlder = true }
                : told with { OnRow = left, Added = new() { Value = AddTo(crdtShapes.TryGet(_shapeTreeId, mode)!, told.Added?.Value, delta), ExpiresAtTicks = told.Added?.ExpiresAtTicks ?? 0 }, AddedAs = mode };
        }
    }

    /// <summary>The batch ends. <see langword="false"/> if nothing is known for this row.</summary>
    private bool ReplacesAsTold(Guid batch, string key, in LwwValue<byte[]> replaces, in LwwValue<byte[]> row)
    {
        if (!_whatStays.Remove((batch, key), out var told) || told.OnRow != row.Timestamp || told.ReplacesAt != replaces.Timestamp
            || row.Timestamp < replaces.Timestamp || told is { Under: not null, HoldsOlder: false })
            return false;
        var under = told.Under ?? replaces;
        var stamp = TreeShardConsolidationGrain.JustAbove(row.Timestamp);
        if (told.Added is { } added)
        {
            if ((told.AddedAs ?? GetMode(key)) is not { } mode || Joined(under, added.Value!, mode) is not { } sum)
                return false;
            StorePlainValue(key, under with { Timestamp = stamp });
            stamp = TreeShardConsolidationGrain.JustAbove(stamp);
            MergeIntoEntries(key, row with { Value = sum, Timestamp = stamp, ExpiresAtTicks = Math.Max(under.ExpiresAtTicks, added.ExpiresAtTicks) });
            RecordMode(key, mode);
        }
        else
        {
            StorePlainValue(key, under with { Timestamp = stamp });
        }

        foreach (var other in _batchesByKey.Of(key) ?? [])
        {
            if (_whatStays.TryGetValue((other, key), out var open) && open.OnRow == row.Timestamp)
                _whatStays[(other, key)] = open.ReplacesAt > replaces.Timestamp ? open with { OnRow = stamp }
                    : open with { Under = under with { Timestamp = stamp }, Added = told.Added, AddedAs = told.AddedAs, HoldsOlder = false, OnRow = stamp };
        }

        return true;
    }

    /// <summary>The newer row <paramref name="change"/> added to the older <paramref name="row"/>, or <see langword="null"/> if the newer one counts alone, as when the older had expired before it.</summary>
    internal LwwValue<byte[]>? AddedTo(in LwwValue<byte[]> row, in LwwValue<byte[]> change, LatticeMergeMode mode) =>
        !change.IsTombstone && change.Value is { } added && !CountsAsDeleted(row, change.Timestamp) && Joined(row, added, mode) is { } sum
            ? change with { Value = sum, ExpiresAtTicks = row.IsTombstone || BPlusLeafGrain.BringsExpiredBack(row, change.Timestamp, DeclaredKind is not null) ? change.ExpiresAtTicks : Math.Max(change.ExpiresAtTicks, row.ExpiresAtTicks) }
            : null;

    /// <summary>The state <paramref name="added"/> to <paramref name="under"/>, or <see langword="null"/> if that is another kind of value.</summary>
    private byte[]? Joined(in LwwValue<byte[]> under, byte[] added, LatticeMergeMode mode)
    {
        if (under is not { IsTombstone: false, Value: { Length: > 0 } value })
            return added;
        if (crdtShapes.TryGet(_shapeTreeId, mode) is not { } shape)
            return null;
        try
        {
            var state = shape.DeserializeState(StripForFold(value));
            shape.MergeStates(state, shape.DeserializeState(StripForFold(added)));
            return shape.SerializeState(state);
        }
        catch (Exception)
        {
            // As in IsOverAnotherValue.
            return null;
        }
    }

    private bool IsReplacedByOpenBatch(string key) =>
        DeclaredKind is null && _batchesByKey.Of(key) is { } batches && HasReplacement(key, batches);

    // Asked for every record that is read, so without a closure.
    private bool HasReplacement(string key, List<Guid> batches)
    {
        foreach (var batch in batches)
        {
            if (!_preparedChanges.Contains((batch, key)))
                return true;
        }

        return false;
    }

    private RowParts PartsOf(string key, in LwwValue<byte[]> row) =>
        _rowParts.TryGetValue(key, out var known) && known.Row == row.Timestamp ? known : new(row, row.Timestamp, row.Timestamp, []);

    private void NoteChangeInRow(string key, in LwwValue<byte[]> before, HybridLogicalClock left, EndedChange change)
    {
        var parts = PartsOf(key, before);
        // What the change names was put under it, if the row was older.
        if (change.Named is { } named && named > before.Timestamp)
            parts = new(OpenValueAt(key, named) ?? LwwValue<byte[]>.Tombstone(named), named, named, []);
        if (!IsNoted(parts.Changes, change))
            parts.Changes.Add(ReferenceEquals(_lastDelta.Bytes, change.Delta) ? change with { Read = _lastDelta.Read } : change);
        if (parts.Changes.Count >= Math.Max(MaxChangesKeptSingly, parts.SumAt))
        {
            SumUp(key, parts.Changes);
            // Where many batches part them, not for each change again.
            parts = parts with { SumAt = 2 * parts.Changes.Count };
        }

        _rowParts[key] = parts with { Row = left };
    }

    private static bool IsNoted(List<EndedChange> changes, in EndedChange change)
    {
        foreach (ref readonly var known in CollectionsMarshal.AsSpan(changes))
        {
            if (known.Prepared.Timestamp == change.Prepared.Timestamp && known.Delta.AsSpan().SequenceEqual(change.Delta))
                return true;
        }

        return false;
    }

    /// <summary>
    /// Leaves in <paramref name="changes"/> those as one that every batch on the key takes out together or not at all. A batch whose prepare is read only later and lies between them can
    /// no longer part them. The stamps decide then (<see cref="ReplacesPartOfRow"/>).
    /// </summary>
    private void SumUp(string key, List<EndedChange> changes)
    {
        List<HybridLogicalClock> batches = [];
        foreach (var batch in _batchesByKey.Of(key) ?? [])
        {
            if (!_preparedChanges.Contains((batch, key)) && _pendingTx.GetValueOrDefault(batch)?.TryGetValue(key, out var replaces) == true)
                batches.Add(replaces.Timestamp);
        }

        batches.Sort();
        List<EndedChange> summed = [];
        List<List<object>?> sums = [];
        Dictionary<(int, LatticeMergeMode, string?, bool), int> places = [];
        foreach (var change in changes)
        {
            var after = batches.BinarySearch(change.Place);
            var group = (after < 0 ? ~after : after + 1, change.Mode, change.Prepared.OriginClusterId, change.Named is null);
            if (crdtShapes.TryGet(_shapeTreeId, change.Mode) is { CombineDeltaRun: not null } shape && places.TryGetValue(group, out var at) && SpanOf(summed[at], change) is { } span)
            {
                (sums[at] ??= [Read(shape, summed[at])]).Add(Read(shape, change));
                summed[at] = span;
                continue;
            }

            places[group] = summed.Count;
            summed.Add(change);
            sums.Add(null);
        }

        for (var i = 0; i < summed.Count; i++)
        {
            if (sums[i] is { } sum)
                summed[i] = summed[i] with { Read = crdtShapes.TryGet(_shapeTreeId, summed[i].Mode)!.CombineDeltaRun!(sum) };
        }

        changes.Clear();
        changes.AddRange(summed);
    }

    /// <summary>Where the two stand as one, or <see langword="null"/> if a batch that ends could take out one of them alone.</summary>
    private static EndedChange? SpanOf(in EndedChange one, in EndedChange other)
    {
        if (!(one.OpenThen ?? []).AsSpan().SequenceEqual(other.OpenThen ?? []) || one.OpenThen is null != other.OpenThen is null)
            return null;
        var (first, last) = (one.SumFrom ?? one.Place, one.Place);
        first = (other.SumFrom ?? other.Place) < first ? other.SumFrom ?? other.Place : first;
        last = other.Place > last ? other.Place : last;
        return one with { Prepared = one.Prepared with { Timestamp = last, ExpiresAtTicks = Math.Max(one.Prepared.ExpiresAtTicks, other.Prepared.ExpiresAtTicks) }, Named = one.Named is null ? null : last, Delta = [], SumFrom = first };
    }

    private object Read(CrdtShape shape, in EndedChange change) => change.Read ?? shape.DeserializeDelta(StripForFold(change.Delta));

    private LwwValue<byte[]>? OpenValueAt(string key, HybridLogicalClock stamp)
    {
        foreach (var batch in _batchesByKey.Of(key) ?? [])
        {
            if (_pendingTx.GetValueOrDefault(batch)?.TryGetValue(key, out var value) == true && value.Timestamp == stamp)
                return value;
        }

        return null;
    }

    /// <summary>The row before a record is read, and what the record's batch had prepared. <see langword="null"/> if nobody needs it.</summary>
    private (LwwValue<byte[]> Row, LwwValue<byte[]>? Prepared, EndedChange? Change)? RowBeforeRecord(in LatticeMutation record)
    {
        if (record is not { Kind: MutationKind.Set or MutationKind.Delete, IsPrepared: false } || !IsReplacedByOpenBatch(record.Key))
            return null;
        LwwValue<byte[]>? prepared = null;
        EndedChange? change = null;
        var isChange = false;
        if (_pendingTx.GetValueOrDefault(record.TransactionId)?.TryGetValue(record.Key, out var staged) == true)
        {
            prepared = staged;
            isChange = _preparedChanges.Contains((record.TransactionId, record.Key));
            if (_pendingTxDeltas.GetValueOrDefault(record.TransactionId)?.TryGetValue(record.Key, out var delta) == true)
                change = new(staged, NamedBy(record.TransactionId, record.Key), delta.Delta, delta.Mode);
        }

        return (_entries.GetValueOrDefault(record.Key), isChange && change is null ? null : prepared, change);
    }

    private void NoteRowRead(in LatticeMutation record, (LwwValue<byte[]> Row, LwwValue<byte[]>? Prepared, EndedChange? Change)? read)
    {
        if (read is not { } known || !_entries.TryGetValue(record.Key, out var row) || row.Timestamp == known.Row.Timestamp)
            return;
        var (before, prepared, change) = known;
        if (record.DeleteScope?.WhatStays is { } told && row.Timestamp == record.Timestamp)
        {
            foreach (var one in told)
                _whatStays[(one.Batch, record.Key)] = one;
        }
        // What the change names was put under it, if the row was older. Then the row is no longer the one that was told of.
        else if (record.Delta is { } added && !(record.BuildsOnDelete > before.Timestamp))
        {
            FollowRow(record.Key, before.Timestamp, row.Timestamp, record.Timestamp, added, record.Mode);
        }

        var isJoined = record.JoinedAs is { } and not LatticeMergeMode.LwwRegister;
        if (record.Delta is { } delta)
        {
            NoteChangeInRow(record.Key, before, row.Timestamp, new(new() { Timestamp = record.Timestamp, OriginClusterId = record.OriginClusterId, ExpiresAtTicks = record.ExpiresAtTicks > before.ExpiresAtTicks ? record.ExpiresAtTicks : 0 }, record.BuildsOnDelete, delta, record.Mode));
        }
        else if (isJoined && change is { } ended)
        {
            NoteChangeInRow(record.Key, before, row.Timestamp, ended with { OpenThen = record.DeleteScope?.OpenBatches ?? [] });
        }
        else if (prepared is { } own && change is null && !isJoined && (own.IsTombstone ? row.IsTombstone : row.Value is not null && own.Value.AsSpan().SequenceEqual(row.Value)))
        {
            // A batch's own delete or value, wherever its row stands. What was changed beside it comes with the next record.
            var changes = PartsOf(record.Key, before).Changes;
            changes.RemoveAll(one => BPlusLeafGrain.IsBeforeBatchDelete(one.Named, one.Prepared, own));
            _rowParts[record.Key] = new(row, own.Timestamp, row.Timestamp, changes);
        }
        else
        {
            _rowParts[record.Key] = prepared is not null && change is null && isJoined
                ? PartsOf(record.Key, before) with { Row = row.Timestamp } : new(row, row.Timestamp, row.Timestamp, []);
        }
    }

    /// <summary>As on the live leaf: what this shard has done to a key itself, where another shard's record is in the row too.</summary>
    private readonly Dictionary<string, (LwwValue<byte[]> Row, LatticeMergeMode Kind, HybridLogicalClock? Under)> _ownPartsOfRows = new(StringComparer.Ordinal);

    private void KeepOwnRowApart(in LatticeMutation record)
    {
        if (record is { Kind: MutationKind.Set, IsPrepared: false, IsTombstone: false } and ({ Delta: not null } or { JoinedAs: not LatticeMergeMode.LwwRegister })
            && DeclaredKind is null && !_rowsOfOtherShards.Contains(record.Key) && !_ownPartsOfRows.ContainsKey(record.Key) && _entries.TryGetValue(record.Key, out var row) && !row.IsTombstone)
            _ownPartsOfRows[record.Key] = (row, GetMode(record.Key) ?? LatticeMergeMode.LwwRegister, _deletesUnderRows.TryGetValue(record.Key, out var under) ? under : null);
    }

    /// <summary>As on the live leaf: a page that says what was deleted or written over, and the row that a batch's end has left, are all that this shard had, but for what it has logged beside them.</summary>
    private void DropWhatOthersAdded(in LatticeMutation record)
    {
        var key = record.Key;
        var isKept = _ownPartsOfRows.Remove(key, out var own);
        if (isKept && record.IsTombstone && BPlusLeafGrain.IsLeftByAnEnd(record))
        {
            // As on the live leaf.
            _ownPartsOfRows[key] = own.Row.Timestamp > record.Timestamp ? own : (default, default, record.Timestamp);
            return;
        }

        if ((!isKept && !_rowsOfOtherShards.Contains(key)) || DeclaredKind is not null || record.IsTombstone || !_entries.TryGetValue(key, out var row) || row.IsTombstone)
            return;
        if ((OtherShardsCopies.IsCopy(record) || record.IsRowLeftByCommit) && !record.IsBackstop)
        {
            if (record is not { KnowsDeletes: true, JoinedAs: { } and not LatticeMergeMode.LwwRegister } || (!isKept && row.Timestamp > record.Timestamp))
                return;
            _wasACopy = LeavesACopy(record);
            _entries.Remove(key);
            _rowsBelowOpenDeletes.Remove(key);
            _modes.Remove(key);
            _deletesUnderRows.Remove(key);
            if (own.Row.Timestamp == default)
                return;
            if (own.Under is { } under)
                _deletesUnderRows[key] = under;
            MergeIntoEntries(key, own.Row);
            if (own.Kind != LatticeMergeMode.LwwRegister)
                RecordMode(key, own.Kind);
            return;
        }

        var kind = record is { IsBackstop: true, JoinedAs: { } joinedAs } ? joinedAs : record.Delta is not null ? record.Mode : LatticeMergeMode.LwwRegister;
        if (kind == LatticeMergeMode.LwwRegister || (own.Kind != kind && own.Kind != LatticeMergeMode.LwwRegister) || crdtShapes.TryGet(_shapeTreeId, kind) is not { } shape)
            return;
        var state = record.IsBackstop ? record.Value : AddTo(shape, null, record.Delta!);
        if (state is null)
            return;
        // A batch's row has its own expiry, not the one of what other shards did. It is all there is if this shard's row had expired before, or is older than what the row says was replaced elsewhere.
        var startsAnew = record.Delta is null
            && (record.BuildsOnDelete >= own.Row.Timestamp || AddsNothingTo(new() { Timestamp = record.Timestamp, ExpiresAtTicks = record.ExpiresAtTicks }, own.Row));
        if (record.Delta is null)
            row = row with { ExpiresAtTicks = startsAnew ? record.ExpiresAtTicks : Math.Max(own.Row.ExpiresAtTicks, record.ExpiresAtTicks) };
        if ((startsAnew ? state : Joined(own.Row, state, kind)) is not { } before)
            return;
        // With the stamp of what this shard has done itself, as on the live leaf.
        var at = own.Row.Timestamp > record.Timestamp ? own.Row.Timestamp : record.Timestamp;
        _ownPartsOfRows[key] = (row with { Value = before, Timestamp = at }, kind, record.BuildsOnDelete > (own.Under ?? default) ? record.BuildsOnDelete : own.Under);
    }

    private bool _wasACopy;

    /// <summary>What a copied row tells of open deletes and plain values whose prepare is in the log of another shard or tree.</summary>
    private readonly NotesByBatch<BatchOpenElsewhere> _toldByCopies = new();

    private void NoteToldByCopy(in LatticeMutation copy)
    {
        if (copy is not { IsMerge: true, DeleteScope.WhatStays: { } told } || DeclaredKind is not null || IsOtherShards(copy))
            return;
        foreach (var one in told)
        {
            if (one.ReplacesAt is null || _pendingTx.GetValueOrDefault(one.Batch)?.ContainsKey(copy.Key) == true)
                continue;
            _toldByCopies[(one.Batch, copy.Key)] = one;
            if (_entries.TryGetValue(copy.Key, out var row) && row.Timestamp == copy.Timestamp)
                _whatStays[(one.Batch, copy.Key)] = one;
        }
    }

    private IEnumerable<(string Key, LwwValue<byte[]> Replaces, BatchOpenElsewhere Told)> ToldOf(Guid batch) => _toldByCopies.Count == 0 ? [] :
        _toldByCopies.Of(batch).Where(one => _pendingTx.GetValueOrDefault(batch)?.ContainsKey(one.Key) != true).Select(static one => (one.Key, new LwwValue<byte[]> { Timestamp = one.Value.ReplacesAt!.Value, IsTombstone = one.Value.DeletedAt is not null }, one.Value));

    /// <summary>As on the live leaf, for the ends that are read.</summary>
    private void CancelChangesUnderToldReplacements(Guid batch)
    {
        foreach (var (key, replaces, told) in ToldOf(batch))
        {
            if (replaces.IsTombstone || BatchValueOrders.Of(told.ValueOrder ?? BatchValueOrder.ByPrepares, DeclaredKind) == BatchValueOrder.ByPrepares)
                CancelChangesBeforeBatchDelete(key, replaces, isOtherShards: false);
        }
    }

    /// <summary>The batch ends. A later write or delete that lies under the row stands again without what was older than the batch, or the row goes with the batch's delete. A value of the batch itself comes with a record of its own.</summary>
    private void EndToldReplacements(Guid batch)
    {
        CancelChangesUnderToldReplacements(batch);
        foreach (var (key, replaces, told) in ToldOf(batch))
        {
            if ((replaces.IsTombstone || told.Under is not null) && _entries.TryGetValue(key, out var row) && !row.IsTombstone)
                ReplacesAsTold(batch, key, replaces, row);
        }

        _toldByCopies.Remove(batch);
    }

    /// <summary>
    /// A batch ends that <paramref name="replaces"/> the key, and the row has a newer stamp than its prepare. What came before the batch goes. If that is all that lies under,
    /// the batch's delete or value takes its place. Returns whether the row was changed: if not, the stamps decide,
    /// as they do if the row is not made of what is noted.
    /// </summary>
    private bool ReplacesPartOfRow(Guid batch, string key, LwwValue<byte[]> replaces)
    {
        if (DeclaredKind is not null || !_entries.TryGetValue(key, out var row) || row.IsTombstone)
            return false;
        if (ReplacesAsTold(batch, key, replaces, row))
            return true;
        if (!_rowParts.TryGetValue(key, out var parts) || row.Timestamp != parts.Row
            || row.Timestamp < replaces.Timestamp || parts.Place == replaces.Timestamp)
            return false;
        var isOver = parts.Place < replaces.Timestamp;
        var isSpared = !RemovesOlderChanges(batch, key, replaces);
        var stays = 0;
        foreach (var change in parts.Changes)
        {
            // A sum of which only a part would go.
            if (change.SumFrom < replaces.Timestamp && change.Place >= replaces.Timestamp)
                return false;
            stays += StaysBeside(change, batch, replaces, isSpared) ? 1 : 0;
        }

        // Most batches of a long tail change nothing, so this comes before the row is built.
        if ((!isOver && stays == parts.Changes.Count) || !(Built(parts.Under, parts.Changes) is { } built && IsSameState(built, row.Value!, parts.Changes)))
            return false;
        List<EndedChange> later = new(stays);
        foreach (var change in parts.Changes)
        {
            if (StaysBeside(change, batch, replaces, isSpared))
                later.Add(change);
        }

        var under = isOver ? replaces : parts.Under;
        var left = Built(under, later);
        if (stays > 0 && left is null)
            return false;

        var stamp = TreeShardConsolidationGrain.JustAbove(row.Timestamp);
        StorePlainValue(key, under with { Timestamp = stamp });
        if (stays > 0)
        {
            foreach (var _ in later)
                stamp = TreeShardConsolidationGrain.JustAbove(stamp);
            NoteCopyUnder(key);
            MergeIntoEntries(key, row with { Value = left, Timestamp = stamp, ExpiresAtTicks = later.Aggregate(under.ExpiresAtTicks, static (expiry, change) => Math.Max(expiry, change.Prepared.ExpiresAtTicks)) });
            RecordMode(key, later[^1].Mode);
        }
        else if (!under.IsTombstone && isOver && LaterOpenAbove(key, replaces.Timestamp) is { } above)
        {
            _rowsBelowOpenDeletes[key] = above;
        }

        _rowParts[key] = new(under, isOver ? replaces.Timestamp : parts.Place, stamp, later, parts.SumAt);
        return true;
    }

    private static bool StaysBeside(in EndedChange change, Guid batch, in LwwValue<byte[]> replaces, bool isSpared) =>
        !BPlusLeafGrain.IsBeforeBatchDelete(change.Named, change.Prepared, replaces) || (isSpared && change.OpenThen is { } open && Array.IndexOf(open, batch) < 0);

    /// <summary>Whether the two say the same. The changes of a sum can have come into the row in another order, and then stand in another order in it.</summary>
    private bool IsSameState(byte[] one, byte[] other, List<EndedChange> changes) =>
        one.AsSpan().SequenceEqual(other)
        || (changes.Count > 0 && Joined(new() { Value = one }, other, changes[^1].Mode).AsSpan().SequenceEqual(one) && Joined(new() { Value = other }, one, changes[^1].Mode).AsSpan().SequenceEqual(other));

    /// <summary><paramref name="under"/> with the changes on it, or <see langword="null"/> if they cannot be added to it.</summary>
    private byte[]? Built(in LwwValue<byte[]> under, List<EndedChange> changes)
    {
        var state = under.IsTombstone ? null : under.Value;
        try
        {
            for (var i = 0; i < changes.Count;)
            {
                if (crdtShapes.TryGet(_shapeTreeId, changes[i].Mode) is not { } shape)
                    return null;
                // All that can be added in one go, so that the state is not read and written for each.
                List<object> together = [Read(shape, changes[i])];
                for (i++; shape.CombineDeltaRun is not null && i < changes.Count && changes[i].Mode == shape.Mode; i++)
                    together.Add(Read(shape, changes[i]));
                state = AddTo(shape, state, together.Count == 1 ? together[0] : shape.CombineDeltaRun!(together));
            }
        }
        catch (Exception)
        {
            // Another kind of value, as in IsOverAnotherValue.
            return null;
        }

        return state;
    }
}
