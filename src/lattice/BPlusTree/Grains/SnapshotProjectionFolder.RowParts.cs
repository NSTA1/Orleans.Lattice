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
    /// <param name="SumFrom">Set for a sum of changes, whose state is in <c>Delta</c>: where the oldest of them stands. The newest stands at the stamp of <c>Prepared</c>.</param>
    private readonly record struct EndedChange(LwwValue<byte[]> Prepared, HybridLogicalClock? Named, byte[] Delta, LatticeMergeMode Mode, Guid[]? OpenThen = null, HybridLogicalClock? SumFrom = null)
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
            if (one is { OnRow: not null, ReplacesAt: not null })
                _whatStays[(one.Batch, one.Key)] = one;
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
                : told with { OnRow = left, Added = new() { Value = AddTo(crdtShapes.TryGet(_shapeTreeId, mode)!, told.Added?.Value, delta), ExpiresAtTicks = told.Added?.ExpiresAtTicks ?? 0 } };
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
            if (GetMode(key) is not { } mode || Joined(under, added.Value!, mode) is not { } sum)
                return false;
            StorePlainValue(key, under with { Timestamp = stamp });
            stamp = TreeShardConsolidationGrain.JustAbove(stamp);
            MergeIntoEntries(key, row with { Value = sum, Timestamp = stamp });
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
                    : open with { Under = under with { Timestamp = stamp }, Added = told.Added, HoldsOlder = false, OnRow = stamp };
        }

        return true;
    }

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
        DeclaredKind is null && _batchesByKey.Of(key)?.Exists(batch => !_preparedChanges.Contains((batch, key))) == true;

    private RowParts PartsOf(string key, in LwwValue<byte[]> row) =>
        _rowParts.TryGetValue(key, out var known) && known.Row == row.Timestamp ? known : new(row, row.Timestamp, row.Timestamp, []);

    private void NoteChangeInRow(string key, in LwwValue<byte[]> before, HybridLogicalClock left, EndedChange change)
    {
        var parts = PartsOf(key, before);
        // What the change names was put under it, if the row was older.
        if (change.Named is { } named && named > before.Timestamp)
            parts = new(OpenValueAt(key, named) ?? LwwValue<byte[]>.Tombstone(named), named, named, []);
        if (!parts.Changes.Exists(known => known.Prepared.Timestamp == change.Prepared.Timestamp && known.Delta.AsSpan().SequenceEqual(change.Delta)))
            parts.Changes.Add(change);
        if (parts.Changes.Count >= Math.Max(MaxChangesKeptSingly, parts.SumAt))
        {
            var summed = SummedUp(key, parts.Changes);
            // Where many batches part them, not for each change again.
            parts = parts with { Changes = summed, SumAt = 2 * summed.Count };
        }

        _rowParts[key] = parts with { Row = left };
    }

    /// <summary>
    /// The same changes, with those as one that every batch on the key takes out together or not at all. A batch whose prepare is read only later and lies between them can
    /// no longer part them. The stamps decide then (<see cref="ReplacesPartOfRow"/>).
    /// </summary>
    private List<EndedChange> SummedUp(string key, List<EndedChange> changes)
    {
        List<HybridLogicalClock> batches = [];
        foreach (var batch in _batchesByKey.Of(key) ?? [])
        {
            if (!_preparedChanges.Contains((batch, key)) && _pendingTx.GetValueOrDefault(batch)?.TryGetValue(key, out var replaces) == true)
                batches.Add(replaces.Timestamp);
        }

        batches.Sort();
        List<EndedChange> summed = [];
        Dictionary<(int, LatticeMergeMode, string?, bool), int> places = [];
        foreach (var change in changes)
        {
            var after = batches.BinarySearch(change.Place);
            var group = (after < 0 ? ~after : after + 1, change.Mode, change.Prepared.OriginClusterId, change.Named is null);
            if (places.TryGetValue(group, out var at) && SumOf(summed[at], change) is { } sum)
            {
                summed[at] = sum;
                continue;
            }

            places[group] = summed.Count;
            summed.Add(change);
        }

        return summed;
    }

    private EndedChange? SumOf(in EndedChange one, in EndedChange other)
    {
        if (!(one.OpenThen ?? []).AsSpan().SequenceEqual(other.OpenThen ?? []) || one.OpenThen is null != other.OpenThen is null || Added(Added(null, one), other) is not { } state)
            return null;
        var (first, last) = (one.SumFrom ?? one.Place, one.Place);
        first = (other.SumFrom ?? other.Place) < first ? other.SumFrom ?? other.Place : first;
        last = other.Place > last ? other.Place : last;
        return one with { Prepared = one.Prepared with { Timestamp = last }, Named = one.Named is null ? null : last, Delta = state, SumFrom = first };
    }

    /// <summary><paramref name="state"/> with the change in it.</summary>
    private byte[]? Added(byte[]? state, in EndedChange change)
    {
        if (crdtShapes.TryGet(_shapeTreeId, change.Mode) is not { } shape)
            return null;
        return change.SumFrom is null ? AddTo(shape, state, change.Delta) : Joined(new() { Value = state }, change.Delta, change.Mode);
    }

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
            NoteChangeInRow(record.Key, before, row.Timestamp, new(new() { Timestamp = record.Timestamp, OriginClusterId = record.OriginClusterId }, record.BuildsOnDelete, delta, record.Mode));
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
            || row.Timestamp < replaces.Timestamp || parts.Place == replaces.Timestamp
            || parts.Changes.Exists(change => change.SumFrom < replaces.Timestamp && change.Place >= replaces.Timestamp))
            return false;
        var isOver = parts.Place < replaces.Timestamp;
        var isSpared = !RemovesOlderChanges(batch, key, replaces);
        var later = parts.Changes.FindAll(change => !BPlusLeafGrain.IsBeforeBatchDelete(change.Named, change.Prepared, replaces) || (isSpared && change.OpenThen?.Contains(batch) == false));
        var under = isOver ? replaces : parts.Under;
        // Most batches of a long tail change nothing, so this comes before the row is built.
        if ((!isOver && later.Count == parts.Changes.Count) || !(Built(parts.Under, parts.Changes) is { } built && built.AsSpan().SequenceEqual(row.Value))
            || (later.Count > 0 && Built(under, later) is null))
            return false;

        var stamp = TreeShardConsolidationGrain.JustAbove(row.Timestamp);
        StorePlainValue(key, under with { Timestamp = stamp });
        if (later.Count == 0 && !under.IsTombstone && isOver && LaterOpenAbove(key, replaces.Timestamp) is { } above)
            _rowsBelowOpenDeletes[key] = above;
        foreach (var change in later)
        {
            stamp = TreeShardConsolidationGrain.JustAbove(stamp);
            NoteCopyUnder(key);
            MergeIntoEntries(key, row with { Value = Added(_entries.TryGetValue(key, out var held) && !held.IsTombstone ? held.Value : null, change), Timestamp = stamp });
            RecordMode(key, change.Mode);
        }

        _rowParts[key] = new(under, isOver ? replaces.Timestamp : parts.Place, stamp, later, parts.SumAt);
        return true;
    }

    /// <summary><paramref name="under"/> with the changes on it, or <see langword="null"/> if they cannot be added to it.</summary>
    private byte[]? Built(in LwwValue<byte[]> under, List<EndedChange> changes)
    {
        var state = under.IsTombstone ? null : under.Value;
        try
        {
            foreach (var change in changes)
            {
                if (Added(state, change) is not { } added)
                    return null;
                state = added;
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
