using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Prepares that brought their stamp from another leaf, shard or cluster (issue #7006). Whether a
/// delete came after one of them is told by the log, not by the stamps: see
/// <see cref="DeleteScope.CarriedPreparesUpTo"/>.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>Per log partition, the highest offset of such a prepare the leaf has taken in; stored with a snapshot.</summary>
    private long[]? _carriedPreparesUpTo;

    /// <summary>Where the undecided ones among them lie.</summary>
    private Dictionary<(Guid Batch, string Key), CarriedPrepareRecord>? _carriedPrepares;

    /// <summary>Notes a prepare this activation has appended, and a row that moved here.</summary>
    private void NoteCarriedPrepare(in WalRecord entry, long offset)
    {
        if (offset < 0)
            return;
        if (entry.IsMerge && (entry.IsTombstone || HoldsWhatItsOldLeafTookIn(entry.IsMerge, entry.JoinedAs)))
            NoteCopyTakenIn(entry.Key, offset, entry.Timestamp);
        if (CarriedPrepareRecord.Is(entry))
            NoteCarriedPrepare(entry.TransactionId, entry.Key, new(entry.ShardIndex, OverrideHoldPartitionOf(entry, Math.Max(1, _options?.WalPartitions ?? 1)), offset));
        else if (HoldsWhatItsOldLeafTookIn(entry.IsMerge, entry.JoinedAs))
            RaiseCarriedPreparesUpTo(OverrideHoldPartitionOf(entry, Math.Max(1, _options?.WalPartitions ?? 1)), offset);
    }

    /// <summary>
    /// Whether the record brought a CRDT value from another leaf. The changes of the batches
    /// settled there are in it, and their prepares lie below it in the same log partition.
    /// This leaf reads them too if it reads from before, and its deletes have to say that they came
    /// later. A batch still open there is named by its marker. A plain value needs none of this:
    /// the row itself keeps the older prepare out, and the deletes stay as small as they are.
    /// </summary>
    private bool HoldsWhatItsOldLeafTookIn(bool isMerge, LatticeMergeMode? joinedAs) =>
        isMerge && (IsCrdtTree || joinedAs is { } kind && kind != LatticeMergeMode.LwwRegister);

    /// <summary>Notes a row that moved here and is read from the log.</summary>
    private void NoteMovedRowRead(in LatticeMutation row)
    {
        if (LatticeApplyOffsetContext.Current is not { } offset || IsOtherShards(row) || !HoldsWhatItsOldLeafTookIn(row.IsMerge, row.JoinedAs))
            return;
        NoteCopyTakenIn(row.Key, offset, row.Timestamp);
        RaiseCarriedPreparesUpTo(LatticeApplyOffsetContext.CurrentPartition ?? 0, offset);
    }

    /// <summary>Notes a prepare that is read from the log.</summary>
    private void NoteCarriedPrepareRead(in LatticeMutation prepare)
    {
        if (LatticeApplyOffsetContext.Current is { } offset && CarriedPrepareRecord.Is(prepare))
            NoteCarriedPrepare(prepare.TransactionId, prepare.Key, new(prepare.ShardIndex, LatticeApplyOffsetContext.CurrentPartition ?? 0, offset));
    }

    private void NoteCarriedPrepare(Guid batch, string key, in CarriedPrepareRecord at)
    {
        if (at.Shard == LogsAsShard)
            RaiseCarriedPreparesUpTo(at.Partition, at.Offset);
        // Of a batch that has ended there is nothing to decide, unless a running leaf reads it again.
        if (_recentlyTerminal?.Contains(batch) == true && _pendingTx?.ContainsKey(batch) != true)
            return;

        var carried = _carriedPrepares ??= [];
        carried[(batch, key)] = carried.TryGetValue((batch, key), out var known) ? known.Or(at, LogsAsShard) : at;
    }

    private void RaiseCarriedPreparesUpTo(int partition, long offset)
    {
        var upTo = _carriedPreparesUpTo;
        if (upTo is null || partition >= upTo.Length)
        {
            var known = upTo?.Length ?? 0;
            Array.Resize(ref upTo, Math.Max(partition + 1, _options?.WalPartitions ?? 1));
            Array.Fill(upTo, -1L, known, upTo.Length - known);
            _carriedPreparesUpTo = upTo;
        }

        upTo[partition] = Math.Max(upTo[partition], offset);
    }

    private long[]? CaptureCarriedPreparesUpTo() => _carriedPreparesUpTo?.AsSpan().ToArray();

    /// <summary>
    /// The batches that were open elsewhere on keys that had moved here, as far as the loaded snapshot, the
    /// leaf's birth or the leaf this one divided from knew them (issues #7043 and #7010). They are what is left of
    /// the markers after an opening: a read of such a key waits as it does for a marker, and a range delete
    /// leaves the key alone if it has no value.
    /// </summary>
    /// <remarks>
    /// A read does not wait for a value that is here already. What ended a batch here is in the log above the
    /// snapshot or in the witness, and a row that came with the value is at or above the prepare's stamp,
    /// which is kept in <see cref="_shadowMarkerStamps"/>.
    /// An entry too many brings nothing back, since the delete had no value of that key to remove. An
    /// entry goes when its batch ends here, committed, handed on or aborted, and when the key moves on.
    /// One whose batch never ends here stays, but entries only come with a key that moves here, one
    /// for each batch open on it then, so they do not add up while the leaf lives. Reads pass it once the
    /// registry has dropped the batch.
    /// </remarks>
    private Dictionary<string, HashSet<Guid>>? _openElsewhere;

    /// <summary>Whether the leaf holds a marker, one of this activation or one it has kept over an opening.</summary>
    private bool HasMarkers => _shadowedSagas is { Count: > 0 } || _openElsewhere is { Count: > 0 };

    /// <summary>Both kinds of markers. A key that has both comes twice.</summary>
    private IEnumerable<KeyValuePair<string, HashSet<Guid>>> Markers() => (_shadowedSagas ?? []).Concat(_openElsewhere ?? []);

    /// <summary>
    /// Whether the key has a marker of the batch without the prepare's stamp. The row cannot tell then that it holds
    /// the batch's value, and the store may bring the marker back: of two snapshots it merges, it keeps the names of both.
    /// </summary>
    private bool HasUnstampedMarker(Guid batch, string key) =>
        TryGetShadowedSagas(key, out var batches) && batches.Contains(batch) && ShadowMarkerStamp(key, batch) is null;

    /// <summary>
    /// The batches a snapshot has to name. Not only those with a marker: a division marks a key without a row last, and the new
    /// leaf may store a snapshot before that. Its row has the name from its birth on, but a leaf that opens from a
    /// snapshot goes by the snapshot alone.
    /// </summary>
    private Dictionary<string, Guid[]>? CaptureBatchesOpenElsewhere()
    {
        Dictionary<string, Guid[]>? captured = null;
        var sinceBirth = StillOpenSinceBirth()
            .Select(static open => KeyValuePair.Create(open.Key, new HashSet<Guid> { open.Batch }));
        foreach (var (key, batches) in Markers().Concat(sinceBirth))
        {
            if (!DeclaresKey(key) || batches.Where(batch => !IsTerminalWitnessed(batch, key)).ToArray() is not { Length: > 0 } open)
                continue;
            captured ??= [];
            captured[key] = captured.TryGetValue(key, out var others) ? [.. others.Union(open)] : open;
        }

        return captured;
    }

    private BatchOpenElsewhere[]? StampsOf(Dictionary<string, Guid[]>? batches)
    {
        List<BatchOpenElsewhere>? stamps = null;
        foreach (var (key, open) in batches ?? [])
        {
            foreach (var batch in open)
            {
                if (Described(key, batch, ShadowMarkerStamp(key, batch) ?? StampAtBirth(key, batch)) is { } known && known != new BatchOpenElsewhere(key, batch, null))
                    (stamps ??= []).Add(known);
            }
        }

        return WithinLimit(stamps);

        HybridLogicalClock? StampAtBirth(string key, Guid batch) =>
            Array.Find(state.State.BatchesOpenAtBirth ?? [], open => open.Key == key && open.Batch == batch).PreparedAt;
    }

    /// <summary>
    /// What a division at <paramref name="splitKey"/> passes on at the new leaf's birth of what this leaf has
    /// kept over an opening. The markers of this activation go their own way.
    /// </summary>
    private Dictionary<string, Guid[]>? BatchesOpenElsewhereFrom(string splitKey) =>
        _openElsewhere?.Where(open => string.CompareOrdinal(open.Key, splitKey) >= 0)
            .ToDictionary(static open => open.Key, static open => open.Value.ToArray()) is { Count: > 0 } moved
                ? moved
                : null;

    /// <summary>Every batch that is undecided here on a key from <paramref name="splitKey"/> on, for the new leaf to store.</summary>
    private BatchOpenElsewhere[]? BatchesOpenFrom(string splitKey)
    {
        if (!HasMarkers && _pendingTx is not { Count: > 0 })
            return null;

        var moved = Markers().Select(static open => open.Key)
            .Concat((_pendingTx ?? []).Values.SelectMany(static bucket => bucket.Keys))
            .Where(key => string.CompareOrdinal(key, splitKey) >= 0)
            .ToHashSet(StringComparer.Ordinal);
        List<BatchOpenElsewhere>? open = null;
        foreach (var (batch, (keys, stamps)) in CollectShadowMarkers(moved) ?? [])
        {
            foreach (var key in keys)
                (open ??= []).Add(Described(key, batch, stamps?.TryGetValue(key, out var preparedAt) == true ? preparedAt : null));
        }

        return WithinLimit(open);
    }

    private static BatchOpenElsewhere[]? WithinLimit(List<BatchOpenElsewhere>? named)
    {
        var left = MaxSettledChangeBytesAtBirth;
        return named?.ConvertAll(one => one.Stays is { } stays && (left -= stays.Value?.Length ?? 0) < 0 ? one with { Stays = null, OnRow = null } : one).ToArray();
    }

    /// <summary>This cluster's open batches that delete a key or write it as a plain value, and whose prepare only the leaf the key came from has, with its stamp.</summary>
    private Dictionary<(Guid Batch, string Key), HybridLogicalClock>? _replacementsOpenElsewhere;

    private void AdoptBatchesOpenElsewhere(Dictionary<string, Guid[]>? batches, BatchOpenElsewhere[]? stamps)
    {
        foreach (var (key, open) in batches ?? [])
        {
            foreach (var batch in open)
                AddOpenElsewhere(key, batch);
        }

        foreach (var (key, batch, preparedAt, deletedAt, changedAt, hasEnded, replacesAt, stays, onRow) in stamps ?? [])
        {
            if (hasEnded)
                continue;
            if ((deletedAt ?? changedAt) is { } at)
                (_preparesOpenElsewhere ??= [])[(batch, key)] = (at, deletedAt is not null);
            if (preparedAt is { } stamp && _openElsewhere?.TryGetValue(key, out var open) == true && open.Contains(batch))
                RecordShadowMarkerStamp(key, batch, stamp);
            if (replacesAt is not { } prepared)
                continue;
            (_replacementsOpenElsewhere ??= [])[(batch, key)] = prepared;
            if (stays is { } under && onRow is { } row)
                (_changesBeside ??= [])[(batch, key)] = new(batch, prepared) { LaterUnder = under, HoldsOlder = true, Row = new(row, ToldOnly, 0, null) };
        }
    }

    /// <summary>For an opening without a snapshot.</summary>
    private void AdoptBatchesOpenAtBirth()
    {
        var atBirth = state.State.BatchesOpenAtBirth;
        AdoptSettledAtBirth(state.State.SettledAtBirth, Named(atBirth));
        foreach (var (key, batch, heldAt) in state.State.SettledChangesAtBirth ?? [])
            KeepNewer(_heldBySnapshot ??= [], (batch, key), heldAt);
        foreach (var open in atBirth ?? [])
        {
            if (!open.HasEnded)
                AddOpenElsewhere(open.Key, open.Batch);
        }

        AdoptBatchesOpenElsewhere(null, atBirth);
    }

    private void AddOpenElsewhere(string key, Guid batch)
    {
        _openElsewhere ??= [];
        if (_openElsewhere.TryGetValue(key, out var known))
            known.Add(batch);
        else
            _openElsewhere[key] = [batch];
    }

    private void ForgetBatchOpenElsewhere(Guid batch)
    {
        foreach (var key in _openElsewhere?.Keys ?? Enumerable.Empty<string>())
            ForgetBatchOpenElsewhere(batch, key);
        foreach (var open in _preparesOpenElsewhere?.Keys ?? Enumerable.Empty<(Guid Batch, string Key)>())
        {
            if (open.Batch == batch)
                _preparesOpenElsewhere!.Remove(open);
        }

        foreach (var open in _replacementsOpenElsewhere?.Keys ?? Enumerable.Empty<(Guid Batch, string Key)>())
        {
            if (open.Batch == batch)
                _replacementsOpenElsewhere!.Remove(open);
        }

        KeepOpenAtBirth(open => open.Batch != batch || HasValueToLog(batch, open.Key));
    }

    /// <summary>
    /// The batches the row still names although they are over. It has to while it says up to where all but the named ones were settled
    /// (<see cref="State.LeafNodeState.SettledAtBirth"/>): an opening without a snapshot passes over what has no name, also what this leaf
    /// has taken in since (issue #7131). That opening finds the end in the log again. Not stored: a leaf that stops before its row is written has the names too.
    /// </summary>
    private HashSet<(Guid Batch, string Key)>? _endedSinceBirth;

    private IEnumerable<BatchOpenElsewhere> StillOpenSinceBirth() =>
        (state.State.BatchesOpenAtBirth ?? []).Where(named => !named.HasEnded && _endedSinceBirth?.Contains((named.Batch, named.Key)) != true);

    internal IEnumerable<string> KeysStillOpenSinceBirthForTest => StillOpenSinceBirth().Select(static open => open.Key);

    /// <summary>
    /// Drops the batches that are no longer open for a key from those that the leaf was born beside. One stays for longer: a change that has ended
    /// while a delete that was prepared after it is open. The logged value does not say when the change was prepared.
    /// </summary>
    private void KeepOpenAtBirth(Predicate<BatchOpenElsewhere> isOpen)
    {
        if (state.State.BatchesOpenAtBirth is null)
            return;
        var known = StillOpenSinceBirth().ToArray();
        var left = Array.FindAll(known, open => open.ChangedAt is { } changedAt && IsBelowOpenDelete(open.Batch, open.Key, changedAt)
            || (isOpen(open) && (open.ChangedAt is null || !IsTerminalWitnessed(open.Batch, open.Key) || HasValueToLog(open.Batch, open.Key))));
        if (left.Length == known.Length)
            return;
        if (state.State.SettledAtBirth is null)
            state.State.BatchesOpenAtBirth = left.Length > 0 ? left : null;
        else
            (_endedSinceBirth ??= []).UnionWith(Named(known).Except(Named(left)));
    }

    /// <summary>What the batch wrote to the key is here, or a later write or delete has taken its place: no read waits for it.</summary>
    private void NoteBatchSettledKey(Guid batch, string key)
    {
        if (HasUnstampedMarker(batch, key))
            RecordTerminalWitness(batch, key);
        ForgetBatchOpenElsewhere(batch, key);
    }

    private void ForgetBatchOpenElsewhere(Guid batch, string key)
    {
        if (_openElsewhere?.TryGetValue(key, out var batches) == true && batches.Remove(batch) && batches.Count == 0)
            _openElsewhere.Remove(key);
        _preparesOpenElsewhere?.Remove((batch, key));
        _replacementsOpenElsewhere?.Remove((batch, key));
    }

    private void ForgetCarriedPreparesOf(Guid batch)
    {
        if (_carriedPrepares is not { Count: > 0 } carried)
            return;
        foreach (var prepare in carried.Keys)
        {
            if (prepare.Batch == batch)
                carried.Remove(prepare);
        }
    }

    private CarriedPrepareRecord? CarriedPrepareOf(Guid batch, string key) =>
        _carriedPrepares?.TryGetValue((batch, key), out var at) == true ? at : null;

    private bool WasTakenInBefore(in LatticeMutation delete, Guid batch, string key) =>
        CarriedPrepareOf(batch, key) is { } at && delete.DeleteScope!.HadTakenIn(delete, at);
}
