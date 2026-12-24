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
        if (CarriedPrepareRecord.Is(entry))
            NoteCarriedPrepare(entry.TransactionId, entry.Key, new(entry.ShardIndex, OverrideHoldPartitionOf(entry, Math.Max(1, _options?.WalPartitions ?? 1)), offset));
        else if (HoldsWhatItsOldLeafTookIn(entry.IsMerge))
            RaiseCarriedPreparesUpTo(OverrideHoldPartitionOf(entry, Math.Max(1, _options?.WalPartitions ?? 1)), offset);
    }

    /// <summary>
    /// Whether the record brought a CRDT value from another leaf. The changes of the batches
    /// settled there are in it, and their prepares lie below it in the same log partition.
    /// This leaf reads them too if it reads from before, and its deletes have to say that they came
    /// later. A batch still open there is named by its marker. A plain value needs none of this:
    /// the row itself keeps the older prepare out, and the deletes stay as small as they are.
    /// </summary>
    private bool HoldsWhatItsOldLeafTookIn(bool isMerge) => isMerge && IsCrdtTree;

    /// <summary>Notes a row that moved here and is read from the log.</summary>
    private void NoteMovedRowRead(in LatticeMutation row)
    {
        if (LatticeApplyOffsetContext.Current is { } offset && !IsOtherShards(row) && HoldsWhatItsOldLeafTookIn(row.IsMerge))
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
