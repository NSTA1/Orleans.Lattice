using Microsoft.Extensions.Logging;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// What an opening leaf reads above an append that is still open (issue #6979).
/// <para>
/// The log acknowledges each append on its own, but shows a reader only the offsets below
/// the oldest append still open or given up on. Replaying to that readable head alone, a
/// leaf that restarts behind a slow append opens without its own acknowledged writes above
/// it: it serves them as absent, lets a conditional write overwrite them, and brings
/// acknowledged deletes back. So the leaf also applies the settled records above the head.
/// </para>
/// <para>
/// <b>It reads past the gap and never moves past it.</b> No checkpoint, pin or division
/// position covers what is read here, because the open append can still land below it; the
/// next replay reads the same records again, as one reads a leaf's own live writes again.
/// The leaf waits for nothing, so an append whose outcome is never known cannot keep it shut.
/// </para>
/// <para>
/// <b>A delete or a conditional write reads first (issue #7097).</b> Such an append can be stored,
/// and its caller told so, after the leaf has opened. A read misses it until the leaf's next drive.
/// A delete that finds nothing would log nothing and be undone, and so would one whose stamp is
/// below that of a write from a silo with a faster clock. A conditional write would replace the
/// value, and so would a batch that judges its condition by the rows it reads here.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// Per partition, the highest offset that may still hold a record of this leaf and lay at
    /// or above the readable head when it opened, or -1. The append at it may be stored, and
    /// acknowledged to a caller of the previous activation, after this one has opened.
    /// </summary>
    private long[]? _readOwedAboveGap;

    /// <summary>Whether <paramref name="partition"/>'s checkpoint is still below a record the leaf may own above the head it opened at.</summary>
    private bool OwesReadAboveGap(int partition) =>
        _readOwedAboveGap is { } owed
        && partition < owed.Length
        && owed[partition] > GetCurrentCheckpointForPartition(partition);

    private bool OwesReadAboveGap()
    {
        for (var p = 0; p < (_readOwedAboveGap?.Length ?? 0); p++)
        {
            if (OwesReadAboveGap(p))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Whether the leaf still owes the log above a gap, having read each partition to <paramref name="readTo"/>.</summary>
    private bool OwesReadAboveGap(long[] readTo)
    {
        for (var p = 0; p < Math.Min(_readOwedAboveGap?.Length ?? 0, readTo.Length); p++)
        {
            if (_readOwedAboveGap![p] > Math.Max(readTo[p], GetCurrentCheckpointForPartition(p)))
                return true;
        }

        return false;
    }

    /// <summary>
    /// By key, the batches whose plain values the leaf has applied over another batch's change while it owes a read: when each was prepared, and when it
    /// ended. The end of the other can be the append that is still open, and be read after them (issue #7199).
    /// </summary>
    private Dictionary<string, List<(Guid Batch, HybridLogicalClock Prepared, HybridLogicalClock Ended)>>? _valuesAboveGap;

    /// <summary>
    /// For a batch that the registry says is committed, or whose end was delivered: it ended after whatever was being logged at the opening. If
    /// the gap closes and its end is not in the log either, the order of the prepares has to do.
    /// </summary>
    private static readonly HybridLogicalClock EndNotRead = new() { WallClockTicks = long.MaxValue };

    /// <summary>Call before a batch is committed here.</summary>
    private void NoteValuesAboveGap(Guid batch, HybridLogicalClock ended)
    {
        if (!OwesReadAboveGap() || _pendingTx?.TryGetValue(batch, out var prepared) != true)
            return;
        foreach (var (key, value) in prepared!)
        {
            if (value.IsTombstone || IsCrdtChange(batch, key) || _batchesByKey.Of(key) is not { Count: > 1 })
                continue;
            _valuesAboveGap ??= new(StringComparer.Ordinal);
            if (!_valuesAboveGap.TryGetValue(key, out var values))
                _valuesAboveGap[key] = values = [];
            values.Add((batch, value.Timestamp, ended));
        }
    }

    private bool HoldsChanges(Guid batch) => _pendingTxDeltas?.GetValueOrDefault(batch) is { Count: > 0 };

    /// <summary>Whether a value has landed that replaces a change of <paramref name="batch"/>, if that ended before it. Only the log can tell.</summary>
    private bool IsReplacedAboveGap(Guid batch) => ChangesBelowValuesAboveGap(batch, default).Count > 0;

    private List<string> ChangesBelowValuesAboveGap(Guid batch, HybridLogicalClock ended)
    {
        if (_valuesAboveGap is null || _pendingTxDeltas?.TryGetValue(batch, out var changes) != true || _pendingTx?.TryGetValue(batch, out var prepared) != true)
            return [];
        return [.. changes!.Keys.Where(key => prepared!.TryGetValue(key, out var change)
            && _valuesAboveGap.GetValueOrDefault(key)?.Exists(value => change.Timestamp < value.Prepared && ended < value.Ended) == true)];
    }

    /// <summary>
    /// Call before an <paramref name="end"/> that is read is applied. One that lay in the gap is read after those above it, so its place in the log
    /// no longer tells the order. The time does: a value that was prepared after a change, and ended after it, has replaced it.
    /// </summary>
    private void PlaceAmongValuesAboveGap(in LatticeMutation end)
    {
        if (end.Kind != MutationKind.TxCommit)
            return;
        var (batch, ended) = (end.TransactionId, end.Timestamp);
        NoteValuesAboveGap(batch, ended);
        if (_valuesAboveGap is null || !_replayBarrierSatisfied || ended == default)
            return;
        NoteEndOfValues(batch, ended);
        CancelChangesBelowValuesAboveGap(batch, ended);
    }

    private void CancelChangesBelowValuesAboveGap(Guid batch, HybridLogicalClock ended)
    {
        foreach (var key in ChangesBelowValuesAboveGap(batch, ended))
            CancelChange(batch, key);
    }

    /// <summary>The end of a <paramref name="batch"/> is read whose values are here already.</summary>
    private void NoteEndOfValues(Guid batch, HybridLogicalClock ended)
    {
        foreach (var values in _valuesAboveGap?.Values ?? Enumerable.Empty<List<(Guid Batch, HybridLogicalClock Prepared, HybridLogicalClock Ended)>>())
        {
            for (var i = 0; i < values.Count; i++)
            {
                if (values[i].Batch == batch)
                    values[i] = values[i] with { Ended = ended };
            }
        }
    }

    /// <summary>The gap has closed, and what is still open here has no end in the log. It comes after all that has one.</summary>
    private void ForgetValuesWithEnds()
    {
        foreach (var values in _valuesAboveGap?.Values ?? Enumerable.Empty<List<(Guid Batch, HybridLogicalClock Prepared, HybridLogicalClock Ended)>>())
            values.RemoveAll(static value => value.Ended != EndNotRead);
    }

    /// <summary>
    /// How long a call waits for the read that the leaf owes. Some of these calls hold the leaf's
    /// turn meanwhile, so once one has waited in vain the others are refused at once until that
    /// read has ended.
    /// </summary>
    internal TimeSpan OwedReadWait { get; set; } = TimeSpan.FromSeconds(2);

    /// <summary>The pause before the owed read looks again whether another drive of the leaf has ended.</summary>
    private static readonly TimeSpan OwedReadPause = TimeSpan.FromMilliseconds(20);

    /// <summary>The owed read under way, and the one that begins after it.</summary>
    private Task<bool>? _owedRead;
    private Task<bool>? _nextOwedRead;

    private bool _owedReadWaitSpent;

    /// <summary>
    /// The read above the gap was not made: the log shard could not say what it has stored, because it or its
    /// coordinator is of an earlier build, or a shard merge into this shard makes its last copy.
    /// </summary>
    private bool _owedReadIncomplete;

    /// <summary>
    /// Whether a shard merge into this shard has begun its last copy and has not changed the map yet. A key of
    /// the other shard then counts as this leaf's, but its copy may still be missing here. The read would apply
    /// an old delete of it first, and the leaf would refuse the copy.
    /// </summary>
    private bool IsMergedInto(ShardMap? map) =>
        map?.FoldNotes is { } notes && Array.Exists(notes, note => note.SurvivorShardIndex == LogsAsShard);

    /// <summary>
    /// Call before anything decides by what the leaf holds: a delete, a conditional write, or a batch's condition. If the leaf owes
    /// a read, this makes it, from after the call on: every write acknowledged before is then here.
    /// A complete leaf pays one null check.
    /// </summary>
    /// <exception cref="LatticeSaturatedException">The read did not end in time. Nothing was applied.</exception>
    private ValueTask ReadOwedBeforeDecidingAsync() =>
        OwesReadAboveGap() ? new ValueTask(AwaitOwedReadAsync()) : ValueTask.CompletedTask;

    private async Task AwaitOwedReadAsync()
    {
        if (_owedReadWaitSpent && (_owedRead ?? _nextOwedRead) is not null)
        {
            throw CreateOwedReadRefusal("an earlier request has waited for it in vain");
        }

        if (_nextOwedRead is not { IsCompleted: false })
        {
            _nextOwedRead = ReadOwedAfterAsync(_owedRead);
        }

        bool complete;
        try
        {
            complete = await _nextOwedRead.WaitAsync(OwedReadWait);
        }
        catch (TimeoutException)
        {
            _owedReadWaitSpent = true;
            throw CreateOwedReadRefusal($"it did not end within {OwedReadWait}");
        }

        if (!complete)
        {
            throw CreateOwedReadRefusal("it could not be made now");
        }
    }

    /// <summary>
    /// Makes the read once <paramref name="before"/> has ended, which may have looked at the log
    /// before the calls that wait here came. They share this one.
    /// </summary>
    private async Task<bool> ReadOwedAfterAsync(Task<bool>? before)
    {
        await Task.Yield();
        if (before is not null)
        {
            await before;
        }

        (_owedRead, _nextOwedRead) = (_nextOwedRead, null);
        try
        {
            _owedReadIncomplete = false;
            var deadline = Environment.TickCount64 + (long)OwedReadWait.TotalMilliseconds;
            while (OwesReadAboveGap())
            {
                var outcome = await DriveStarvedCheckpointAsync(
                    StarvationDriveOrigin.WalGcSweep, new ReplayReadCap(null) { ReadsAboveGap = true });
                if (outcome is LeafStarvationDriveOutcome.Lifted or LeafStarvationDriveOutcome.NoAdvance)
                {
                    return !_owedReadIncomplete;
                }

                if (outcome != LeafStarvationDriveOutcome.AlreadyDriving || Environment.TickCount64 >= deadline)
                {
                    return false;
                }

                await Task.Delay(OwedReadPause);
            }

            return true;
        }
        catch (Exception ex)
        {
            ResolveLogger()?.LogWarning(
                ex, "Leaf {LeafId} of tree {TreeId} could not read its log above an append that was open when it opened (issue #7097).", context.GrainId, MetricTreeId);
            return false;
        }
        finally
        {
            _owedRead = null;
            _owedReadWaitSpent = false;
        }
    }

    /// <summary>The read itself, for a test that needs it at a certain moment.</summary>
    internal Task ReadLogForADeleteForTestAsync() =>
        DriveStarvedCheckpointAsync(StarvationDriveOrigin.WalGcSweep, new ReplayReadCap(null) { ReadsAboveGap = true });

    /// <summary>It carries no <see cref="TimeoutException"/>: the shard root would repeat the call at once.</summary>
    private LatticeSaturatedException CreateOwedReadRefusal(string why) =>
        new(
            $"Leaf {context.GrainId} opened while an append to its log was still running, and must read its log again before a delete or a conditional write: {why}. " +
            "Refusing the request before it applied anything. Retry with backoff.",
            state.State.TreeId ?? string.Empty,
            LatticeSaturationSource.ReplayPermitAdmission)
        {
            NothingApplied = true,
        };

    private void NoteReadOwedAboveGap(int partition, int partitionCount, in WalSplitCut cut)
    {
        var high = Math.Max(cut.ForeignHigh, cut.UnstampedWatermark);
        var owed = cut.HighestStored is not null && high >= cut.Head ? high : -1;
        if (owed < 0 && _readOwedAboveGap is null)
        {
            return;
        }

        if (_readOwedAboveGap is not { } all || all.Length != partitionCount)
        {
            _readOwedAboveGap = all = new long[partitionCount];
            Array.Fill(all, -1);
        }

        all[partition] = owed;
    }

    /// <summary>
    /// The head of <paramref name="partition"/>, with its cut when an opening leaf asks: one
    /// call either way. Where the cut is not available, only the head is set.
    /// </summary>
    private async Task<WalSplitCut> ProbeReplayHeadAsync(string treeId, int partition, bool atActivation, CancellationToken cancellationToken)
    {
        var coordinator = grainFactory.GetGrain<ILeafReplayCoordinatorGrain>($"{treeId}/{partition}");
        if (atActivation && context.GrainId.TryGetGuidKey(out var leafId, out _))
        {
            var reader = _appendFence is { } fence && fence.TryGetCutReader(out var stamped)
                ? stamped with { Activation = Guid.Empty }
                : WalAppendStamp.ForLeaf(leafId, 0);
            try
            {
                var cut = await coordinator.GetReplayCutAsync(
                    reader, state.State.LowKeyInclusive, state.State.HighKeyExclusive, cancellationToken);
                if (cut != default)
                {
                    return cut;
                }
            }
            catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
            {
                // The coordinator runs on a silo of an earlier build.
            }
        }

        return new WalSplitCut(await coordinator.GetHeadOffsetAsync(cancellationToken), -1, -1);
    }

    /// <summary>
    /// Whether a replay under <paramref name="ownership"/> applies <paramref name="mutation"/>:
    /// the captured ownership, narrowed to the span the leaf declares now.
    /// </summary>
    private bool OwnsReplayedRecord(in LeafReplayOwnership ownership, in LatticeMutation mutation) =>
        ownership.ShouldApply(mutation)
        && (mutation.Kind is not (MutationKind.Set or MutationKind.Delete or MutationKind.Tombstone)
            || DeclaresKey(mutation.Key))
        && !ownership.IsDisjointRangeDelete(mutation);

    /// <summary>
    /// Applies the settled records this leaf owns from <paramref name="fromInclusive"/> to the
    /// cut's highest stored offset. Commits, aborts and range deletes join pass 2, as the
    /// replay's own do. Read page by page at the replay's width, under its memory pressure
    /// narrowing, read deadline and turn budget.
    /// </summary>
    /// <returns>
    /// Whether they were read to the end. Not if the log shard has moved to a silo of an earlier build, which does not know
    /// this read, since it named its highest stored offset. The leaf then still owes the read, as when it opens there.
    /// </returns>
    private async Task<bool> ReplaySettledAboveGapAsync(
        string treeId,
        int partition,
        long fromInclusive,
        WalSplitCut cut,
        LeafReplayOwnership ownership,
        List<DeferredTerminal> deferredTerminals,
        ResolvedLatticeOptions options,
        CancellationToken cancellationToken)
    {
        var through = cut.HighestStored.GetValueOrDefault(-1);
        var shard = grainFactory.GetGrain<IWalShardGrain>($"{treeId}/{partition}");
        var reader = new ReplaySliceReader(
            grainFactory.GetGrain<ILeafReplayCoordinatorGrain>($"{treeId}/{partition}"),
            MetricTreeId,
            partition,
            options.WalReplaySliceBudget,
            ownership.Filter,
            ReplayReaderId,
            ResolveDriveSliceReadDeadline(),
            ownership.StampedShard,
            StoragePressureRecorder.ForObservedWalPartition(context.ActivationServices, treeId, partition));
        var applied = 0;
        var sinceYield = 0;
        for (var next = fromInclusive; next <= through;)
        {
            var from = next;
            WalShardPage page;
            try
            {
                page = await ReadAgainPastDeadlineAsync(
                    () => reader.ReadSettledPageAsync(shard, from, through, onNarrowed: null, cancellationToken), cancellationToken);
            }
            catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
            {
                return false;
            }

            NoteReplayHolderProgress();
            NoteReplayBarrierProgress();
            foreach (var entry in page.Entries)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var mutation = WalRecordConverter.FromWalRecord(entry.Entry);
                if (OwnsReplayedRecord(ownership, mutation))
                {
                    applied++;
                    _replayEntriesAppliedThisActivation++;
                    mutation = ownership.OwnedPart(mutation);
                    if (mutation.Kind is MutationKind.TxCommit or MutationKind.TxAbort or MutationKind.DeleteRange)
                    {
                        deferredTerminals.Add(new DeferredTerminal(partition, entry.Sequence, mutation));
                    }
                    else
                    {
                        using (LatticeApplyOffsetContext.BeginScope(partition, entry.Sequence))
                        {
                            await ApplyReplayMutationAsync(mutation);
                        }

                        // Not the row's ledger, which would let the checkpoint pass it.
                        if (mutation.IsPrepared && _pendingTx?.ContainsKey(mutation.TransactionId) == true)
                        {
                            NotePrepareRecord(partition, entry.Sequence, mutation);
                        }
                    }
                }

                if (options.WalReplayMaxRecordsPerTurn > 0 && ++sinceYield >= options.WalReplayMaxRecordsPerTurn)
                {
                    sinceYield = 0;
                    await Task.Yield();
                }
            }

            if (page.NextSequence <= next)
            {
                throw new InvalidOperationException(
                    $"WAL partition {partition} of tree '{treeId}' returned a page that does not pass offset {next}.");
            }

            next = page.NextSequence;
        }

        if (applied > 0)
        {
            ResolveLogger()?.LogInformation(
                "Leaf {LeafId} of tree {TreeId} opened behind an append still open on WAL partition {Partition}: it applied {Applied} of its records stored between the readable head {Head} and offset {Stored}, and its checkpoint stays below the head (issue #6979).",
                context.GrainId,
                MetricTreeId,
                partition,
                applied,
                cut.Head,
                through);
        }

        return true;
    }

    /// <summary>
    /// Drives a partition the leaf owes a read above the head it opened at, once that head has
    /// moved (issue #6979). The stall check skips a partition with no row and no checkpoint,
    /// which is what a leaf holds when the late record is the first it owns there, and its fast
    /// tick makes no call; so while a read is owed, every tick probes that head.
    /// </summary>
    /// <returns>Whether a drive was dispatched.</returns>
    private async Task<bool> TryDriveReadOwedAboveGapAsync(CancellationToken cancellationToken)
    {
        if (state.State.TreeId is not { Length: > 0 } treeId
            || (await GetOptionsAsync()) is not { LeafSnapshotMaxCoverageLagSeconds: > 0 } options
            || QueuedReplayPermitWaiters > 0)
        {
            return false;
        }

        for (var p = 0; p < _readOwedAboveGap?.Length; p++)
        {
            if (!OwesReadAboveGap(p))
            {
                continue;
            }

            if (IsReplayCoordinatorWithdrawn())
            {
                return false;
            }

            long head;
            try
            {
                head = await grainFactory.GetGrain<ILeafReplayCoordinatorGrain>($"{treeId}/{p}").GetHeadOffsetAsync(cancellationToken);
            }
            catch (Exception ex)
            {
                ObserveReplayCoordinatorFault(ex);
                throw;
            }

            if (head - 1 > GetCurrentCheckpointForPartition(p))
            {
                ObserveDriverDecline(LatticeMetrics.DriverDeclineRecheckCheckpointStalled);
                await DispatchTimerDriveAsync(Math.Max(1, options.WalPartitions), OwedReadArm, cutFirst: true);
                return true;
            }
        }

        return false;
    }
}
