namespace Orleans.Lattice.BPlusTree.Grains;

internal sealed partial class BPlusLeafGrain
{
    private ValueTask ApplyReplayMutationAsync(LatticeMutation mutation)
    {
        NoteReplayBarrierProgress();
        NoteEndRead(mutation);
        NoteEndOfWholeValues(mutation);
        if (mutation.Kind == MutationKind.TxCommit)
            EndWhatIsOtherShards(mutation.TransactionId);
        CancelChangesReplacedAfterEnd(mutation);
        if (mutation.Kind == MutationKind.TxCommit)
        {
            CancelChangesUnderToldReplacements(mutation.TransactionId);
            NoteEndWithoutWitness(mutation.TransactionId, mutation.Timestamp);
            // Nothing more comes of the batch, so no read has to wait for what the copies read so far have named.
            if (mutation.EndsAllKeys)
                ClearSagaShadow(mutation.TransactionId);
            return new ValueTask(ApplyReplayTxCommitAsync(mutation.TransactionId, mutation.Timestamp));
        }

        ((ILeafProjection)this).Apply(mutation);
        NoteBatchesNamedByCopy(mutation);
        return ValueTask.CompletedTask;
    }

    private async Task ApplyReplayTxCommitAsync(
        Guid transactionId, HybridLogicalClock terminalTimestamp)
    {
        await CancelChangesBeforeDecidedDeletesAsync(transactionId);
        HashSet<string>? forwarded = null;
        while (true)
        {
            // A running leaf commits here too: what an opening leaf hands on, and what it reads
            // while it serves. Nothing may come between this wait and the commit (issue #7006).
            await AwaitDeletesUnderCommitAsync(transactionId, committedValues: null);
            if (!MayStoreElsewhere || _pendingTx?.TryGetValue(transactionId, out var bucket) != true)
                break;

            Dictionary<GrainId, List<PendingMutationSnapshot>>? targets = null;
            foreach (var (key, value) in bucket!)
            {
                if (forwarded?.Contains(key) == true || (DeclaresKey(key) && !HandsOnDuringDivision(key)))
                    continue;
                if (!TryResolveStoreTarget(key, out var target, out var reason))
                    throw new InvalidOperationException(
                        $"Cannot route a prepared replay commit outside this leaf's span ({reason}).");

                targets ??= [];
                if (!targets.TryGetValue(target, out var mutations))
                    targets[target] = mutations = [];
                mutations.Add(CaptureReplayPrepare(transactionId, key, value));
            }

            if (targets is null)
                break;

            // Keep the source bucket and its checkpoint clamp until every
            // destination has durably accepted its typed prepares and commit.
            //
            // A destination's first await is its replay barrier, so a cold one
            // needs a replay permit to answer; a replay holding one returns it
            // for the delivery (issue #5775). An activation replay is still inside
            // its barrier, so the leaf serves nothing meanwhile; a starvation drive
            // runs on a live leaf whose barrier is already open, so it keeps serving
            // exactly what it served before the permit went out.
            var suspended = SuspendReplayPermit();
            try
            {
                foreach (var (owner, neighbour, mutations) in await FindOwnersAsync(targets))
                {
                    await HandOnReplayCommitAsync(owner, neighbour, transactionId, mutations, terminalTimestamp);
                    forwarded ??= new HashSet<string>(StringComparer.Ordinal);
                    foreach (var mutation in mutations)
                        forwarded.Add(mutation.Key);
                }
            }
            finally
            {
                if (suspended is not null)
                    await ResumeReplayPermitAsync(suspended);
            }
            // Another split may have narrowed the donor during delivery.
        }

        ApplyReplayTxCommitLocally(transactionId, forwarded);
        AdvanceProjectionClock(terminalTimestamp);
        await LogRowsLeftByCommitsAsync();
    }

    /// <summary>
    /// Gives the batch to <paramref name="owner"/>. A division of this leaf has moved the keys to <paramref name="neighbour"/>,
    /// and the log notes them under that one.
    /// </summary>
    private Task HandOnReplayCommitAsync(
        GrainId owner, GrainId neighbour, Guid transactionId, List<PendingMutationSnapshot> mutations, HybridLogicalClock terminalTimestamp)
    {
        var destination = grainFactory.GetGrain<IBPlusLeafGrain>(owner);
        return WalFenceSeamRetry.RunAsync(
            () => WalForwardChain.ForwardAsync(
                WalForwardChain.KeyOf(context.GrainId),
                WalForwardChain.KeyOf(neighbour),
                () => destination.ApplyPreparedReplayCommitAsync(transactionId, mutations, terminalTimestamp)),
            WalFenceSeamRetry.CallerLeaf,
            state.State.TreeId);
    }

    /// <summary>
    /// Hands on, as they came, what other leaves own, and returns what is left for this one (issue #7162). Only the owner of a
    /// key logs its prepare: it alone knows whether the batch has ended for the key. Logged on the way, the prepare would
    /// stand once more behind a delete that has removed the change since, and the owner would read it there when it opens
    /// and add the change again. The leaf that began this keeps the batch until all have answered, so if one stops on the way
    /// it is sent again.
    /// </summary>
    private async Task<List<PendingMutationSnapshot>> HandOnToOwnersAsync(
        Guid transactionId, List<PendingMutationSnapshot> mutations, HybridLogicalClock terminalTimestamp)
    {
        // A division can take more of them meanwhile.
        while (true)
        {
            List<PendingMutationSnapshot> own = [];
            Dictionary<GrainId, List<PendingMutationSnapshot>>? others = null;
            foreach (var mutation in mutations)
            {
                if (!MayStoreElsewhere || (DeclaresKey(mutation.Key) && !HandsOnDuringDivision(mutation.Key))
                    || !TryResolveStoreTarget(mutation.Key, out var target, out _))
                {
                    own.Add(mutation);
                    continue;
                }

                others ??= [];
                if (!others.TryGetValue(target, out var theirs))
                    others[target] = theirs = [];
                theirs.Add(mutation);
            }

            if (others is null)
                return own;
            foreach (var (owner, neighbour, theirs) in await FindOwnersAsync(others))
                await HandOnReplayCommitAsync(owner, neighbour, transactionId, theirs, terminalTimestamp);
            mutations = own;
        }
    }

    /// <summary>
    /// Whether the batch has ended for this key long ago and the change was deleted since. The list of ended batches forgets one
    /// once the registry has, and an old leaf can open later than that. A batch that is still open for the key is named here.
    /// </summary>
    private async ValueTask<bool> WasEndedAndDeletedLongAgoAsync(Guid transactionId, PendingMutationSnapshot mutation)
    {
        return WasDeletedSince() && !IsOpenHere() && await ResolvePendingStatusForTerminalAsync(transactionId) != TxStatus.Committed
            && WasDeletedSince() && !IsOpenHere();

        bool WasDeletedSince() =>
            (Cache.TryPeekRow(mutation.Key, out var row, out _) && row.IsTombstone && row.Timestamp > mutation.Timestamp)
            || NotedDeleteUnder(mutation.Key) > mutation.Timestamp;
        bool IsOpenHere() =>
            _pendingTx?.GetValueOrDefault(transactionId)?.ContainsKey(mutation.Key) == true || AwaitsValueOfOpenBatch(transactionId, mutation.Key);
    }

    /// <summary>
    /// Whether a value read from the log goes to the new leaf of a division in flight, since this leaf has no row of
    /// the key any more. Not while this leaf opens, unless it already divides on. All rows of its range come back with
    /// what it reads, and one that was never copied exists nowhere else. The new leaf was told at its birth which batches
    /// had ended, before any row came, and would pass such a value over. And a range delete further on in the log has to
    /// find the row.
    /// </summary>
    private bool HandsOnDuringDivision(string key) =>
        (_replayBarrierSatisfied || !_replayBarrierArmed || _rowsMayBeAway) && HasLeftDuringDivision(key, out _);

    /// <summary>
    /// A division may have moved rows, or sent late values, to the new leaf, and the stored row still says that this leaf has the whole
    /// range. The new leaf has logged each row, so an opening reads it back, unless its snapshot claims that record: this
    /// leaf can have read it just before it dropped the row. It would then store what follows in the log as the whole value,
    /// and a read would find that here although the new leaf has more. So no snapshot is taken from before the first row
    /// leaves until the narrower range is stored. An opening has every row that it has read, so it may store how far it has come.
    /// </summary>
    private bool _rowsMayBeAway;

    /// <summary>A snapshot was refused for that reason, and none has been taken since.</summary>
    private bool _snapshotOwed;

    /// <summary>Call once the leaf has opened. If its division is not over it takes calls beside it from now on.</summary>
    private void NoteOpenedWhileDividing() => _rowsMayBeAway |= HasInterruptedSplit && LastDivisionSibling is not null;

    /// <summary>
    /// The newest delete or plain value that the open change of <paramref name="key"/> will stand on when its batch ends: what its prepare names, or what this leaf's row is or stands on. A change
    /// that was removed is not handed on as one (<see cref="AsHandedOn"/>). Not in a tree that may be replicated: a plain value there, which only v10.6.0 writes, is joined with the counter and does not
    /// replace it, so it still has to come.
    /// </summary>
    private HybridLogicalClock? DeleteUnderChange(Guid batch, string key)
    {
        if (MayBeReplicated)
            return null;
        var (named, here) = (DeleteNamedBy(batch, key).GetValueOrDefault(), RemovedHere(key).GetValueOrDefault());
        var newest = named > here ? named : here;
        return newest == default ? null : newest;
    }

    private PendingMutationSnapshot CaptureReplayPrepare(
        Guid transactionId, string key, Primitives.LwwValue<byte[]> value)
    {
        value = AsHandedOn(transactionId, key, value);
        // The end is handed on without its mark. So a change that counts as a whole value goes as one.
        var delta = _pendingTxDeltas is not null && _endsOfWholeValues?.Contains(transactionId) != true
            && _pendingTxDeltas.TryGetValue(transactionId, out var deltas)
            && deltas.TryGetValue(key, out var item) ? item : default;
        var batch = _pendingTxBatches is not null
            && _pendingTxBatches.TryGetValue(transactionId, out var batches)
            && batches.TryGetValue(key, out var membership) ? membership : default;
        return new PendingMutationSnapshot
        {
            TransactionId = transactionId,
            Key = key,
            Value = value.IsTombstone ? null : value.Value,
            Timestamp = value.Timestamp,
            IsTombstone = value.IsTombstone,
            ExpiresAtTicks = value.ExpiresAtTicks,
            OriginClusterId = value.OriginClusterId,
            VectorClock = MayNameInRows ? RowNotes.WithKind(value.VectorClock, delta.Mode) : value.VectorClock,
            Delta = delta.Delta,
            Mode = delta.Mode,
            AtomicBatchSize = batch.Size,
            AtomicBatchIndex = batch.Index,
            StampIsOriginal = IsPrepareStampOriginal(transactionId, key),
            ValueOrder = SaidOrderOf(transactionId, key),
            MadeOnDelete = delta.Delta is null ? null : DeleteUnderChange(transactionId, key),
        };
    }

    /// <inheritdoc />
    public async Task ApplyPreparedReplayCommitAsync(
        Guid transactionId,
        List<PendingMutationSnapshot> preparedMutations,
        HybridLogicalClock terminalTimestamp,
        int remainingForwards = 64)
    {
        await AwaitReplayBarrierAsync();
        EnsureInternalOrigin(LatticeOperation.Write);
        ArgumentNullException.ThrowIfNull(preparedMutations);
        ArgumentOutOfRangeException.ThrowIfNegative(remainingForwards);
        if (transactionId == Guid.Empty)
            throw new ArgumentException("A replay commit requires a transaction id.", nameof(transactionId));
        if (preparedMutations.Any(mutation => mutation.TransactionId != transactionId))
            throw new ArgumentException("Every prepare must belong to the replayed transaction.", nameof(preparedMutations));
        await EnsureTerminalWitnessHydratedAsync();
        HashSet<string>? overLongAgo = null;
        foreach (var mutation in preparedMutations)
        {
            if (DeclaresKey(mutation.Key) && !IsOverForGood(transactionId, mutation.Key) && await WasEndedAndDeletedLongAgoAsync(transactionId, mutation))
                (overLongAgo ??= new(StringComparer.Ordinal)).Add(mutation.Key);
        }

        if (overLongAgo is not null)
            preparedMutations = preparedMutations.FindAll(mutation => !overLongAgo.Contains(mutation.Key));
        preparedMutations = await HandOnToOwnersAsync(transactionId, preparedMutations, terminalTimestamp);

        // Issue #5706 (review S1 of #5702): the prepared records below are data-keyed
        // and applied after their append, so a narrow or a division must wait for
        // them as for any write. This path never divides the leaf.
        using var _mutationScope = EnterMutationScope();

        var records = new List<WalRecord>(preparedMutations.Count + 1);
        var isPassedOver = false;
        foreach (var mutation in preparedMutations)
        {
            if (IsOverForGood(transactionId, mutation.Key))
                continue;
            // The row is newer. If it holds what was changed beside the value, that comes under it. If not, the batch is over for this key, and that is noted: the leaf before can
            // hand it on once more when it opens, and then as a change that counts, although it was replaced (issue #7131).
            if (mutation.StampIsOriginal && mutation.Mode == LatticeMergeMode.LwwRegister
                && IsRowAtOrAboveOriginalStamp(mutation.Key, mutation.Timestamp) && !ChangesNewerRow(transactionId, mutation.Key))
            {
                // The row can stand here by what this leaf was told, and not be in the log. A key that is passed over logs nothing, and an earlier snapshot names the batch as open.
                var isToldOpen = TryGetShadowedSagas(mutation.Key, out var open) && open.Contains(transactionId);
                // The older changes that it has replaced go with it. A value says so itself: this leaf can have forgotten it, as its row is newer. A delete can stand for a change that was removed.
                if ((mutation is { IsTombstone: false, ValueOrder: BatchValueOrder.ByPrepares } ? mutation.Timestamp : RemovalElsewhereAt(transactionId, mutation.Key)) is { } at)
                    CancelOlderChanges(mutation.Key, Primitives.LwwValue<byte[]>.Tombstone(at), isOtherShards: false);
                SettleElsewhere(transactionId, mutation.Key);
                if (isToldOpen)
                    TellRowAgain(mutation.Key);
                isPassedOver = true;
                continue;
            }

            records.Add(new WalRecord
            {
                TreeId = state.State.TreeId ?? string.Empty,
                ShardIndex = state.State.ShardIndex ?? 0,
                Op = mutation.IsTombstone ? MutationKind.Delete : MutationKind.Set,
                Key = mutation.Key,
                Value = mutation.Value,
                Timestamp = mutation.Timestamp,
                IsTombstone = mutation.IsTombstone,
                ExpiresAtTicks = mutation.ExpiresAtTicks,
                OriginClusterId = mutation.OriginClusterId,
                VectorClock = mutation.VectorClock,
                TransactionId = transactionId,
                IsPrepared = true,
                Delta = mutation.Delta,
                Mode = IsCrdtTree ? mutation.Mode : LatticeMergeMode.LwwRegister,
                StagedAs = IsCrdtTree || mutation.Mode == LatticeMergeMode.LwwRegister ? null : mutation.Mode,
                AtomicBatchSize = mutation.AtomicBatchSize,
                AtomicBatchIndex = mutation.AtomicBatchIndex,
                PrepareStampOriginal = mutation.StampIsOriginal,
                ValueOrder = mutation.ValueOrder,
                IsMigrated = mutation.StampIsOriginal,
            });
        }

        if (isPassedOver)
        {
            await LogRowsLeftByCommitsAsync();
            await FlushTerminalWitnessAsync();
        }

        if (records.Count == 0)
        {
            // Each key has the value already or something newer. A marker left behind would refuse every read of it.
            ClearSagaShadow(transactionId, preparedMutations.Select(static mutation => mutation.Key));
            return;
        }

        // The old leaf has made whole values of the changes. This one can have read their prepares itself, and would add them.
        var takesWholeValues = HoldsWholeValuesOnly && preparedMutations.TrueForAll(static mutation => mutation.Delta is null);
        records.Add(new WalRecord
        {
            TreeId = state.State.TreeId ?? string.Empty,
            ShardIndex = state.State.ShardIndex ?? 0,
            TakesWholeValues = takesWholeValues,
            Op = MutationKind.TxCommit,
            Key = (state.State.ShardIndex ?? 0).ToString(System.Globalization.CultureInfo.InvariantCulture),
            TransactionId = transactionId,
            Timestamp = terminalTimestamp,
        });
        var writer = ResolveCommitLogWriter();
        IReadOnlyList<long>? replayedOffsets = null;
        // A delete that comes now has to name them as open: one that is logged after them can be
        // taken in before, and the delete then records an offset above theirs (issue #7006).
        using var beingLogged = BeginLoggingPrepare(
            transactionId, null, [.. preparedMutations.Select(static mutation => new KeyValuePair<string, byte[]>(mutation.Key, []))]);
        if (writer is not null)
            replayedOffsets = await writer.AppendManyAsync(records);
        // Now, since a delete that comes while the values are handed on again has to find them.
        for (var i = 0; replayedOffsets?.Count == records.Count && i < records.Count; i++)
            NoteCarriedPrepare(records[i], replayedOffsets[i]);

        // The WAL append may have overlapped another split. Bucket the exact
        // typed prepares, then re-route before draining, just as on the donor.
        foreach (var record in records)
        {
            if (!record.IsPrepared || IsOverForGood(transactionId, record.Key))
                continue;
            ((ILeafProjection)this).Apply(WalRecordConverter.FromWalRecord(record));
        }
        beingLogged.Dispose();
        if (takesWholeValues)
            NoteEndAheadOfTheLog(transactionId);
        await ApplyReplayTxCommitAsync(transactionId, terminalTimestamp);
        var visibleStamp = HybridLogicalClock.Zero;
        foreach (var record in records)
            if (record.IsPrepared && DeclaresKey(record.Key)
                && Cache.TryGetRow(record.Key, out var row) && row.Timestamp > visibleStamp)
                visibleStamp = row.Timestamp;
        PublishVersionAdvance(visibleStamp);
        ClearSagaShadow(transactionId, preparedMutations.Select(static mutation => mutation.Key));
        // The re-appended records are applied (issue #5572).
        if (replayedOffsets is not null)
        {
            MarkLiveAppendApplied(records, replayedOffsets);
        }
        await PublishDigestUpwardInlineAsync();
    }
}
