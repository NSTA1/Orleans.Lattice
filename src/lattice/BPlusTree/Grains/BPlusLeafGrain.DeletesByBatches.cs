using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A batch deletes a key that another batch changes as a CRDT (issue #7162). The ends of the two reach the leaf in any
/// order, and an opening reads them in another. A change is added to what the row holds then, so on top of the delete it
/// brought the key back, and a delete that came after it found a row with a newer stamp and did nothing.
/// <para>
/// So the prepares decide: a change that was prepared before the delete is deleted with the key, as a plain value is that
/// has the older stamp. A change that begins once the delete is confirmed comes after it.
/// </para>
/// </summary>
/// <remarks>
/// If a change is prepared or made between a batch delete's prepare and its decision, and lands first, the row holds amounts from before
/// and after the delete: see <see cref="OpenBatchesOver"/>.
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// The rows that an open batch's delete removes although they have a newer stamp: a change that was prepared before that
    /// delete has ended first.
    /// </summary>
    private Dictionary<string, RowBelowOpenDelete>? _rowsBelowOpenDeletes;

    /// <summary>
    /// Call before a CRDT change of <paramref name="key"/> gets its stamp. If a batch deletes the key and is decided, its
    /// end is applied first: the caller of that batch may have had its answer, and this change must not be added to what
    /// the batch has deleted. Asks only if such a batch is open here.
    /// </summary>
    private ValueTask ApplyDecidedDeletesBeforeAsync(string key) =>
        IsReplacedByOpenBatch(key) || _rowsRaisedByOpening?.ContainsKey(key) == true ? new(ActBeforeChangeAsync(key)) : ValueTask.CompletedTask;

    /// <summary>Whether <see cref="ApplyDecidedDeletesBeforeAsync"/> can have anything to do for any key: ask this once before a list of changes.</summary>
    private bool MayHaveToActBeforeChange => KnowsOpenBatches || _rowsRaisedByOpening is { Count: > 0 };

    private async Task ActBeforeChangeAsync(string key)
    {
        if (IsReplacedByOpenBatch(key))
            await ApplyDecidedDeletesAsync(key);
        await LogRaisedRowAsync(key);
    }

    private async Task ApplyDecidedDeletesAsync(string key)
    {
        await ApplyDecidedBatchesAsync(key, endExclusive: null);
        if (_preparesOpenElsewhere is { Count: > 0 })
            await ApplyDecidedDeletesOfElsewhereAsync(key);
    }

    /// <summary>The same for a change that a batch stages.</summary>
    private ValueTask ApplyDecidedDeletesBeforeStagingAsync(string key) =>
        LatticeAtomicBatchContext.ChangeOf(key) is null || LatticeAtomicBatchContext.Deletes(key) ? ValueTask.CompletedTask : ApplyDecidedDeletesBeforeAsync(key);

    /// <summary>
    /// Call before a plain write of <paramref name="key"/> gets its stamp (issue #7094). It replaces what is confirmed, and a
    /// change is confirmed once its batch is decided. If the end came after the write, the change would be added to it. One that
    /// is not decided yet is, once its end comes. Asks only if a batch changes the key and is open here.
    /// For the plain value that a batch prepares see <see cref="ApplyDecidedChangesBeforeStagingAsync"/>.
    /// </summary>
    private ValueTask ApplyDecidedChangesBeforeAsync(string key) =>
        ChangingBatches(null, key) is { } batches ? new(ApplyDecidedChangesAsync(batches)) : ValueTask.CompletedTask;

    /// <summary>The same for all of <paramref name="entries"/>. Asks once for each batch.</summary>
    private ValueTask ApplyDecidedChangesBeforeAsync(List<KeyValuePair<string, byte[]>> entries)
    {
        Dictionary<Guid, string>? batches = null;
        if (_pendingTxDeltas is { Count: > 0 } && !LatticePreparedContext.Current)
        {
            foreach (var (key, _) in entries)
                batches = ChangingBatches(batches, key);
        }

        return batches is null ? ValueTask.CompletedTask : new(ApplyDecidedChangesAsync(batches));
    }

    /// <summary>Adds the open batches that change <paramref name="key"/> as a CRDT.</summary>
    private Dictionary<Guid, string>? ChangingBatches(Dictionary<Guid, string>? batches, string key)
    {
        foreach (var batch in _batchesByKey.Of(key) ?? [])
        {
            if (IsCrdtChange(batch, key))
                (batches ??= [])[batch] = key;
        }

        return batches;
    }

    private async Task ApplyDecidedChangesAsync(Dictionary<Guid, string> batches)
    {
        var statuses = await StatusesBeforeWriteAsync(batches.Keys, batches.Values.First());
        foreach (var batch in batches.Keys)
        {
            if (statuses.GetValueOrDefault(batch) == TxStatus.Committed)
                await ApplyAheadOfItsEndAsync(batch);
        }
    }

    /// <summary>
    /// The CRDT changes of decided batches that this leaf has applied, and whose end has not come yet. The log does not say so either.
    /// At most <see cref="MaxBatchesAheadOfTheirEnd"/> batches: one that is forgotten can count once more on top of a batch's plain value.
    /// </summary>
    private Dictionary<Guid, HashSet<string>>? _changesAheadOfTheirEnd;

    /// <summary>
    /// Whether a prepare may replace such a change at all. Decided without an allocation: nearly none does. Never where the tree
    /// is replicated (<see cref="ReplicatesToOthers"/>), nor where the value goes by the prepares: it removes the change whenever that is read.
    /// </summary>
    private bool MayReplaceDecidedChange =>
        (_pendingTxDeltas is { Count: > 0 } || _changesAheadOfTheirEnd is { Count: > 0 }) && !ReplicatesToOthers
        && BatchValueOrders.Of(null, DeclaredMergeMode()) != BatchValueOrder.ByPrepares;

    internal const int MaxBatchesAheadOfTheirEnd = 1_000;

    /// <summary>Applies a batch because the registry says that it is committed.</summary>
    /// <param name="batch">The batch.</param>
    /// <param name="asReplay">As an opening applies the ends it reads.</param>
    private async Task ApplyAheadOfItsEndAsync(Guid batch, bool asReplay = false)
    {
        HashSet<string> changed = [.. _pendingTxDeltas?.GetValueOrDefault(batch)?.Keys ?? Enumerable.Empty<string>()];
        NoteEndAheadOfTheLog(batch);
        await (asReplay ? ApplyReplayTxCommitAsync(batch, state.State.Clock) : ApplyTxTerminalAsync(batch, committed: true, NoValues));
        if (changed.Count == 0)
            return;
        if (_changesAheadOfTheirEnd is { Count: >= MaxBatchesAheadOfTheirEnd } ahead)
            ahead.Clear();
        (_changesAheadOfTheirEnd ??= [])[batch] = changed;
    }

    /// <summary>
    /// The same before a batch prepares <paramref name="entries"/>, for the plain values among them. Their prepare does not say what they
    /// replace, and the end of a batch that was decided before can come after theirs. So each row that has such a batch's change is
    /// logged first, as it is, with the batch's name: an opening then knows that the change was in there, and does not add it to the
    /// value. If that fails, nothing is prepared.
    /// </summary>
    private async ValueTask ApplyDecidedChangesBeforeStagingAsync(List<KeyValuePair<string, byte[]>> entries)
    {
        HashSet<string> plain = new(entries.Select(static entry => entry.Key).Where(static key =>
            LatticeAtomicBatchContext.ChangeOf(key) is null && !LatticeAtomicBatchContext.Deletes(key)), StringComparer.Ordinal);
        if (plain.Aggregate((Dictionary<Guid, string>?)null, ChangingBatches) is { } open)
            await ApplyDecidedChangesAsync(open);

        var told = (_changesAheadOfTheirEnd ?? []).SelectMany(ahead => ahead.Value.Where(plain.Contains).Select(key => (Batch: ahead.Key, Key: key))).ToArray();
        // Those that an earlier call could not log are taken anew: the rows may have changed.
        _rowsToTell?.RemoveAll(row => row.IsBackstop && told.Contains((row.TransactionId, row.Key)));
        foreach (var (batch, key) in told)
        {
            // A row that has been replaced since says itself that the change is gone. One in doubt may hold it in the wrong place; the leaf opens again
            // once it has read the end, and that tells.
            if (DeclaresKey(key) && Cache.TryGetRow(key, out var row) && !row.IsTombstone && !HasReplacedWhatIsOlder(key, row) && !IsRowInDoubt(key))
                (_rowsToTell ??= []).Add(RowLeftByCommit(key, row, Cache.GetMergeMode(key) ?? ResolveMergeMode(), DeleteToNameHere(key, row)) with { TransactionId = batch, IsBackstop = true });
        }

        await LogRowsLeftByCommitsAsync();
        foreach (var (batch, key) in told)
        {
            if (_changesAheadOfTheirEnd!.TryGetValue(batch, out var left) && left.Remove(key) && left.Count == 0)
                _changesAheadOfTheirEnd.Remove(batch);
        }
    }

    /// <summary>Whether an open batch deletes the key or writes it as a plain value. Either replaces what the row holds.</summary>
    private bool IsReplacedByOpenBatch(string key) => KnowsOpenBatches && (OpenDeletesOf(key).Any() || OpenValuesOf(key).Any());

    /// <summary>
    /// The plain values that open batches write to <paramref name="key"/> (issue #7175). Only marked prepares: the others get
    /// their stamp when the batch ends. A change that was prepared before such a value and ends after it still counts.
    /// One that a later delete has removed is none: its batch may have ended before that, and an opening reads the end last.
    /// </summary>
    private IEnumerable<LwwValue<byte[]>> OpenValuesOf(string key)
    {
        foreach (var batch in _batchesByKey.Of(key) ?? [])
        {
            if (_pendingTx!.GetValueOrDefault(batch)?.TryGetValue(key, out var value) == true && !value.IsTombstone && !IsCrdtChange(batch, key) && IsPrepareStampOriginal(batch, key)
                && !IsBelowDeleteInRow(key, value.Timestamp))
                yield return value;
        }

        // Prepared on the leaf the key came from. That leaf gives the stamp of values and deletes only, and says which are deletes.
        foreach (var (batch, at) in _shadowMarkerStamps?.GetValueOrDefault(key) ?? [])
        {
            if (_preparesOpenElsewhere?.ContainsKey((batch, key)) != true && _pendingTx?.GetValueOrDefault(batch)?.ContainsKey(key) != true && !IsBelowDeleteInRow(key, at))
                yield return new() { Timestamp = at };
        }
    }

    /// <summary>
    /// A batch ends whose plain <paramref name="value"/> of <paramref name="key"/> was prepared after all that the row holds,
    /// although the row has a newer stamp: a change that was prepared before it has ended first. The value goes above it. Its
    /// prepare has the older stamp, so the row is logged once more, for this cluster's leaves only.
    /// </summary>
    private void StoreAboveWhatCameBefore(Guid batch, string key, in LwwValue<byte[]> value, ChangesBeside? beside)
    {
        if ((beside is null && !GoesAboveRow(key, value)) || !Cache.TryPeekRow(key, out var row, out _) || row.IsTombstone)
            return;

        RaiseValue(batch, key, value, value.Timestamp, row, beside);
    }

    /// <summary>
    /// A batch's value or delete goes above what had ended before it, and is stored under a newer stamp, here and in the log: an opening and a backup would add the two up otherwise. But a copy that is still to come
    /// says that it stands on the value or delete as it was prepared, and would be taken for older. What a caller has added at the source would be lost (issue #7131). So the true stamp is noted with it: when it was prepared, or when what the row
    /// stood on before was written, if that is later. Call before the row is stored, and <see cref="NoteTrueStamp"/> after.
    /// </summary>
    private HybridLogicalClock TrueStampOf(string key, HybridLogicalClock prepared)
    {
        var at = ReplacedAt(key, prepared);
        return NotedDeleteUnder(key) is { } under && ReplacedAt(key, under) is var before && before > at ? before : at;
    }

    private void NoteTrueStamp(Guid batch, string key, HybridLogicalClock raised, HybridLogicalClock at)
    {
        if (batch != default && !MayBeReplicated)
            NoteReplacedAt(key, raised, at);
    }

    /// <summary>What a row stands on that a batch's end has raised, and its true stamp. The same of the copy under the row, if that was raised with it.</summary>
    private readonly record struct RaisedUnder(HybridLogicalClock Raised, HybridLogicalClock True, HybridLogicalClock? Copy, HybridLogicalClock TrueCopy);

    /// <summary>
    /// Call when a copy comes that says what it stands on, before it is compared with the row: what the row stands on counts with its true stamp then (<see cref="NoteTrueStamp"/>). That of an older build says nothing, and is compared with
    /// the newer stamp. So is one that names a batch as open that is over here: it was read before the end. If this returns something, <see cref="CountByRaisedStamp"/> has to be called in the same turn: another call would take the row for older
    /// than it is, and if the copy cannot be logged it comes again and has to find the stamp.
    /// </summary>
    private RaisedUnder? CompareByTrueStamp(string key, in LwwValue<byte[]> row, in SplitTransferScope.Notes notes)
    {
        if (MayBeReplicated || row.IsTombstone || NotedDeleteUnder(key) is not { } raised || ReplacedAt(key, raised) is var at && at >= raised
            || (notes.OpenReplacements?.GetValueOrDefault(key) is { } open && Array.Exists(open, one => !IsOpenHere(one) || IsTerminalWitnessed(one.Batch, one.Key))))
            return null;
        RaisedUnder under = new(raised, at, _copiesUnderRows?.TryGetValue(key, out var copy) == true && copy >= raised ? copy : null, at);
        CountByTrueStamp(key, under);
        return under;
    }

    private void CountByTrueStamp(string key, in RaisedUnder under)
    {
        _deletesUnderRows![key] = under.True;
        if (under.Copy is not null)
            _copiesUnderRows![key] = under.TrueCopy;
    }

    /// <summary>
    /// Takes <see cref="CountByTrueStamp"/> back, and returns what stood there then, to be counted by once the copy is logged. Nothing if the row has come to stand on something newer, or is deleted and stands on nothing: that stays.
    /// </summary>
    private RaisedUnder? CountByRaisedStamp(string key, in RaisedUnder under)
    {
        if (_deletesUnderRows?.TryGetValue(key, out var held) != true || held >= under.Raised)
            return null;
        _deletesUnderRows[key] = under.Raised;
        if (under.Copy is not { } copy || _copiesUnderRows?.TryGetValue(key, out var heldCopy) != true || heldCopy >= copy)
            return under with { True = held, Copy = null };
        _copiesUnderRows[key] = copy;
        return under with { True = held, TrueCopy = heldCopy };
    }

    /// <summary>
    /// A batch ends that was prepared, <paramref name="at"/>, before the plain value under the row. An older change has ended after that and lies on it.
    /// It goes, and the value stands again, with what was changed beside the batch.
    /// </summary>
    private void TakeOlderChangesOut(string key, HybridLogicalClock at, ChangesBeside beside)
    {
        if (!Cache.TryPeekRow(key, out var row, out _) || row.IsTombstone || beside.LaterUnder is not { } laterUnder)
            return;
        // What is known of it does not say that it came here in a copy. Without that mark a move takes it for written here, and passes over all that a caller still does at the source (issue #7131).
        var under = laterUnder with { IsMigrated = row.IsMigrated };
        if (under.IsTombstone)
            // Nor is a delete, and it spared what was open then. What the batch itself removes is cancelled when it ends.
            RaiseDelete(beside.Batch, key, under, at, row, beside);
        else
            // The value is not this batch's, so its record does not name it.
            RaiseValue(Guid.Empty, key, under, at, row, beside);
    }

    private void RaiseValue(Guid writtenBy, string key, in LwwValue<byte[]> value, HybridLogicalClock preparedAt, in LwwValue<byte[]> row, ChangesBeside? beside)
    {
        var later = ListsOfLaterBatches(key, preparedAt);
        var kind = Cache.GetMergeMode(key);
        var raised = value with { Timestamp = TreeShardConsolidationGrain.JustAbove(row.Timestamp) };
        var trueStamp = TrueStampOf(key, value.Timestamp);
        StoreEntry(key, raised);
        NoteRaisedByEnd(writtenBy, key, raised.Timestamp);
        NoteTrueStamp(writtenBy, key, raised.Timestamp, trueStamp);
        AdvanceProjectionClock(raised.Timestamp);
        PublishVersionAdvance(raised.Timestamp);
        if (_replayBarrierSatisfied)
            TellValue(writtenBy, key, raised);
        else
            (_rowsRaisedByOpening ??= new(StringComparer.Ordinal))[key] = (writtenBy, raised.Timestamp, ScopeOfPlainWrite(key, raised.Timestamp, isNewest: true));
        if (beside is not null)
        {
            // What was added since goes on it and is logged as a row that names it. If the value came here in a copy, only this end knows that it has replaced what is older, and an opening would find the value alone (issue #7131).
            if (beside.HasChanges)
                NoteValueUnder(key, raised.Timestamp);
            AddChangesAgain(key, beside, row, kind);
        }
        if (beside is not { HasChanges: true })
            NoteRowBelowOpenDelete(key, LaterOpenAbove(key, value.Timestamp));
        FollowRow(later, key, raised.Timestamp);
        BeginAnewForEarlierBatches(key, preparedAt, raised, beside);
    }

    /// <summary>Has the row logged that a batch's plain value has left, with the batches that are open still. What has ended is replaced.</summary>
    private void TellValue(Guid batch, string key, in LwwValue<byte[]> value) =>
        (_rowsToTell ??= []).Add(RowLeftByCommit(key, value, LatticeMergeMode.LwwRegister, delete: null) with { TransactionId = batch, DeleteScope = ScopeOfPlainWrite(key, value.Timestamp, isNewest: true) });

    /// <summary>
    /// The note for a row that is a batch's plain value under a newer stamp than its prepare had, <paramref name="preparedAt"/>: a batch that was prepared
    /// after that and is still open replaces it.
    /// </summary>
    private RowBelowOpenDelete? LaterOpenAbove(string key, HybridLogicalClock preparedAt)
    {
        HybridLogicalClock? oldest = null;
        foreach (var open in OpenDeletesOf(key).Select(static open => open.Delete.Timestamp).Concat(OpenValuesOf(key).Select(static value => value.Timestamp)))
        {
            if (open > preparedAt && !(oldest <= open))
                oldest = open;
        }

        return oldest is { } above ? new(above, preparedAt) : null;
    }

    /// <summary>Whether a batch is open here, or on the leaf that some of the keys came from.</summary>
    private bool KnowsOpenBatches => _pendingTx is { Count: > 0 } || _preparesOpenElsewhere is { Count: > 0 } || _shadowMarkerStamps is { Count: > 0 };

    /// <summary>
    /// What the leaf a key came from had told of its open batches (<see cref="BatchOpenElsewhere"/>): the stamp of the prepare,
    /// and whether it deletes the key or changes it as a CRDT. This leaf need not have read the prepare.
    /// </summary>
    private Dictionary<(Guid Batch, string Key), (HybridLogicalClock At, bool Deletes)>? _preparesOpenElsewhere;

    /// <summary>What a new leaf, or a snapshot, is told of a batch that is open on <paramref name="key"/>.</summary>
    private BatchOpenElsewhere Described(string key, Guid batch, HybridLogicalClock? preparedAt, bool moves)
    {
        var known = _preparesOpenElsewhere?.TryGetValue((batch, key), out var told) == true ? told : ((HybridLogicalClock At, bool Deletes)?)null;
        if (_pendingTx?.TryGetValue(batch, out var prepared) == true && prepared.TryGetValue(key, out var value)
            && (string.IsNullOrEmpty(value.OriginClusterId) || value.IsTombstone || DeleteNamedBy(batch, key) is not null) && (value.IsTombstone || IsCrdtChange(batch, key)))
            known = (value.Timestamp, value.IsTombstone);
        var replaces = OpenReplacementOf(batch, key).GetValueOrDefault();
        HybridLogicalClock? replacesAt = replaces.Timestamp != default && string.IsNullOrEmpty(replaces.OriginClusterId) ? replaces.Timestamp : null;
        var stays = replacesAt is null ? null : WhatStaysAfter(key, batch, replaces, moves);
        return (stays ?? new(key, batch, null, ReplacesAt: replacesAt)) with
        {
            PreparedAt = preparedAt, DeletedAt = known is { Deletes: true } delete ? delete.At : null, ChangedAt = known is { Deletes: false } change ? change.At : null,
            ValueOrder = SaidOrderOf(batch, key),
        };
    }

    /// <summary>The deletes of <paramref name="key"/> by batches that have not ended here.</summary>
    private IEnumerable<(Guid Batch, LwwValue<byte[]> Delete, bool IsOtherShards)> OpenDeletesOf(string key)
    {
        foreach (var (batch, prepared) in _pendingTx ?? [])
        {
            if (prepared.TryGetValue(key, out var value) && value.IsTombstone)
                yield return (batch, value, IsPrepareOfOtherShards(batch, key));
        }

        foreach (var ((batch, of), (at, deletes)) in _preparesOpenElsewhere ?? [])
        {
            if (deletes && of == key && _pendingTx?.GetValueOrDefault(batch)?.ContainsKey(key) != true)
                yield return (batch, LwwValue<byte[]>.Tombstone(at), false);
        }
    }

    /// <summary>
    /// Deletes <paramref name="key"/> for the batches that are decided and whose delete only the leaf it came from has a
    /// prepare of. Their end comes later and finds that done. Nothing is logged: a change that is added now names the delete.
    /// </summary>
    private async Task ApplyDecidedDeletesOfElsewhereAsync(string key)
    {
        var elsewhere = OpenDeletesOf(key).Where(open => _pendingTx?.GetValueOrDefault(open.Batch)?.ContainsKey(key) != true).ToArray();
        var statuses = await StatusesBeforeWriteAsync([.. elsewhere.Select(static open => open.Batch)], key);
        foreach (var (batch, told, _) in elsewhere)
        {
            if (statuses.GetValueOrDefault(batch) != TxStatus.Committed || !DeclaresKey(key))
                continue;
            // The batch deletes the key where the row came from, and nobody has written it here. Without that mark a move takes it for written here, and passes over all that a caller still does at the source (issue #7131).
            // A clean-up can have removed the copied row since, if that was a delete.
            var delete = told with { IsMigrated = Cache.TryPeekRow(key, out var row, out _) ? row.IsMigrated : _replacementsOpenElsewhere?.ContainsKey((batch, key)) == true };
            var beside = ChangesMadeBeside(batch, key, delete);
            if (beside is { LaterUnder: not null })
            {
                TakeOlderChangesOut(key, delete.Timestamp, beside);
                beside = null;
            }

            if (!IsRowAtOrAboveOriginalStamp(key, delete.Timestamp))
                StoreAtOriginalStamp(key, delete);
            DeleteWhatCameBefore(key, delete, isOtherShards: false, beside, batch);
        }

        await LogRowsLeftByCommitsAsync();
    }

    /// <summary>
    /// Whether what <paramref name="batch"/> had prepared for a key came before another batch's delete. The stamps say that for batches
    /// of two clusters too: neither can have seen the other if both were open here, and the other cluster goes by the stamps as well.
    /// But a change that names the delete came after it, also with an older stamp, if that cluster's clock is behind (issue #7174).
    /// One of another cluster that says nothing was prepared by v10.6.0, and counts. If a shard split or resize has passed on both, the stamps are of one clock, and that the change
    /// names the delete says only that it was passed on later.
    /// </summary>
    private bool IsBeforeBatchDelete(Guid batch, string key, in LwwValue<byte[]> change, in LwwValue<byte[]> delete) =>
        IsBeforeBatchDelete(DeleteNamedBy(batch, key), change, delete);

    internal static bool IsBeforeBatchDelete(HybridLogicalClock? named, in LwwValue<byte[]> change, in LwwValue<byte[]> delete) =>
        change.Timestamp < delete.Timestamp && (!(named >= delete.Timestamp) || (change.IsMigrated && delete.IsMigrated && (change.OriginClusterId ?? "") == (delete.OriginClusterId ?? "")))
        && (named is not null || (change.OriginClusterId ?? "") == (delete.OriginClusterId ?? ""));

    private HybridLogicalClock? DeleteNamedBy(Guid batch, string key) => DeleteNamed(_deletesUnderPrepares?.GetValueOrDefault(batch), key);

    /// <summary>
    /// The note for the row once a <paramref name="change"/> that ends now is in it, if the change and all that the row holds
    /// came before an open delete. Another shard's delete says nothing about a batch of this one, and one that the change
    /// <paramref name="named"/> came before it.
    /// </summary>
    private RowBelowOpenDelete? OpenDeleteAbove(string key, in LwwValue<byte[]> change, bool isOtherShards, HybridLogicalClock? named = null)
    {
        var known = _rowsBelowOpenDeletes?.TryGetValue(key, out var below) == true ? below : (RowBelowOpenDelete?)null;
        if (known is null && !IsReplacedByOpenBatch(key) && !IsReplacedByPrepareBeingLogged(key))
            return null;
        var staged = change;
        var later = OpenDeletesOf(key).Where(open => IsBeforeBatchDelete(named, staged, open.Delete) && (isOtherShards || !open.IsOtherShards)).Select(static open => open.Delete.Timestamp);
        if (!ReplicatesToOthers)
            later = later.Concat(OpenValuesOf(key).Where(value => IsBeforeBatchDelete(named, staged, value)).Select(static value => value.Timestamp));
        later = later.Concat(ReplacementsBeingLogged(key).Where(open => (open.Value.IsTombstone || !ReplicatesToOthers) && IsBeforeBatchDelete(named, staged, open.Value))
            .Select(static open => open.Value.Timestamp));
        // An opening can have the note from its snapshot and not have read that delete yet.
        if (known is { Delete: var noted } && change.Timestamp < noted && (named is { } at ? at < noted : string.IsNullOrEmpty(change.OriginClusterId)))
            later = later.Append(noted);
        Cache.TryPeekRow(key, out var row, out _);
        return RowBelowOpenDelete.After(later, row, known, change.Timestamp);
    }

    /// <summary>
    /// The same for a batch's value, or a row with its change, that was logged under a new stamp, if this leaf knows when the batch prepared it. Not if the row says that it stands on a value
    /// or delete that is newer than the open one: then it does not hold only what came before that.
    /// </summary>
    private RowBelowOpenDelete? OpenDeleteAboveLogged(in LatticeMutation logged) =>
        BatchDeleteAboveLogged(logged) is { } above && !(logged.BuildsOnDelete >= above.Delete) ? above : null;

    private RowBelowOpenDelete? BatchDeleteAboveLogged(in LatticeMutation logged)
    {
        if (logged.TransactionId == Guid.Empty || !(logged.IsBackstop || logged.KnowsDeletes))
            return null;
        // The row of a batch's value or delete with what was changed beside it. That can be newer than what the batch is older than.
        if (logged is { IsBackstop: false, JoinedAs: not null and not LatticeMergeMode.LwwRegister } && !IsCrdtChange(logged.TransactionId, logged.Key))
            return null;
        if (_pendingTx?.GetValueOrDefault(logged.TransactionId)?.TryGetValue(logged.Key, out var prepared) == true)
            return prepared.IsTombstone ? null : OpenDeleteAbove(logged.Key, prepared, IsPrepareOfOtherShards(logged.TransactionId, logged.Key),
                DeleteNamedBy(logged.TransactionId, logged.Key));
        return _preparesOpenElsewhere?.TryGetValue((logged.TransactionId, logged.Key), out var told) == true && !told.Deletes
            ? OpenDeleteAbove(logged.Key, new() { Timestamp = told.At, OriginClusterId = RowOrigin(logged.OriginClusterId) }, isOtherShards: false, HybridLogicalClock.Zero)
            : null;
    }

    /// <summary>Whether the row has a note, and a batch other than <paramref name="batch"/> deletes the key with a stamp above <paramref name="changedAt"/>.</summary>
    private bool IsBelowOpenDelete(Guid batch, string key, HybridLogicalClock changedAt) =>
        _rowsBelowOpenDeletes?.ContainsKey(key) == true && OpenDeletesOf(key).Any(open => open.Batch != batch && changedAt < open.Delete.Timestamp);

    private bool HoldsOnlyWhatIsBelow(string key, HybridLogicalClock delete) =>
        _rowsBelowOpenDeletes?.TryGetValue(key, out var below) == true && below.Delete <= delete;

    /// <summary>
    /// Whether a batch's <paramref name="prepared"/> delete or plain value goes above a row with a newer stamp. A value does not
    /// if a delete, or another value, that is newer lies under the row. Nor does the whole value of a change that was removed.
    /// </summary>
    private bool GoesAboveRow(string key, in LwwValue<byte[]> prepared) =>
        HoldsOnlyWhatIsBelow(key, prepared.Timestamp) && (prepared.IsTombstone || (!ReplicatesToOthers && !IsBelowDeleteInRow(key, prepared.Timestamp)));

    /// <summary>
    /// Whether the tree is replicated: the cluster has an id, and the tree declares a kind. A tree that declares none is shipped to nobody, as the
    /// sender asks the same resolver. A batch's plain value does not go above a newer row in a replicated tree. The other clusters
    /// can have the row with another stamp, and hold different values for good. It does not have to for an older batch's change, which
    /// stays below it in all clusters (<see cref="StampOfChange"/>).
    /// </summary>
    /// <remarks>
    /// A tree that was enrolled at run time declares none until a silo that starts has read the settings, or while its clusters disagree about the
    /// kind. What the leaf decides then can make the clusters differ, as in v10.6.0 whenever a leaf opened.
    /// </remarks>
    private bool ReplicatesToOthers => LocalOrigin is { Length: > 0 } && DeclaredMergeMode() is not null;

    /// <summary>Whether the row is a delete that is not older than <paramref name="stamp"/>, or stands on one.</summary>
    private bool IsBelowDeleteInRow(string key, HybridLogicalClock stamp) =>
        NotedDeleteUnder(key) >= stamp || (Cache.TryPeekRow(key, out var row, out _) && row.IsTombstone && row.Timestamp >= stamp);

    /// <summary>Call once the change is in the row, with what <see cref="OpenDeleteAbove"/> said before.</summary>
    private void NoteRowBelowOpenDelete(string key, RowBelowOpenDelete? note)
    {
        if (note is { } below)
            (_rowsBelowOpenDeletes ??= new(StringComparer.Ordinal))[key] = below;
    }

    /// <summary>
    /// The note that is still true once a copy or a logged change stamped <paramref name="stamp"/> has been joined into the
    /// row. Call before, and <see cref="NoteRowBelowOpenDelete"/> after, as a row that gets a new stamp loses its note.
    /// A row that came by a division has none, only a stamp below the open delete. If the change <paramref name="addsNothing"/>, it is noted now.
    /// </summary>
    private RowBelowOpenDelete? NoteThatOutlives(string key, HybridLogicalClock stamp, bool addsNothing = false)
    {
        if (_rowsBelowOpenDeletes?.TryGetValue(key, out var below) == true)
            return addsNothing || stamp < below.Delete ? below : null;
        if (!addsNothing || !KnowsOpenBatches || !Cache.TryPeekRow(key, out var row, out _) || row.IsTombstone)
            return null;
        HybridLogicalClock? oldest = null;
        foreach (var open in OpenDeletesOf(key).Select(static open => open.Delete.Timestamp).Concat(ReplicatesToOthers ? [] : OpenValuesOf(key).Select(static value => value.Timestamp)))
        {
            if (row.Timestamp < open && open < stamp && !(oldest <= open))
                oldest = open;
        }

        return oldest is { } above ? new(above, row.Timestamp) : null;
    }

    /// <summary>
    /// A row as another leaf gets it, by a division or in a copy. That leaf has the delete's prepare too, but not the note,
    /// so the row goes with a stamp the delete is newer than.
    /// </summary>
    private LwwValue<byte[]> InItsPlace(string key, in LwwValue<byte[]> row) =>
        !row.IsTombstone && _rowsBelowOpenDeletes?.TryGetValue(key, out var below) == true && row.Timestamp >= below.Delete
        && TreeShardConsolidationGrain.JustAbove(below.Stamp) < below.Delete ? row with { Timestamp = below.Stamp } : row;

    /// <summary>The same for all rows of a call; the dictionary itself if none changes.</summary>
    private Dictionary<string, LwwValue<byte[]>> InItsPlace(Dictionary<string, LwwValue<byte[]>> rows)
    {
        if (_rowsBelowOpenDeletes is not { Count: > 0 } notes || !notes.Keys.Any(rows.ContainsKey))
            return rows;
        return rows.ToDictionary(row => row.Key, row => InItsPlace(row.Key, row.Value), rows.Comparer);
    }

    /// <summary>
    /// Whether the delete or value stamped <paramref name="prepared"/>, which has been stored or refused by its stamp, is in the row already: the row holds
    /// it, or a later change named it.
    /// </summary>
    private bool HasBatchReplacement(string key, HybridLogicalClock prepared) =>
        Cache.TryPeekRow(key, out var row, out _) && (row.IsTombstone || HasReplacedWhatIsOlder(key, row)) ? row.Timestamp == prepared : NotedDeleteUnder(key) == prepared;

    /// <summary>
    /// A batch ends that deletes <paramref name="key"/>, and its <paramref name="delete"/> has been stored by its stamp.
    /// Removes with it what came before it: the changes that are still open, and a row that has a newer stamp only
    /// because such a change ended first.
    /// </summary>
    private void DeleteWhatCameBefore(string key, LwwValue<byte[]> delete, bool isOtherShards, ChangesBeside? beside = null, Guid batch = default, Guid[]? spared = null)
    {
        CancelOlderChanges(key, delete, isOtherShards, spared);
        if ((beside is null && !HoldsOnlyWhatIsBelow(key, delete.Timestamp)) || !Cache.TryPeekRow(key, out var row, out _) || row.IsTombstone || row.Timestamp < delete.Timestamp)
            return;
        if (OnlyChangedSince(key, row, delete.Timestamp, beside))
        {
            NoteDeleteUnder(key, delete.Timestamp);
            // A batch that was prepared before the delete and is still open has nothing left here either, as after one that is raised.
            BeginAnewForEarlierBatches(key, delete.Timestamp, delete, beside);
        }
        else
            RaiseDelete(batch, key, delete, delete.Timestamp, row, beside);
    }

    /// <summary>
    /// Whether the <paramref name="row"/> is nothing but what batches that were prepared after <paramref name="at"/> have changed, and has not been written here: the copy of the key may be still to come. The delete or value of a
    /// batch prepared <paramref name="at"/> then has nothing to remove, and must not get a stamp above the row: the copy has the row's own stamp, and holds what a caller wrote after the prepare. It would be taken for
    /// older, and that write would be lost (issue #7131). A leaf that has opened since does not know any more what has ended here, but its snapshot says what came <paramref name="beside"/> the batch.
    /// </summary>
    private bool OnlyChangedSince(string key, in LwwValue<byte[]> row, HybridLogicalClock at, ChangesBeside? beside)
    {
        if (_endedSinceCopy?.TryGetValue(key, out var since) == true && since.Row == row.Timestamp && since.Copy.Stamp == default && since.Changes.Length > 0
            && Array.TrueForAll(since.Changes, change => change.PreparedAt > at))
            return true;

        if (beside is not { HasChanges: true, HoldsOlder: false, LaterUnder: null } || !row.IsMigrated || row.Value is not { Length: > 0 } held
            || LeftBy(beside, key, null, row.Timestamp) is not { Added.Value: { } added, AddedAs: { } kind and not LatticeMergeMode.LwwRegister })
            return false;
        // It may hold what was there before. The list does not say so.
        var shape = RequireShape(key, kind);
        return IsStateOf(shape, held) && JoinedStates(shape, added, held).AsSpan().SequenceEqual(JoinedStates(shape, added, added));
    }

    /// <summary>As <see cref="RaiseValue"/>, for a delete.</summary>
    private void RaiseDelete(Guid batch, string key, in LwwValue<byte[]> delete, HybridLogicalClock preparedAt, in LwwValue<byte[]> row, ChangesBeside? beside)
    {
        var later = ListsOfLaterBatches(key, preparedAt);
        var kind = Cache.GetMergeMode(key);
        var raised = delete with { Timestamp = TreeShardConsolidationGrain.JustAbove(row.Timestamp) };
        var trueStamp = TrueStampOf(key, delete.Timestamp);
        StoreEntry(key, raised);
        NoteRaisedByEnd(batch, key, raised.Timestamp);
        NoteTrueStamp(batch, key, raised.Timestamp, trueStamp);
        AdvanceProjectionClock(raised.Timestamp);
        PublishVersionAdvance(raised.Timestamp);
        // The prepare has the older stamp. An opening that reads a later change, which names this one, has to find it.
        if (_replayBarrierSatisfied)
            (_rowsToTell ??= []).Add(RowLeftByCommit(key, raised, ResolveMergeMode(), delete: null) with { TransactionId = batch, KnowsDeletes = false, DeleteScope = ScopeOfDelete(key, raised.Timestamp) });
        else
            (_rowsRaisedByOpening ??= new(StringComparer.Ordinal))[key] = (batch, raised.Timestamp, ScopeOfDelete(key, raised.Timestamp));
        if (beside is not null)
            AddChangesAgain(key, beside, row, kind);
        FollowRow(later, key, raised.Timestamp);
    }

    /// <summary>
    /// The same for the batches whose prepare only the leaf the key came from has. That leaf passes their end on, and what it
    /// brings is not added any more then.
    /// </summary>
    private void SettleBatchesOpenElsewhereBefore(string key, in LwwValue<byte[]> delete, Guid[]? spared = null)
    {
        if (_preparesOpenElsewhere is not { Count: > 0 } open)
            return;
        foreach (var ((batch, of), (at, deletes)) in open.ToArray())
        {
            if (deletes || of != key || at >= delete.Timestamp || spared?.Contains(batch) == true)
                continue;
            SettleElsewhere(batch, key);
        }
    }

    /// <summary>
    /// A <paramref name="batch"/> ends that changes keys, and a delete that was prepared after it is in the row or under it
    /// already, while the deleting batch is still open here. An opening meets that when its snapshot has the delete, or a later
    /// change named it.
    /// </summary>
    private void CancelChangesBelowLandedDeletes(Guid batch)
    {
        if (_pendingTx is not { Count: > 0 } || (_pendingTx.Count == 1 && _preparesOpenElsewhere is not { Count: > 0 } && _replacementsOpenElsewhere is not { Count: > 0 }) || _pendingTxDeltas?.TryGetValue(batch, out var changes) != true || !_pendingTx.TryGetValue(batch, out var prepared))
            return;
        foreach (var key in changes!.Keys)
        {
            if (prepared.TryGetValue(key, out var change)
                && OpenRemovalsOf(key).Any(open => IsBeforeBatchDelete(batch, key, change, open.Prepared) && HasBatchReplacement(key, open.Prepared.Timestamp)
                    && (IsPrepareOfOtherShards(batch, key) || !open.IsOtherShards)))
                CancelChange(batch, key, byABatch: true);
        }
    }

    /// <summary>The batches whose commit the leaf has read from its log and is about to apply. Set while it applies them.</summary>
    private HashSet<Guid>? _commitsRead;

    /// <summary>
    /// Call before an opening applies the end of <paramref name="batch"/>. A change that was prepared before the delete of a
    /// batch that is committed too never counts, but the ends come in any order, and a write in between can hide from the row
    /// that the delete was applied before it. Asks only if a delete that was prepared later is open here, and its commit is not among
    /// those read from the log: the registry forgets a batch in time, and may not answer. Not in a tree that declares its kind: there the delete goes by the row
    /// it meets, as on the running leaf and in v10.6.0, and the ends are applied in the order of the log.
    /// </summary>
    private async Task CancelChangesBeforeDecidedDeletesAsync(Guid batch)
    {
        if (MayBeReplicated || _pendingTxDeltas?.TryGetValue(batch, out var changes) != true || _pendingTx?.TryGetValue(batch, out var prepared) != true)
            return;
        foreach (var key in changes!.Keys.ToArray())
        {
            if (!prepared!.TryGetValue(key, out var change))
                continue;
            foreach (var open in OpenRemovalsOf(key).Where(open => IsBeforeBatchDelete(batch, key, change, open.Prepared)
                && (IsPrepareOfOtherShards(batch, key) || !open.IsOtherShards)).ToArray())
            {
                TxStatus status;
                try
                {
                    status = _commitsRead?.Contains(open.Batch) == true ? TxStatus.Committed : await ResolvePendingStatusForTerminalAsync(open.Batch);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    // As for a batch whose end is missing: an opening goes on without the answer.
                    continue;
                }

                if (status == TxStatus.Committed)
                {
                    CancelChange(batch, key, byABatch: true);
                    // What is left of it is its whole value. Without the later delete's tombstone in the row it would be stored.
                    prepared[key] = LwwValue<byte[]>.Tombstone(change.Timestamp) with { OriginClusterId = change.OriginClusterId, IsMigrated = change.IsMigrated };
                    break;
                }
            }
        }
    }

    /// <summary>Whether a batch's change of <paramref name="key"/> is not to be shown, because a delete or value that was prepared after it is decided too.</summary>
    private bool IsDeletedByDecidedBatch(Guid changing, string key, in LwwValue<byte[]> change, TxDecisionView view)
    {
        foreach (var (batch, replaces, _) in OpenRemovalsOf(key))
        {
            if (IsBeforeBatchDelete(changing, key, change, replaces) && view.Resolve(batch) == TxStatus.Committed)
                return true;
        }

        return false;
    }

    /// <summary>The notes a snapshot takes along. Call in the turn that copies the rows.</summary>
    private Dictionary<string, RowBelowOpenDelete>? CaptureRowsBelowOpenDeletes()
    {
        foreach (var key in _rowsBelowOpenDeletes?.Keys ?? Enumerable.Empty<string>())
        {
            // A leaf stores snapshots while it opens too, and need not have read the delete's prepare by then.
            if ((_replayBarrierSatisfied && !IsReplacedByOpenBatch(key) && !IsReplacedByPrepareBeingLogged(key)) || !DeclaresKey(key))
                _rowsBelowOpenDeletes!.Remove(key);
        }

        return _rowsBelowOpenDeletes is { Count: > 0 } notes ? new(notes) : null;
    }
}
