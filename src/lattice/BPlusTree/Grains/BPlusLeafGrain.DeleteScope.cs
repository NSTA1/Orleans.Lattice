using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Which of a delete and an atomic batch over the same keys the leaf applied first (issue #7006):
/// recorded with the delete, and followed when the leaf opens again. See <see cref="DeleteScope"/>.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// Prepares that have their stamp and are still being logged. They are not in
    /// <see cref="_pendingTx"/> yet, but a delete stamped now lies above them.
    /// </summary>
    private List<PrepareBeingLogged>? _preparesBeingLogged;

    /// <summary>A prepare from its stamp until it is in <see cref="_pendingTx"/> or has failed.</summary>
    private sealed class PrepareBeingLogged(
        BPlusLeafGrain leaf, Guid batch, string? key, List<KeyValuePair<string, byte[]>>? entries) : IDisposable
    {
        internal Guid Batch => batch;

        internal IEnumerable<string> Keys => key is not null ? [key] : entries!.Select(static entry => entry.Key);

        internal bool Has(string prepared)
        {
            if (key is not null)
                return key == prepared;
            foreach (var entry in entries!)
            {
                if (entry.Key == prepared)
                    return true;
            }

            return false;
        }

        /// <summary>The delete or plain value of a prepare of one key.</summary>
        internal LwwValue<byte[]>? Replaces { private get; init; }

        /// <summary>The records of a prepare of several keys.</summary>
        internal WalRecord[]? Records { private get; init; }

        /// <summary>The delete, or the plain value with its own stamp, that this prepare brings for the key; none if it changes the key as a CRDT.</summary>
        internal LwwValue<byte[]>? ReplacementOf(string prepared)
        {
            if (Records is null)
                return key is not null && key == prepared ? Replaces : null;
            for (var i = 0; i < entries!.Count; i++)
            {
                if (Records[i] is { } record && record.Key == prepared)
                    return record.Delta is null && (record.IsTombstone || record.PrepareStampOriginal)
                        ? new() { Timestamp = record.Timestamp, IsTombstone = record.IsTombstone, OriginClusterId = record.OriginClusterId } : null;
            }

            return null;
        }

        private Dictionary<string, LwwValue<byte[]>>? _deletedMeanwhile;

        /// <summary>
        /// Another batch has ended whose delete of the key is in the row now. A change that got its stamp before that is gone with it, as one that the
        /// leaf holds. An opening finds both prepares before the ends, and would remove it.
        /// </summary>
        internal void NoteDeletedMeanwhile(string deleted, in LwwValue<byte[]> delete)
        {
            if (Has(deleted) && !(_deletedMeanwhile?.TryGetValue(deleted, out var known) == true && known.Timestamp >= delete.Timestamp))
                (_deletedMeanwhile ??= new(StringComparer.Ordinal))[deleted] = delete;
        }

        public void Dispose()
        {
            if (leaf._preparesBeingLogged?.Remove(this) != true)
                return;
            if (_deletedMeanwhile is { } gone)
            {
                foreach (var (deleted, delete) in gone)
                {
                    if (leaf.IsCrdtChange(batch, deleted) && leaf._pendingTx?.GetValueOrDefault(batch)?.TryGetValue(deleted, out var change) == true
                        && leaf.IsBeforeBatchDelete(batch, deleted, change, delete))
                        leaf.CancelChange(batch, deleted, byABatch: true);
                }
            }

            if (leaf._changesBeside is { Count: > 0 } kept)
            {
                // One that was not logged, or whose answer was lost, is made again with a newer stamp, and begins anew.
                foreach (var prepared in Keys)
                {
                    if (leaf._pendingTx?.GetValueOrDefault(batch)?.ContainsKey(prepared) != true
                        && !leaf.ReplacementsBeingLogged(prepared).Any(other => other.Batch == batch))
                        kept.Remove((batch, prepared));
                }
            }
        }
    }

    /// <summary>
    /// Call as the prepare is stamped, with no await between. Dispose as it enters
    /// <see cref="_pendingTx"/>, and on every way out; a second call does nothing.
    /// </summary>
    private PrepareBeingLogged BeginLoggingPrepare(string? key, List<KeyValuePair<string, byte[]>>? entries = null, LwwValue<byte[]>? replaces = null, WalRecord[]? records = null) =>
        BeginLoggingPrepare(LatticeTransactionContext.Current, key, entries, replaces, records);

    private PrepareBeingLogged BeginLoggingPrepare(Guid batch, string? key, List<KeyValuePair<string, byte[]>>? entries, LwwValue<byte[]>? replaces = null, WalRecord[]? records = null)
    {
        var prepare = new PrepareBeingLogged(this, batch, key, entries) { Replaces = replaces, Records = records };
        (_preparesBeingLogged ??= []).Add(prepare);
        return prepare;
    }

    /// <summary>
    /// The deletes and plain values of <paramref name="key"/> that have their stamp and are still being logged. A change that gets into the row
    /// before the leaf holds them lies above them all the same. Of two prepares of one batch only the newer.
    /// </summary>
    private IEnumerable<(Guid Batch, LwwValue<byte[]> Value)> ReplacementsBeingLogged(string key)
    {
        foreach (var prepare in _preparesBeingLogged ?? [])
        {
            if (prepare.ReplacementOf(key) is { } value && _pendingTx?.GetValueOrDefault(prepare.Batch)?.ContainsKey(key) != true
                && !_preparesBeingLogged!.Exists(other => other.Batch == prepare.Batch && other.ReplacementOf(key)?.Timestamp > value.Timestamp))
                yield return (prepare.Batch, value);
        }
    }

    private bool IsReplacedByPrepareBeingLogged(string key) => _preparesBeingLogged is { Count: > 0 } && ReplacementsBeingLogged(key).Any();

    private bool HoldsPrepares => _pendingTx is { Count: > 0 } || _preparesBeingLogged is { Count: > 0 } || HasMarkers;

    /// <summary>What the delete of one key has to record. Call as it is stamped, with no await between.</summary>
    private DeleteScope ScopeOfDelete(string key, HybridLogicalClock stamp, List<Guid>? settled = null) =>
        IsOutlivedByCrdtRow(key, stamp) ? new() { SparedKeys = [key] } : ScopeOfOpenBatches(key, settled);

    /// <summary>
    /// The same for a copy whose value is joined with the row. A row that is as new, or newer, does not keep it out: the leaf can hold the row
    /// from a change whose record does not say so to an opening, and the copy is all that does.
    /// </summary>
    private DeleteScope ScopeOfOpenBatches(string key, List<Guid>? settled = null)
    {
        if (!HoldsPrepares && _carriedPreparesUpTo is null)
            return DeleteScope.NoneOpen;
        return WithOpenBatches(new() { CarriedPreparesUpTo = CaptureCarriedPreparesUpTo() }, new HashSet<string> { key }, settled ?? []);
    }

    /// <summary>
    /// What a plain write of one key has to record (issue #7173): the changes of batches it did not replace, since they are
    /// still open, or that it lost to a newer row. Mostly nothing, and then it replaced all that is older. Call as for a delete.
    /// </summary>
    /// <param name="isNewest">Whether the stamp is above every row, as one the leaf has just given is. One that the caller brought need not be.</param>
    /// <param name="settled">The batches known only by name whose values it replaces. The record then says so even if no other is open: one without a scope may be of v10.6.0, which replaced only what it held.</param>
    private DeleteScope? ScopeOfPlainWrite(string key, HybridLogicalClock stamp, bool isNewest, List<Guid>? settled = null)
    {
        // Decided without an allocation: nearly every plain write meets neither. A plain row that has replaced a counter counts as one: an opening
        // reads the ends of the replaced changes after this write.
        if (!HasOpenChangeOf(key)
            && ((isNewest && _carriedPreparesUpTo is null) || !(IsCrdtRow(key) || Cache.HasReplacedCrdtRow(key))
                || !Cache.TryPeekRow(key, out var row, out _) || row.IsTombstone || (row.Timestamp < stamp && _carriedPreparesUpTo is null)))
            return null;

        var scope = ScopeOfDelete(key, stamp, settled);
        return scope == DeleteScope.NoneOpen && settled is null ? null : scope;
    }

    /// <summary>The same for a plain value that is the row already and is logged once more. It has lost to nothing, only the open batches count.</summary>
    private DeleteScope? ScopeOfPlainRow(string key) =>
        HasOpenChangeOf(key) ? WithOpenBatches(new() { CarriedPreparesUpTo = CaptureCarriedPreparesUpTo() }, new HashSet<string> { key }, []) : null;

    /// <summary>Whether a batch that has not ended here changes <paramref name="key"/> as a CRDT, or may do so.</summary>
    private bool HasOpenChangeOf(string key)
    {
        if (_batchesByKey.Of(key) is { } batches)
        {
            foreach (var batch in batches)
            {
                if (IsCrdtChange(batch, key) && !IsSettledChangeReadAgain(batch, key, out _))
                    return true;
            }
        }

        if (_preparesBeingLogged is { Count: > 0 } logged)
        {
            foreach (var prepare in logged)
            {
                if (prepare.Has(key))
                    return true;
            }
        }

        return HasMarkers && TryGetShadowedSagas(key, out _);
    }

    /// <summary>
    /// A plain write is read. It replaced the changes of the batches that had ended before it, but their ends are read later
    /// and would add them to its value. One that does not say which were open, as of v10.6.0, replaced them all.
    /// </summary>
    private void CancelChangesReplacedBy(in LatticeMutation write)
    {
        if (write.DeleteScope is not null && HasMarkers)
            SettleElsewhereBefore(write);
        if (_batchesByKey.Of(write.Key) is not { } open || IsPeersWholeState(write) || RowsLoggedByOlderSilos.IsSilent(write))
            return;
        var scoped = write.DeleteScope is null ? write with { DeleteScope = DeleteScope.NoneOpen } : write;
        foreach (var batch in open)
        {
            if (IsCrdtChange(batch, write.Key) && _pendingTx!.GetValueOrDefault(batch)?.TryGetValue(write.Key, out var change) == true
                && WasSettledBefore(scoped, batch, write.Key, change))
            {
                CancelChange(batch, write.Key);
                // As on the leaf that wrote it: the shard the row goes to may still get that change, and must not add it to the value.
                if (!IsOtherShards(write))
                    (_deletedCounters ??= []).Add(write.Key);
            }
        }
    }

    /// <summary>
    /// The end of <paramref name="batch"/> is read, and the plain value of another has landed whose end stands behind it in
    /// the log. That value replaced this batch's changes. It is in the row, or something that was added to it since says so: the row, or
    /// what a later batch has prepared. A new leaf meets that when it reads the log from before the row it was given.
    /// </summary>
    private void CancelChangesBelowLandedValues(Guid batch)
    {
        if (LatticeApplyOffsetContext.Current is null || _pendingTx is not { Count: > 1 } || _pendingTxDeltas?.TryGetValue(batch, out var changes) != true)
            return;
        foreach (var key in changes!.Keys)
        {
            if (_pendingTx.GetValueOrDefault(batch) is not { } prepared || !prepared.TryGetValue(key, out var change) || _batchesByKey.Of(key) is not { Count: > 1 } open)
                continue;
            var values = open.Select(other => _pendingTx.GetValueOrDefault(other)?.TryGetValue(key, out var value) == true && !value.IsTombstone
                && change.Timestamp < value.Timestamp && !IsCrdtChange(other, key) ? value.Timestamp : default).Where(static value => value != default).ToList();
            if (values.Exists(value => IsHere(key, value)))
            {
                CancelChange(batch, key);
            }
            else if (values.Exists(value => open.Exists(later => DeleteNamedBy(later, key) == value)))
            {
                CancelChange(batch, key);
                // What is left of it is its whole value. That would be stored, for the plain one is not in the row yet (issue #7199).
                prepared[key] = LwwValue<byte[]>.Tombstone(change.Timestamp) with { OriginClusterId = change.OriginClusterId, IsMigrated = change.IsMigrated };
            }
        }

        // A row that has moved here does not say whether it is a plain one. It is if it has the stamp of such a value.
        bool IsHere(string key, HybridLogicalClock value) =>
            (Cache.TryPeekRow(key, out var row, out _) && row.Timestamp == value && (row.IsMigrated || HasReplacedWhatIsOlder(key, row)))
            || NotedDeleteUnder(key) == value;
    }

    /// <summary>
    /// The end of a batch that writes plain values is applied while others, whose ends stand before it in the log, are still
    /// <paramref name="held"/> back. Its values replaced what those had changed, and nothing tells that any more once it has ended.
    /// </summary>
    private void CancelWaitingChangesBelowValuesOf(in DeferredTerminal commit, List<DeferredTerminal> held)
    {
        var (batch, partition, offset) = (commit.Mutation.TransactionId, commit.Partition, commit.Offset);
        if (_pendingTx?.TryGetValue(batch, out var prepared) != true)
            return;
        foreach (var (key, value) in prepared!)
        {
            if (value.IsTombstone || IsCrdtChange(batch, key) || _batchesByKey.Of(key) is not { Count: > 1 } open)
                continue;
            foreach (var other in open)
            {
                if (IsCrdtChange(other, key) && _pendingTx.GetValueOrDefault(other)?.TryGetValue(key, out var change) == true && change.Timestamp < value.Timestamp
                    && held.Exists(waiting => waiting.Mutation.Kind == MutationKind.TxCommit && waiting.Mutation.TransactionId == other && waiting.Partition == partition && waiting.Offset < offset))
                    CancelChange(other, key);
            }
        }
    }

    /// <summary>
    /// Whether the key's CRDT row is newer than the delete, which then changes nothing. The delete
    /// got its stamp before it reached the leaf, and a change came in between. An opening reads the
    /// changes one by one and would remove the older ones, so the delete records that it left the key alone.
    /// </summary>
    private bool IsOutlivedByCrdtRow(string key, HybridLogicalClock stamp) =>
        IsCrdtRow(key) && Cache.TryPeekRow(key, out var row, out _) && !row.IsTombstone && row.Timestamp >= stamp;

    /// <summary>
    /// The same for a range delete that removes <paramref name="deleted"/>.
    /// </summary>
    private DeleteScope ScopeOfRangeDelete(List<string> deleted, IEnumerable<Guid>? settled = null)
    {
        if (!HoldsPrepares && _carriedPreparesUpTo is null)
            return DeleteScope.NoneOpen;
        return WithOpenBatches(new() { CarriedPreparesUpTo = CaptureCarriedPreparesUpTo() }, deleted.ToHashSet(StringComparer.Ordinal), settled ?? []);
    }

    /// <summary>
    /// Names the undecided batches with a CRDT change on one of the deleted <paramref name="keys"/>. What a
    /// batch prepared for a key without a value needs no word, since the delete does not name that key. Nor does one
    /// of the <paramref name="settled"/> ones, which the delete comes after.
    /// </summary>
    private DeleteScope WithOpenBatches(DeleteScope scope, IReadOnlySet<string> keys, IEnumerable<Guid> settled)
    {
        HashSet<Guid>? batches = null;
        foreach (var (batch, _) in _pendingTx ?? [])
        {
            if (_pendingTxDeltas?.GetValueOrDefault(batch)?.Keys.Any(key => keys.Contains(key) && !IsSettledChangeReadAgain(batch, key, out _)
                && _settledByCopiesBeingLogged?.Contains((batch, key)) != true) == true)
                (batches ??= []).Add(batch);
        }

        // Whether one that is being logged carries a CRDT change is not known yet.
        foreach (var prepare in _preparesBeingLogged ?? [])
        {
            if (prepare.Keys.Any(keys.Contains))
                (batches ??= []).Add(prepare.Batch);
        }

        // Of a batch still open on the leaf the key came from, only the marker is here. What it
        // prepared arrives with its commit, after this delete, unless it has come already: the marker can outlive that.
        foreach (var (key, open) in Markers())
        {
            if (keys.Contains(key))
                (batches ??= []).UnionWith(open.Where(batch => !IsTerminalWitnessed(batch, key)));
        }

        batches?.ExceptWith(settled);
        return batches is not { Count: > 0 } ? scope : scope with { OpenBatches = [.. batches] };
    }

    /// <summary>
    /// Applies the batches that are decided as committed and whose end has not arrived here yet, before
    /// a delete of a key they wrote (issue #7136). A read shows their values already, so a delete that
    /// comes now has to find them. Asks only if such a batch is open here.
    /// </summary>
    private async Task ApplyDecidedBatchesAsync(string startInclusive, string? endExclusive)
    {
        await AwaitReplayBarrierAsync();
        if (_pendingTx is not { Count: > 0 } pending)
            return;

        Guid[] batches = [.. pending.Where(batch => batch.Value.Keys.Any(Reaches)).Select(static batch => batch.Key)];
        var statuses = await StatusesBeforeWriteAsync(batches, startInclusive);
        foreach (var batch in batches)
        {
            if (statuses.GetValueOrDefault(batch) == TxStatus.Committed)
                await ApplyAheadOfItsEndAsync(batch);
        }

        bool Reaches(string key) => endExclusive is null
            ? key == startInclusive
            : string.CompareOrdinal(key, startInclusive) >= 0 && string.CompareOrdinal(key, endExclusive) < 0;
    }

    /// <summary>
    /// Call before the leaf names the open batches of a row that goes to another tree or shard. A leaf that has opened may know a batch from its birth or from a snapshot, and only the stored witness
    /// says that it is over here (issue #7131). Named as open, no read of the key would go through in the new shard: the batch has committed, and its end does not come again. One store call in an activation, and
    /// none for a leaf without such a name. If it fails the page fails, and its reader asks for it again.
    /// </summary>
    private ValueTask KnowWhichBatchesAreOverAsync() => HasMarkers || _replacementsOpenElsewhere is { Count: > 0 } ? EnsureTerminalWitnessHydratedAsync() : ValueTask.CompletedTask;

    /// <summary>
    /// Another tree or shard is about to read the keys: batches that are decided as committed are applied first, although their end is still on its way. A value that is shown and not yet in its
    /// row would be copied without what it replaced, and the copy could not tell which of the older open changes it had removed. Nothing is applied that the reader's own view of the
    /// decisions does not have. If the registry cannot be asked the page fails, and its reader asks for it again: what is copied wrongly stays wrong.
    /// </summary>
    private async Task ApplyDecidedBatchesBeforeCopyAsync(Func<string, bool> isCopied)
    {
        await KnowWhichBatchesAreOverAsync();
        await ForgetToldBatchesThatAreOverAsync(isCopied);
        if (_pendingTx is not { Count: > 0 } pending || !MayNameInRows || LatticeRegistrySnapshotContext.IsUnavailable)
            return;
        var view = LatticeRegistrySnapshotContext.Current;
        List<Guid> batches = [.. pending.Where(batch => batch.Key != Guid.Empty && (view is null || view.GetValueOrDefault(batch.Key) == TxStatus.Committed)
            && batch.Value.Keys.Any(isCopied)).Select(static batch => batch.Key)];
        if (batches.Count == 0 || await GetRegistryTreeIdAsync() is not { } registryTreeId)
            return;
        foreach (var (batch, status) in await GetBatchStatusesForSettlementAsync(registryTreeId, batches))
        {
            if (status == TxStatus.Committed && _pendingTx?.ContainsKey(batch) == true)
                await ApplyAheadOfItsEndAsync(batch);
        }
    }

    /// <summary>
    /// What has become of the <paramref name="batches"/>. Very many can be open on one key, and a write may not wait for a question about each, so all are asked for at once.
    /// A delete or write that cannot learn it is not made. A batch that is not in the answer has not ended.
    /// </summary>
    private async Task<Dictionary<Guid, TxStatus>> StatusesBeforeWriteAsync(IReadOnlyCollection<Guid> batches, string key)
    {
        List<Guid> asked = [.. batches.Where(static batch => batch != Guid.Empty)];
        if (asked.Count == 0 || await GetRegistryTreeIdAsync() is not { } registryTreeId)
            return [];
        try
        {
            return asked.Count == 1 ? new() { [asked[0]] = await ResolvePendingStatusForTerminalAsync(asked[0]) } : await GetBatchStatusesForSettlementAsync(registryTreeId, asked);
        }
        catch (Exception ex) when (TxRegistryTransportFault.IsTransportFailure(ex))
        {
            throw LatticeTransactionOutcomeUnavailableException.Create(state.State.TreeId ?? string.Empty, key, 1, asked, ex, isWrite: true);
        }
    }

    /// <summary>
    /// Removes, with a replayed delete, what batches settled before it had prepared on its keys:
    /// their commits may be read later, and would bring the values back.
    /// </summary>
    private void CancelPreparesSettledBefore(in LatticeMutation delete, in LwwValue<byte[]> tombstone)
    {
        if (delete.DeleteScope is null)
            return;
        if (HasMarkers)
            SettleElsewhereBefore(delete);
        if (_pendingTx is not { Count: > 0 })
            return;

        foreach (var (batch, prepared) in _pendingTx)
        {
            foreach (var (key, value) in prepared)
            {
                // The prepare of another shard, and this record says itself that its batch is still open there. It is not over, and what the copy told of it stays.
                if (!WasSettledBefore(delete, batch, key, value)
                    || (IsPrepareOfOtherShards(batch, key) && delete.DeleteScope.WhatStays is { } told && Array.Exists(told, one => one.Batch == batch && one.Key == key)))
                    continue;
                if (IsPassedOverHere(delete, key))
                    DropPrepareInCopy(batch, key, prepared);
                else
                    CancelPrepare(batch, key, MarkedAsItsRow(key, delete, tombstone));
            }
        }
    }

    /// <summary>Whether the batch had been settled when the delete came, so that the delete removed what it had prepared.</summary>
    /// <remarks>
    /// The stamps say that a prepare came first only if this leaf stamped it itself, since the
    /// leaf's clock stood at the delete's stamp when it gave that out. One that came in with its
    /// stamp, from another leaf, shard or cluster, can lie below the delete and still have arrived
    /// after it. Of those the delete recorded which it had found.
    /// </remarks>
    private bool WasSettledBefore(in LatticeMutation delete, Guid batch, string key, in LwwValue<byte[]> prepared) =>
        prepared.Timestamp < delete.Timestamp && (WasStampedHere(batch, key, prepared) || WasTakenInBefore(delete, batch, key))
        && delete.DeleteScope!.Covers(delete, key) && DeclaresKey(key)
        && (!IsOtherShards(delete) || IsPrepareOfOtherShards(batch, key))
        && !(IsCrdtChange(batch, key) && delete.DeleteScope.OpenBatches?.AsSpan().Contains(batch) == true);

    /// <summary>
    /// Whether this leaf gave the prepare its stamp. A tree that declares a counter, set or map passes a change on without its stamp, so that a copy or a
    /// new shard gives it one of its own, and the record does not say that it is the original one (issue #7131).
    /// </summary>
    private bool WasStampedHere(Guid batch, string key, in LwwValue<byte[]> prepared) =>
        !prepared.IsMigrated && (IsPrepareStampOriginal(batch, key) || (IsCrdtChange(batch, key) && string.IsNullOrEmpty(prepared.OriginClusterId)));

    private bool IsCrdtChange(Guid batch, string key) =>
        _pendingTxDeltas?.TryGetValue(batch, out var deltas) == true && deltas.ContainsKey(key);

    /// <summary>
    /// Whether an open batch's CRDT change of <paramref name="key"/> still counts once its batch is committed, or may do so:
    /// of a prepare that is being logged the kind is not known. A plain value that is older than the row never does.
    /// </summary>
    private bool IsAwaitedByBatch(string key) =>
        _pendingTxDeltas?.Values.Any(changes => changes.ContainsKey(key)) == true || _preparesBeingLogged?.Exists(prepare => prepare.Keys.Contains(key)) == true;

    /// <summary>
    /// Takes out the prepared values of <paramref name="key"/> that lose to its row whatever becomes of their batches. Call
    /// before the row is cleaned up: without it a batch that is committed later would bring its value back.
    /// </summary>
    private void DropPreparesBelowRow(string key)
    {
        foreach (var (batch, prepared) in _pendingTx ?? [])
        {
            if (!prepared.TryGetValue(key, out var value) || !IsPrepareSupersededByRow(key, batch, value))
                continue;
            prepared.Remove(key);
            _batchesByKey.Remove(key, batch);
            _changesBeside?.Remove((batch, key));
            NoteBatchSettledKey(batch, key);
            SettleReplayWorkOfPrepare(batch, key);
            // The batch's end can bring the value along, and it is not to be stored then.
            _backstoppedTerminals ??= [];
            if (!_backstoppedTerminals.TryGetValue(batch, out var settled))
                _backstoppedTerminals[batch] = settled = new(StringComparer.Ordinal);
            settled.Add(key);
        }
    }

    private bool HoldsPrepareOf(string key, bool onlyOfOtherShards) =>
        _pendingTx?.Any(batch => batch.Value.ContainsKey(key) && (!onlyOfOtherShards || IsPrepareOfOtherShards(batch.Key, key))) == true;

    /// <summary>Takes out the open CRDT changes of <paramref name="key"/> that were <paramref name="removed"/>. The row holds what removed them, or something newer.</summary>
    private void CancelChanges(string key, bool onlyOfOtherShards, Func<Guid, LwwValue<byte[]>, bool> removed, bool byABatch = false)
    {
        if (_pendingTxDeltas is null)
            return;
        foreach (var batch in _pendingTxDeltas.Keys)
        {
            if (IsCrdtChange(batch, key) && _pendingTx?.TryGetValue(batch, out var prepared) == true
                && prepared.TryGetValue(key, out var change) && removed(batch, change) && (!onlyOfOtherShards || IsPrepareOfOtherShards(batch, key)))
                CancelChange(batch, key, byABatch);
        }
    }

    private void CancelPrepare(Guid batch, string key, in LwwValue<byte[]> tombstone)
    {
        // The row takes the delete's stamp, so a plain value loses to it at the commit. A CRDT
        // change would be added with a new stamp; without its delta it is a plain value with an
        // old one.
        MergeIntoProjection(key, tombstone);
        // A plain value that is written over the delete replaced the change too, and the page of a copy has to say so.
        if (IsCrdtChange(batch, key))
            (_deletedCounters ??= []).Add(key);
        CancelChange(batch, key);
    }

    /// <summary>The CRDT changes of open batches that a delete or a plain value has removed. Their whole values are still staged.</summary>
    private HashSet<(Guid Batch, string Key)>? _cancelledChanges;

    private bool WasChangeCancelled(Guid batch, string key) => _cancelledChanges?.Contains((batch, key)) == true;

    private void ForgetCancelledChangesOf(Guid batch)
    {
        // Nearly every batch ends without one, and then without an allocation.
        if (_cancelledChanges is { Count: > 0 } changes)
            Forget(changes, batch);

        static void Forget(HashSet<(Guid Batch, string Key)> changes, Guid batch) => changes.RemoveWhere(change => change.Batch == batch);
    }

    /// <summary>
    /// What a batch has prepared, as another leaf gets it. A change that was removed here goes as a delete with its own stamp:
    /// what removed it is newer, and its whole value would be a plain one there, without a kind.
    /// </summary>
    private LwwValue<byte[]> AsHandedOn(Guid batch, string key, in LwwValue<byte[]> prepared) => WasChangeCancelled(batch, key)
        ? LwwValue<byte[]>.Tombstone(prepared.Timestamp) with { OriginClusterId = prepared.OriginClusterId, VectorClock = prepared.VectorClock, IsMigrated = prepared.IsMigrated }
        : prepared;

    private void CancelChange(Guid batch, string key, bool byABatch = false)
    {
        NoteBatchSettledKey(batch, key);
        if (byABatch && !_replayBarrierSatisfied)
            (_changesRemovedByBatches ??= []).Add((batch, key));
        if (_pendingTxDeltas?.TryGetValue(batch, out var deltas) == true && deltas.Remove(key))
        {
            (_cancelledChanges ??= []).Add((batch, key));
            SettleReplayWorkOfPrepare(batch, key);
            // The batch's end may still bring the change once more, and a later opening its prepare.
            RecordTerminalWitness(batch, key);
            NoteChangeSettled(batch, key, removed: true);
        }
    }

    /// <summary>
    /// Counts the recorded prepare as applied, in the turn that cancelled it: a snapshot taken from
    /// here on holds that, and must not name the prepare as missing, or an interrupted opening
    /// would take it from the leaf's row again.
    /// </summary>
    private void SettleReplayWorkOfPrepare(Guid batch, string key)
    {
        for (var i = (state.State.UnresolvedReplayWork?.Count ?? 0) - 1; i >= 0; i--)
        {
            var entry = state.State.UnresolvedReplayWork![i];
            if (entry.Mutation.IsPrepared && entry.Mutation.TransactionId == batch && entry.Mutation.Key == key)
                ResolveUnresolvedReplayWork(entry.Partition, entry.Offset);
        }
    }

    private bool IsCrdtTree => ResolveMergeMode() != LatticeMergeMode.LwwRegister;

    /// <summary>
    /// Whether the key holds a CRDT value. A tree declared for one refuses a caller's delete, so
    /// the rows that are deleted are mostly in trees that declare nothing.
    /// </summary>
    private bool IsCrdtRow(string key) =>
        Cache.GetMergeMode(key) is { } mode ? mode != LatticeMergeMode.LwwRegister : IsCrdtTree;

    /// <summary>
    /// How many of its commits the leaf holds back in the partition read last. A commit's record
    /// can lie below a delete's that the leaf applied first, and a CRDT change has to be added after
    /// that delete. The two were in flight at the same time, so few of this leaf's commits lie
    /// between them. Holding every commit would keep them, with their prepares, in the leaf's row
    /// until the end, and an opening that is cut off again and again would stop getting further.
    /// </summary>
    private const int RecentCommitsHeld = 64;

    /// <summary>Holds a commit back, behind those an interrupted opening had left in the leaf's row.</summary>
    private static void HoldRecentCommit(List<DeferredTerminal> recent, in DeferredTerminal commit, List<DeferredTerminal> held)
    {
        if (recent.Count == 0)
        {
            var partition = commit.Partition;
            recent.AddRange(held.Where(t => t.Partition == partition && t.Mutation.Kind == MutationKind.TxCommit));
            held.RemoveAll(t => t.Partition == partition && t.Mutation.Kind == MutationKind.TxCommit);
        }

        recent.Add(commit);
    }

    /// <summary>Applies the oldest commits held back, down to <see cref="RecentCommitsHeld"/> with the copies of them that were dropped.</summary>
    private async ValueTask ApplyCommitsPastWindowAsync(
        List<DeferredTerminal> recent, CopiesOfEnds copies, List<DeferredTerminal> held, DeferredOffsetLedger deferredOffsets)
    {
        while (recent.Count > 0 && recent.Count + copies.OfHeldCommits > RecentCommitsHeld)
        {
            copies.NoteCommitLeft(recent[0].Mutation.TransactionId);
            await ApplyOldestHeldCommitAsync(recent, held, deferredOffsets);
        }
    }

    private async Task ApplyOldestHeldCommitAsync(
        List<DeferredTerminal> recent, List<DeferredTerminal> held, DeferredOffsetLedger deferredOffsets)
    {
        var commit = recent[0];
        recent.RemoveAt(0);
        // Before it may have to wait: the batch whose delete or value has replaced a change of this one can end meanwhile.
        CancelChangesBelowLandedDeletes(commit.Mutation.TransactionId);
        using (LatticeApplyOffsetContext.BeginScope(commit.Partition, commit.Offset))
            CancelChangesBelowLandedValues(commit.Mutation.TransactionId);
        if (WaitsForDeleteItDoesNotName(commit.Mutation.TransactionId, held))
        {
            held.Add(commit);
            return;
        }

        SettleHeldRangeDeletesFor(commit.Mutation.TransactionId, held);
        CancelWaitingChangesBelowValuesOf(commit, held);
        NoteStampsBeforeEarlyCommit(commit.Mutation.TransactionId);
        using (LatticeApplyOffsetContext.BeginScope(commit.Partition, commit.Offset))
            await ApplyReplayMutationAsync(commit.Mutation);
        deferredOffsets.Resolve(commit.Partition, commit.Offset);
        ResolveUnresolvedReplayWork(commit.Partition, commit.Offset);
    }

    /// <summary>
    /// Settles the range deletes still held back on the keys of a batch whose commit is about to be
    /// applied, so that the order between the two is right although the deletes come later. What
    /// the batch then adds to a row is newer than such a delete, which leaves it alone.
    /// </summary>
    private void SettleHeldRangeDeletesFor(Guid batch, List<DeferredTerminal> held)
    {
        if (_pendingTx?.TryGetValue(batch, out var prepared) != true)
            return;

        for (var i = 0; i < held.Count; i++)
        {
            var delete = held[i].Mutation;
            if (!IsScoped(delete))
                continue;

            _appliesOtherShardsRecord = IsOtherShards(delete);
            var tombstone = LwwValue<byte[]>.Tombstone(delete.Timestamp) with
            {
                OriginClusterId = RowOrigin(delete.OriginClusterId),
                VectorClock = delete.VectorClock,
            };
            foreach (var (key, value) in prepared!)
            {
                var isChange = IsCrdtChange(batch, key);
                if (!delete.DeleteScope!.Covers(delete, key) || (!isChange && value.Timestamp >= delete.Timestamp))
                    continue;

                var hasRow = Cache.TryPeekRow(key, out var row, out _);
                if (_appliesOtherShardsRecord && (hasRow ? IsOutOfReach(delete, key) : !IsPrepareOfOtherShards(batch, key)))
                    continue;
                if (WasSettledBefore(delete, batch, key, value))
                    CancelPrepare(batch, key, MarkedAsItsRow(key, delete, tombstone));
                else if (!isChange || !hasRow || row.Timestamp < delete.Timestamp)
                    MergeIntoProjection(key, MarkedAsItsRow(key, delete, tombstone));
            }

            _appliesOtherShardsRecord = false;
        }
    }

    /// <summary>
    /// The order pass 2 applies the held-back records in: range deletes that say which batches were open first, and last the ends
    /// that another shard has logged for a batch of this one. They find nothing to do if this shard's own was read too.
    /// </summary>
    private List<DeferredTerminal> InApplyOrder(List<DeferredTerminal> held)
    {
        int Place(DeferredTerminal t) => IsScoped(t.Mutation) ? 0 : IsOtherShardsCopyOfEnd(t.Mutation) ? 2 : 1;
        return held.Exists(t => Place(t) != 1) ? [.. held.OrderBy(Place)] : held;
    }

    /// <summary>
    /// Whether <paramref name="end"/> was logged by another shard, and this leaf has a prepare of the batch from its own shard. A batch over
    /// several shards has an end in the log of each, and every leaf reads them all. Only its own shard's stands where the leaf heard of it,
    /// among the ends of the other batches (issue #7190). What was prepared on another shard, before the key came here, goes by the
    /// ends as they are read.
    /// </summary>
    private bool IsOtherShardsCopyOfEnd(in LatticeMutation end)
    {
        if (end.Kind is not (MutationKind.TxCommit or MutationKind.TxAbort) || !IsOtherShards(end)
            || _pendingTx?.TryGetValue(end.TransactionId, out var prepared) != true)
            return false;
        // Asked for every end that is read, so without a closure.
        foreach (var key in prepared!.Keys)
        {
            if (!IsPrepareOfOtherShards(end.TransactionId, key))
                return true;
        }

        return false;
    }

    /// <summary>
    /// By key, when the batch ended whose plain value was applied last, and when it had prepared that, while a leaf applies what it has read. Only for
    /// keys that another batch changes too.
    /// </summary>
    private Dictionary<string, (HybridLogicalClock EndedAt, HybridLogicalClock PreparedAt)>? _endsOfPlainValues;

    /// <summary>
    /// Call before an <paramref name="end"/> that is read is applied. If only another shard's copy of it is left, its place among the other ends
    /// is not known: its own shard's log can be trimmed past the own one, and the key's not yet. The time tells then. A batch that ended before
    /// the plain value that is in the row, or under it, has been replaced by that. One that ended later counts, and so does a change that was prepared after
    /// a batch's value, whichever of the two ended first.
    /// </summary>
    private void CancelChangesReplacedAfterEnd(in LatticeMutation end)
    {
        if (end.Kind != MutationKind.TxCommit || end.Timestamp == default || _pendingTx?.TryGetValue(end.TransactionId, out var prepared) != true)
            return;
        var (batch, endedAt) = (end.TransactionId, end.Timestamp);
        var isCopy = IsOtherShardsCopyOfEnd(end);
        foreach (var (key, value) in prepared!)
        {
            // Another cluster's stamps are from another clock.
            if (value.IsTombstone || !string.IsNullOrEmpty(value.OriginClusterId))
                continue;
            if (!IsCrdtChange(batch, key))
            {
                if (_batchesByKey.Of(key) is { Count: > 1 })
                    (_endsOfPlainValues ??= new(StringComparer.Ordinal))[key] = (endedAt, value.Timestamp);
                continue;
            }

            // So it is with a change that only the shard the key came from has logged: a batch's value that was passed on names nothing.
            if (!(isCopy || IsPrepareOfOtherShards(batch, key)) || endedAt <= value.Timestamp)
                continue;
            var replaced = Cache.TryPeekRow(key, out var row, out _) && HasReplacedWhatIsOlder(key, row) && string.IsNullOrEmpty(row.OriginClusterId)
                ? row.Timestamp : NotedDeleteUnder(key);
            if (replaced is { } at && !(DeleteNamedBy(batch, key) >= at)
                && (endedAt < at || (_endsOfPlainValues?.TryGetValue(key, out var plain) == true && endedAt < plain.EndedAt && value.Timestamp < plain.PreparedAt)))
                CancelChange(batch, key);
        }
    }

    /// <summary>
    /// The copies of ends in the partition that is applied while it is read, until this shard's own end of the batch is read there.
    /// Shards that share a partition write theirs next to each other, so few wait at a time. More would fill the leaf's row, and an opening
    /// that is cut off again and again would stop getting further.
    /// </summary>
    private sealed class CopiesOfEnds
    {
        private readonly Dictionary<Guid, List<DeferredTerminal>> _waiting = [];
        private readonly HashSet<Guid> _ownRead;
        private readonly Dictionary<Guid, int> _ofHeldCommits = [];

        /// <summary>
        /// How many copies of the commits that are held back now have been dropped. They count for <see cref="RecentCommitsHeld"/>, which bounds the
        /// stretch of the log that is read before the first of them is applied: an opening that is cut off sooner keeps nothing.
        /// </summary>
        internal int OfHeldCommits { get; private set; }

        /// <summary>Takes the copies that an earlier opening has left in <paramref name="partition"/> out of <paramref name="held"/>.</summary>
        internal CopiesOfEnds(int partition, List<DeferredTerminal> held, Func<LatticeMutation, bool> isCopy)
        {
            _ownRead = [.. held.Where(end => end.Mutation.Kind is MutationKind.TxCommit or MutationKind.TxAbort && !isCopy(end.Mutation)).Select(static end => end.Mutation.TransactionId)];
            foreach (var copy in held.Where(end => end.Partition == partition && isCopy(end.Mutation)))
                Hold(copy);
            held.RemoveAll(end => end.Partition == partition && _waiting.TryGetValue(end.Mutation.TransactionId, out var copies) && copies.Contains(end));
        }

        /// <summary>Whether this shard's own end of the batch is held back or applied, so that a copy has nothing to add.</summary>
        internal bool IsNeedless(Guid batch) => _ownRead.Contains(batch);

        internal void Hold(in DeferredTerminal copy)
        {
            if (!_waiting.TryGetValue(copy.Mutation.TransactionId, out var copies))
                _waiting[copy.Mutation.TransactionId] = copies = [];
            copies.Add(copy);
        }

        /// <summary>This shard's own end of an open batch is read. Returns the copies that waited for it.</summary>
        internal List<DeferredTerminal>? NoteOwnRead(Guid batch)
        {
            _ownRead.Add(batch);
            return _waiting.Remove(batch, out var copies) ? copies : null;
        }

        internal void NoteCommitHeld(Guid batch) => _ofHeldCommits[batch] = 0;

        internal void NoteDropped(Guid batch, int copies = 1)
        {
            if (!_ofHeldCommits.TryGetValue(batch, out var known))
                return;
            _ofHeldCommits[batch] = known + copies;
            OfHeldCommits += copies;
        }

        internal void NoteCommitLeft(Guid batch)
        {
            if (_ofHeldCommits.Remove(batch, out var copies))
                OfHeldCommits -= copies;
        }

        internal IEnumerable<DeferredTerminal> StillWaiting => _waiting.Values.SelectMany(static copies => copies);
    }

    private static bool IsScoped(in LatticeMutation mutation) => mutation.DeleteScope is not null;
}
