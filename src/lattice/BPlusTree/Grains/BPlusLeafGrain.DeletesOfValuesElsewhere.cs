using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A delete of a key whose value a confirmed batch has not brought here yet (issue #7136). The leaf the key came from has
/// the prepare and passes the value on when the batch ends, which would bring the key back after the delete.
/// <para>
/// The batch is decided, so all that it has for the key comes before the delete. This leaf need not have the value for
/// that: it logs the delete, also without a row, and what the batch brings later is not taken any more. Nothing is asked of the other
/// leaf, which may be of an older build, or gone, or wait for this one.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// The keys from <paramref name="startInclusive"/> to <paramref name="endExclusive"/>, or the one key without an end, that
    /// a committed batch has a value for that is not here, with these batches. <see langword="null"/> for none, and
    /// without a call if the leaf waits for nothing. A replicated delete has its place by
    /// its stamp, and one repeated under an idempotency key does not reach what was prepared after it.
    /// </summary>
    private ValueTask<Dictionary<string, List<Guid>>?> ConfirmedElsewhereAsync(string startInclusive, string? endExclusive) =>
        !HasMarkers ? default : ConfirmedElsewhereAsync(startInclusive, key => endExclusive is null
            ? key == startInclusive
            : string.CompareOrdinal(key, startInclusive) >= 0 && string.CompareOrdinal(key, endExclusive) < 0);

    /// <summary>
    /// The same for a plain write of <paramref name="key"/> that is about to get its stamp (issue #7131). It replaces such a value as it replaces one that is here.
    /// Without a call, and without an allocation, unless a batch is known for this very key only by its name.
    /// </summary>
    private ValueTask<Dictionary<string, List<Guid>>?> ConfirmedElsewhereBeforeWriteAsync(string key) =>
        HasMarkers && TryGetShadowedSagas(key, out _) ? ConfirmedElsewhereAsync(key, endExclusive: null) : default;

    /// <summary>The same for all of <paramref name="entries"/>. Asks once.</summary>
    private ValueTask<Dictionary<string, List<Guid>>?> ConfirmedElsewhereBeforeWriteAsync(List<KeyValuePair<string, byte[]>> entries)
    {
        if (!HasMarkers || LatticePreparedContext.Current)
            return default;
        HashSet<string> marked = new(entries.Select(static entry => entry.Key).Where(key => TryGetShadowedSagas(key, out _)), StringComparer.Ordinal);
        return marked.Count == 0 ? default : ConfirmedElsewhereAsync(marked.First(), marked.Contains);
    }

    /// <summary>
    /// The same before the rows of another tree are merged in, which bring their stamps. The batches that are decided as committed and change one of the keys are applied first, and then the
    /// stamps decide: a newer row replaces the change, and an older one loses to it. What was prepared after the row is not named.
    /// </summary>
    private async ValueTask<Dictionary<string, List<Guid>>?> ConfirmBeforeMergeAsync(Dictionary<string, LwwValue<byte[]>> entries)
    {
        if (_pendingTxDeltas is { Count: > 0 } && entries.Keys.Aggregate((Dictionary<Guid, string>?)null, ChangingBatches) is { } open)
            await ApplyDecidedChangesAsync(open);
        if (!HasMarkers || entries.Keys.FirstOrDefault(key => TryGetShadowedSagas(key, out _)) is not { } marked || await ConfirmedElsewhereAsync(marked, entries.ContainsKey) is not { } confirmed)
            return null;
        foreach (var (key, batches) in confirmed)
        {
            if (batches.RemoveAll(batch => !(PreparedElsewhereAt(batch, key) < entries[key].Timestamp)) > 0 && batches.Count == 0)
                confirmed.Remove(key);
        }

        return confirmed;
    }

    private async ValueTask<Dictionary<string, List<Guid>>?> ConfirmedElsewhereAsync(string named, Func<string, bool> reaches)
    {
        // The tree gives all leaves of a range delete the same stamp, but has just made it.
        var sent = LatticeHlcOverrideContext.Current;
        if (!HasMarkers || (sent is not null && !LatticeFreshStampContext.IsActive))
            return null;

        await EnsureTerminalWitnessHydratedAsync();
        (string Key, Guid Batch)[] awaited = [.. Markers()
            .Where(open => reaches(open.Key))
            .SelectMany(static open => open.Value.Select(batch => (open.Key, batch)))
            .Where(open => AwaitsValue(open.batch, open.Key) && !(sent is { } stamp && PreparedElsewhereAt(open.batch, open.Key) > stamp))
            .Distinct()];

        Dictionary<string, List<Guid>>? confirmed = null;
        var statuses = await StatusesBeforeWriteAsync([.. awaited.Select(static open => open.Batch).Distinct()], named);
        foreach (var (key, batch) in awaited)
        {
            var status = statuses.GetValueOrDefault(batch);
            // As for a read: such a batch brings nothing, and its end need not come here.
            if (status == TxStatus.Aborted)
                ClearSagaShadow(batch);
            if (status != TxStatus.Committed)
                continue;
            confirmed ??= new(StringComparer.Ordinal);
            if (!confirmed.TryGetValue(key, out var batches))
                confirmed[key] = batches = [];
            batches.Add(batch);
            if (RemovalElsewhereAt(batch, key) is { } at)
                SettleBatchesOpenElsewhereBefore(key, LwwValue<byte[]>.Tombstone(at));
        }

        return confirmed;
    }

    /// <summary>Without the values nobody can tell whether a condition holds. The caller asks again.</summary>
    private StaleShardRoutingException MissingBeforeDeciding(Dictionary<string, List<Guid>> confirmed)
    {
        foreach (var batch in confirmed.Values.SelectMany(static batches => batches).Distinct())
            NoteMissingValue(batch);
        return new(-1, -1, -1);
    }

    /// <summary>When the batch prepared a delete of the key on the leaf it came from, or a value that goes by the prepares. What was prepared there before that is gone with it.</summary>
    private HybridLogicalClock? RemovalElsewhereAt(Guid batch, string key) =>
        _preparesOpenElsewhere?.TryGetValue((batch, key), out var prepared) == true && prepared.Deletes ? prepared.At
        : _replacementsOpenElsewhere?.TryGetValue((batch, key), out var at) == true && GoesByPrepares(batch, key) ? at : null;

    /// <summary>When the batch prepared the key on the leaf it came from, if that leaf has told.</summary>
    private HybridLogicalClock? PreparedElsewhereAt(Guid batch, string key) =>
        _preparesOpenElsewhere?.TryGetValue((batch, key), out var prepared) == true ? prepared.At : ShadowMarkerStamp(key, batch);

    /// <summary>Whether one of the <paramref name="confirmed"/> batches still brings a value for the key, and not a delete.</summary>
    private bool BringsValue(string key, List<Guid>? confirmed) =>
        confirmed?.Exists(batch => AwaitsValue(batch, key)
            && !(_preparesOpenElsewhere?.TryGetValue((batch, key), out var prepared) == true && prepared.Deletes)) == true;

    /// <summary>
    /// Call in the turn that stores the logged delete, or a snapshot could have the one without the other. <see langword="false"/> if a batch's value has come meanwhile, or the key
    /// has gone to another leaf: then the delete has to be made again there.
    /// </summary>
    private bool SettleWithDelete(string key, List<Guid> confirmed)
    {
        var isDeleted = DeclaresKey(key);
        foreach (var batch in confirmed)
        {
            if (IsTerminalWitnessed(batch, key))
                isDeleted &= !Cache.TryPeekRow(key, out var row, out _) || row.IsTombstone;
            else if (DeclaresKey(key))
                SettleElsewhere(batch, key);
        }

        return isDeleted;
    }

    /// <summary>
    /// The same for a replayed <paramref name="delete"/>, or a plain write. A batch that had prepared the key before it, and that it does not name
    /// as open, was settled with it. This leaf may have stopped before it had stored that.
    /// </summary>
    private void SettleElsewhereBefore(in LatticeMutation delete)
    {
        if (IsOtherShards(delete))
            return;
        foreach (var (key, batches) in Markers().ToArray())
        {
            if (!DeclaresKey(key) || !delete.DeleteScope!.Covers(delete, key))
                continue;
            foreach (var batch in batches.ToArray())
            {
                if (PreparedElsewhereAt(batch, key) < delete.Timestamp && _pendingTx?.GetValueOrDefault(batch)?.ContainsKey(key) != true
                    && delete.DeleteScope.OpenBatches?.AsSpan().Contains(batch) != true)
                    SettleElsewhere(batch, key);
            }
        }
    }

    /// <summary>
    /// Call once an opening has applied the ends it knows. A change that is open elsewhere and was prepared before the delete or value
    /// of a committed batch never counts, and the leaf may have dropped it already without a trace in its snapshot.
    /// </summary>
    private async Task SettleBeforeDecidedDeletesElsewhereAsync()
    {
        if (_preparesOpenElsewhere is not { Count: > 0 } known)
            return;
        var removals = known.Where(static one => one.Value.Deletes).Select(static one => (one.Key.Batch, one.Key.Key, one.Value.At))
            .Concat((_replacementsOpenElsewhere ?? Enumerable.Empty<KeyValuePair<(Guid Batch, string Key), HybridLogicalClock>>()).Where(one => GoesByPrepares(one.Key.Batch, one.Key.Key)).Select(static one => (one.Key.Batch, one.Key.Key, At: one.Value))).Distinct().ToArray();
        foreach (var (batch, key, at) in removals)
        {
            if (!_preparesOpenElsewhere!.Any(open => !open.Value.Deletes && open.Key.Key == key && open.Value.At < at))
                continue;
            try
            {
                if (await ResolvePendingStatusForTerminalAsync(batch) == TxStatus.Committed)
                    SettleBatchesOpenElsewhereBefore(key, LwwValue<byte[]>.Tombstone(at));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // Without the answer the changes stay open, as they were.
            }
        }
    }

    /// <summary>What the batch still brings for the key from another leaf is not taken any more, and with a delete nor is what came before it.</summary>
    private void SettleElsewhere(Guid batch, string key)
    {
        if (_preparesOpenElsewhere?.TryGetValue((batch, key), out var prepared) == true && prepared.Deletes)
        {
            NoteBatchSettledKey(batch, key);
            var delete = LwwValue<byte[]>.Tombstone(prepared.At);
            CancelChanges(key, onlyOfOtherShards: false, (other, change) => IsBeforeBatchDelete(other, key, change, delete), byABatch: true);
            SettleBatchesOpenElsewhereBefore(key, delete);
        }

        RecordTerminalWitness(batch, key);
        NoteBatchSettledKey(batch, key);
        // This leaf may still read its prepare, wherever that stands.
        KeepSettledChange(batch, key, long.MaxValue);
    }
}
