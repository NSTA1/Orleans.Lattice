using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// What a read or a copy gets for a CRDT value while a batch's change of it is decided and its end has not arrived
/// here. The batch brings the value along as it was when the change was staged, without what was added or deleted
/// since. So the leaf shows what the commit will leave: its row now, with the change.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    private bool HasChange(Guid batch, string key) =>
        _pendingTxDeltas?.TryGetValue(batch, out var deltas) == true && deltas.ContainsKey(key);

    /// <summary>Whether the change can be added here. Without a shape for its kind the commit fails, and a read shows the value it brought, as over a value of another kind, and in a tree of whole values.</summary>
    private bool CanShowChange(Guid batch, string key) =>
        WillAddChange(batch, key) && state.State.TreeId is { Length: > 0 } treeId
        && ResolveCrdtShapeRegistry().TryGet(LogicalTreeId(treeId), _pendingTxDeltas![batch][key].Mode) is not null
        && !IsOverAnotherValue(key, _pendingTxDeltas![batch][key].Mode);

    /// <summary>
    /// <paramref name="prepared"/> of a committed batch as its commit will leave it. Changes of other committed batches
    /// that wait here are in it as well.
    /// </summary>
    private async ValueTask<LwwValue<byte[]>> AsCommittedAsync(string key, Guid batch, LwwValue<byte[]> prepared)
    {
        if (!CanShowChange(batch, key))
            return prepared;

        // Of the batches that delete the key only those that are decided count: an older change is gone with them.
        List<Guid> committed = [batch];
        Dictionary<Guid, TxStatus> outcomes = [];
        foreach (var (other, held) in _pendingTx!.ToArray())
        {
            if (other != batch && held.TryGetValue(key, out var value) && (value.IsTombstone || HasChange(other, key)))
                outcomes[other] = await ResolvePendingStatusAsync(other, key);
        }

        var view = new TxDecisionView(outcomes);
        foreach (var other in outcomes.Keys)
        {
            if (view.Resolve(other) == TxStatus.Committed && HasChange(other, key) && _pendingTx!.TryGetValue(other, out var held)
                && !IsDeletedByDecidedBatch(other, key, held[key], view))
                committed.Add(other);
        }

        // A division leaves the prepare here when it moves the row.
        LwwValue<byte[]>? moved = null;
        if (!Cache.TryGetRow(key, out _) && TryResolveMovedReadTarget(key, out var target))
            moved = (await grainFactory.GetGrain<IBPlusLeafGrain>(target).GetRawEntryAsync(key))?.ToLwwValue();
        return WithChanges(key, prepared, committed, moved);
    }

    /// <summary>The same for a read of several keys, each with the batch that decides it.</summary>
    private async ValueTask ShowAsCommittedAsync(
        Dictionary<string, (Guid txid, LwwValue<byte[]> value)> pendingKeys, Dictionary<Guid, TxStatus> outcomes)
    {
        if (_pendingTxDeltas is not { Count: > 0 })
            return;

        var view = new TxDecisionView(outcomes);
        List<string>? changed = null;
        Dictionary<GrainId, List<string>>? elsewhere = null;
        foreach (var (key, (batch, _)) in pendingKeys)
        {
            if (!CanShowChange(batch, key) || view.Resolve(batch) != TxStatus.Committed)
                continue;

            (changed ??= []).Add(key);
            if (Cache.TryGetRow(key, out _) || !TryResolveMovedReadTarget(key, out var target))
                continue;
            elsewhere ??= [];
            if (!elsewhere.TryGetValue(target, out var keys))
                elsewhere[target] = keys = [];
            keys.Add(key);
        }

        var moved = new Dictionary<string, LwwValue<byte[]>>(StringComparer.Ordinal);
        foreach (var (target, keys) in elsewhere ?? [])
        {
            var rows = await grainFactory.GetGrain<IBPlusLeafGrain>(target).GetRawEntriesAsync(keys);
            for (var i = 0; i < keys.Count; i++)
            {
                if (rows[i] is { } row)
                    moved[keys[i]] = row.ToLwwValue();
            }
        }

        foreach (var key in changed ?? [])
        {
            var (batch, prepared) = pendingKeys[key];
            var committed = (_pendingTxDeltas?.Keys ?? Enumerable.Empty<Guid>()).Where(other => view.Resolve(other) == TxStatus.Committed
                && !(_pendingTx?.TryGetValue(other, out var held) == true && held.TryGetValue(key, out var change) && IsDeletedByDecidedBatch(other, key, change, view)));
            pendingKeys[key] = (batch, WithChanges(key, prepared, committed, moved.TryGetValue(key, out var row) ? row : null));
        }
    }

    /// <summary>
    /// The row of <paramref name="key"/>, or the one that has <paramref name="moved"/>, with the changes of
    /// <paramref name="batches"/> that still wait here. One whose end has arrived meanwhile is in the row.
    /// </summary>
    private LwwValue<byte[]> WithChanges(string key, in LwwValue<byte[]> prepared, IEnumerable<Guid> batches, LwwValue<byte[]>? moved)
    {
        LwwValue<byte[]>? row = Cache.TryGetRow(key, out var held) ? held : moved;
        var value = row is { IsTombstone: false } live ? live.Value : null;
        var changes = 0;
        foreach (var batch in batches)
        {
            if (_pendingTxDeltas?.TryGetValue(batch, out var deltas) != true || !deltas!.TryGetValue(key, out var change))
                continue;
            value = AddChange(key, change.Delta, change.Mode, value);
            changes++;
        }

        if (changes == 0)
            return row ?? prepared;
        var stamp = row is { } newer && newer.Timestamp >= prepared.Timestamp
            ? TreeShardConsolidationGrain.JustAbove(newer.Timestamp)
            : prepared.Timestamp;
        return prepared with { Value = value, Timestamp = stamp };
    }

    /// <summary>What a copy of a key with such a change says of the deletes under it (see <see cref="LwwEntry.DeletedUpTo"/>).</summary>
    private LwwEntry ToCopiedEntry(string key, Guid batch, in LwwValue<byte[]> shown)
    {
        var hasRow = Cache.TryGetRow(key, out var row);
        if (!HasChange(batch, key) && hasRow && row.Timestamp == shown.Timestamp)
            return new LwwEntry(key, shown, Cache.GetMergeModeWithoutHydrating(key)) { DeletedUpTo = DeletedUpTo(key, row), OpenChanges = OpenChangesToName(key), OpenReplacements = OpenReplacementsToName(key) };
        if (!HasChange(batch, key) || !hasRow)
            return new LwwEntry(key, shown);
        return new LwwEntry(key, shown, _pendingTxDeltas![batch][key].Mode)
        {
            DeletedUpTo = row.IsTombstone ? row.Timestamp : DeletedUpTo(key, row),
        };
    }
}
