using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A batch writes a counter, set or map as a plain value, and an older batch changes it. The prepares decide, as they do for a batch's delete
/// (<see cref="IsBeforeBatchDelete(HybridLogicalClock?, in LwwValue{byte[]}, in LwwValue{byte[]})"/>): the change goes, whenever that is confirmed. So the
/// result does not depend on the order in which a leaf hears of the ends. v10.6.0 reads the same.
/// <para>
/// Not in a tree that declares a CRDT kind. There a change counts that is confirmed after the value, as it did.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    private bool GoesByPrepares(Guid batch, string key) => OrderOfValue(batch, key) == BatchValueOrder.ByPrepares;

    /// <summary>
    /// The keys whose older changes go with the values of <paramref name="batch"/>, which ends now. Call before its prepares are drained: they say it. Nearly always
    /// no change is open, and then <see langword="null"/>.
    /// </summary>
    private HashSet<string>? KeysWithoutOlderChangesAfter(Guid batch)
    {
        if ((_pendingTxDeltas is not { Count: > 0 } && _preparesBeingLogged is not { Count: > 0 } && _preparesOpenElsewhere is not { Count: > 0 })
            || _pendingTx?.TryGetValue(batch, out var prepared) != true)
            return null;
        HashSet<string>? keys = null;
        foreach (var (key, value) in prepared!)
        {
            // A change that was removed is staged as its whole value still. That is no value of the batch.
            if (!value.IsTombstone && !IsCrdtChange(batch, key) && !WasChangeCancelled(batch, key) && GoesByPrepares(batch, key))
                (keys ??= new(StringComparer.Ordinal)).Add(key);
        }

        return keys;
    }

    /// <summary>
    /// The deletes and values of <paramref name="key"/> by batches that have not ended here, as far as they remove every change with an older prepare.
    /// </summary>
    private IEnumerable<(Guid Batch, LwwValue<byte[]> Prepared, bool IsOtherShards)> OpenRemovalsOf(string key)
    {
        foreach (var open in OpenDeletesOf(key))
            yield return open;

        foreach (var batch in _batchesByKey.Of(key) ?? [])
        {
            if (_pendingTx!.GetValueOrDefault(batch)?.TryGetValue(key, out var value) == true && !value.IsTombstone && !IsCrdtChange(batch, key) && !WasChangeCancelled(batch, key)
                && GoesByPrepares(batch, key))
                yield return (batch, value, IsPrepareOfOtherShards(batch, key));
        }

        // Only the leaf the key came from has these prepares.
        foreach (var ((batch, of), at) in _replacementsOpenElsewhere ?? [])
        {
            if (of == key && _pendingTx?.GetValueOrDefault(batch)?.ContainsKey(key) != true && _preparesOpenElsewhere?.GetValueOrDefault((batch, key)).Deletes != true && GoesByPrepares(batch, key))
                yield return (batch, new() { Timestamp = at }, false);
        }
    }

    /// <summary>
    /// A batch ends, and <paramref name="ended"/> is its delete or its value: the older changes that are still open do not count any more, here or on the leaf
    /// the key came from.
    /// </summary>
    private void CancelOlderChanges(string key, LwwValue<byte[]> ended, bool isOtherShards)
    {
        CancelChanges(key, onlyOfOtherShards: isOtherShards, (batch, change) => IsBeforeBatchDelete(batch, key, change, ended), byABatch: true);
        if (!isOtherShards && _preparesBeingLogged is { Count: > 0 } logged)
        {
            foreach (var prepare in logged)
                prepare.NoteDeletedMeanwhile(key, ended);
        }

        SettleBatchesOpenElsewhereBefore(key, ended);
    }
}
