using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The prepares of open batches whose keys have gone to another leaf (issue #7131). A division moves the rows and leaves the prepares
/// here, and a copy of the tree is given them by this leaf. What was deleted since is known only where the key is now. The copy does not hear of it
/// either: it gets live rows and open prepares, and no deletes. So it would bring back what a batch had changed or written before the delete.
/// <para>
/// Before this leaf hands such prepares out it asks the leaf that has the key, as a read does. That leaf answers by the rule that holds when the
/// batch ends: a change that is over there is not added any more, and a value does not come back over a newer delete. Nothing has to be kept here, so it is
/// the same after this leaf has opened again.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// Takes out the changes of open batches that are over where their keys are now, and returns the prepared values that a newer delete has
    /// replaced there. <see langword="null"/>, and no call, if no key of an open prepare has moved.
    /// </summary>
    private async Task<HashSet<(Guid Batch, string Key)>?> SettlePreparesOfMovedKeysAsync(Func<string, bool> isAsked)
    {
        Dictionary<GrainId, (List<Guid> Batches, List<string> Keys, List<HybridLogicalClock?> ValuesPreparedAt)>? moved = null;
        foreach (var (batch, prepares) in _pendingTx!)
        {
            foreach (var (key, prepared) in prepares)
            {
                var isChange = HasChange(batch, key);
                if (prepared.IsTombstone || WasChangeCancelled(batch, key) || !isAsked(key) || (!isChange && !IsPrepareStampOriginal(batch, key))
                    || Cache.ContainsKey(key) || !TryResolveMovedReadTarget(key, out var target))
                    continue;
                moved ??= [];
                if (!moved.TryGetValue(target, out var asked))
                    moved[target] = asked = ([], [], []);
                asked.Batches.Add(batch);
                asked.Keys.Add(key);
                asked.ValuesPreparedAt.Add(isChange ? null : prepared.Timestamp);
            }
        }

        HashSet<(Guid, string)>? replaced = null;
        foreach (var (target, (batches, keys, valuesPreparedAt)) in moved ?? [])
        {
            List<bool> removed;
            try
            {
                removed = await grainFactory.GetGrain<IBPlusLeafGrain>(target).AreRemovedByDeletesAsync(batches, keys, valuesPreparedAt);
            }
            catch (Exception fault) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(fault))
            {
                // A leaf of v10.6.0 cannot tell.
                continue;
            }

            for (var i = 0; i < keys.Count; i++)
            {
                // The batch can have ended here meanwhile.
                if (!removed[i] || _pendingTx?.TryGetValue(batches[i], out var open) != true || !open!.ContainsKey(keys[i]))
                    continue;
                if (valuesPreparedAt[i] is null)
                    CancelChange(batches[i], keys[i], byABatch: true);
                else
                    (replaced ??= []).Add((batches[i], keys[i]));
            }
        }

        return replaced;
    }

    /// <inheritdoc />
    public async Task<List<bool>> AreRemovedByDeletesAsync(List<Guid> batches, List<string> keys, List<HybridLogicalClock?> valuesPreparedAt)
    {
        ArgumentNullException.ThrowIfNull(batches);
        ArgumentNullException.ThrowIfNull(keys);
        ArgumentNullException.ThrowIfNull(valuesPreparedAt);
        await AwaitReplayBarrierAsync();
        EnsureInternalOrigin(LatticeOperation.Read);
        await EnsureTerminalWitnessHydratedAsync();

        var removed = new List<bool>(keys.Count);
        Dictionary<GrainId, List<int>>? moved = null;
        for (var i = 0; i < keys.Count; i++)
        {
            removed.Add(IsRemovedByDelete(batches[i], keys[i], valuesPreparedAt[i]));
            if (!Cache.ContainsKey(keys[i]))
                NoteMovedRawRead(keys[i], i, ref moved);
        }

        foreach (var (target, indices) in moved ?? [])
        {
            var there = await grainFactory.GetGrain<IBPlusLeafGrain>(target).AreRemovedByDeletesAsync(
                indices.ConvertAll(i => batches[i]), indices.ConvertAll(i => keys[i]), indices.ConvertAll(i => valuesPreparedAt[i]));
            for (var i = 0; i < indices.Count; i++)
                removed[indices[i]] = there[i];
        }

        return removed;
    }

    private bool IsRemovedByDelete(Guid batch, string key, HybridLogicalClock? valuePreparedAt)
    {
        if (!Cache.TryGetRow(key, out var row) || !row.IsTombstone)
            return false;
        if (valuePreparedAt is { } at)
            return row.Timestamp >= at;
        // An ordinary delete does not take an open change out: the batch is not over for the key then. It can also have changed the key here once more.
        return IsOverForGood(batch, key) && !HasChange(batch, key);
    }
}
