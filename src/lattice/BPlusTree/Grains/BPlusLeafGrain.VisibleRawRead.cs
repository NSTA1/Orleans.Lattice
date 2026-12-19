namespace Orleans.Lattice.BPlusTree.Grains;

internal sealed partial class BPlusLeafGrain
{
    /// <inheritdoc />
    public async Task<List<LwwEntry?>> GetVisibleRawEntriesAsync(List<string> keys)
    {
        await AwaitReplayBarrierAsync();
        ArgumentNullException.ThrowIfNull(keys);
        EnsureInternalOrigin(LatticeOperation.Read);

        var (outcomes, pendingKeys) = await SnapshotPendingForReadAsync();
        var result = new List<LwwEntry?>(keys.Count);
        Dictionary<GrainId, List<int>>? moved = null;
        for (var i = 0; i < keys.Count; i++)
        {
            var key = keys[i];
            if (IsKeyMovedAway(key))
            {
                throw new StaleShardRoutingException(-1, -1, -1);
            }

            if (pendingKeys.TryGetValue(key, out var pending))
            {
                var status = ResolveReadOutcome(outcomes, pending.txid, pendingKeys.Count);
                // Metadata readers need committed tombstones and expired rows too.
                var visibility = AtomicVisibilityGate.ResolveKey(
                    status, IsRecentlyTerminal(pending.txid), preparedHiddenByTombstoneOrExpiry: false);
                if (visibility == PendingReadOutcome.SurfacePrepared)
                {
                    result.Add(new LwwEntry(key, pending.value));
                    continue;
                }

                if (visibility == PendingReadOutcome.Hidden)
                {
                    result.Add(null);
                    continue;
                }
            }

            if (!Cache.TryGetRow(key, out var row))
            {
                result.Add(null);

                // Issue #5847: a key this leaf has handed to a sibling that routing still sends here.
                if (TryResolveMovedKeyTarget(key, out var movedTo))
                {
                    AddMovedKey(ref moved, movedTo, i);
                }

                continue;
            }

            if (row.IsMigrated && TryGetShadowedSagas(key, out var shadowSagas)
                && !await IsShadowedReadSafeAsync(key, row.Timestamp, shadowSagas))
            {
                throw new StaleShardRoutingException(-1, -1, -1);
            }

            result.Add(new LwwEntry(key, row, Cache.GetMergeMode(key)));
        }

        if (moved is not null)
        {
            foreach (var (movedTo, indices) in moved)
            {
                var forwarded = await MovedKeyLeaf(movedTo).GetVisibleRawEntriesAsync(indices.ConvertAll(i => keys[i]));
                for (var j = 0; j < indices.Count; j++)
                {
                    result[indices[j]] = forwarded[j];
                }
            }
        }

        return result;
    }
}
