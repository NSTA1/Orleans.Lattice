namespace Orleans.Lattice.BPlusTree.Grains;

internal sealed partial class BPlusLeafGrain
{
    /// <inheritdoc />
    /// <remarks>
    /// While nobody can say how a key's batch ended, the key has no row here, where a read by key refuses. Views, tree copies
    /// and replication exports ask for many keys at once, and one such batch must not stop them.
    /// </remarks>
    public async Task<List<LwwEntry?>> GetVisibleRawEntriesAsync(List<string> keys)
    {
        await AwaitReplayBarrierAsync();
        ArgumentNullException.ThrowIfNull(keys);
        EnsureInternalOrigin(LatticeOperation.Read);

        var (outcomes, pendingKeys) = await SnapshotPendingForReadAsync();
        var result = new List<LwwEntry?>(keys.Count);
        Dictionary<GrainId, List<int>>? moved = null;
        foreach (var key in keys)
        {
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
                if (visibility != PendingReadOutcome.FallThroughToPreSaga)
                    await ThrowIfOtherValueIsMissingAsync(key, pending.txid, pending.value, isShown: true);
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
                if (TryResolveMovedReadTarget(key, out _))
                    NoteMovedRawRead(key, result.Count, ref moved);
                else
                    await ThrowIfCommittedValueIsMissingAsync(key, found: false, row);
                result.Add(null);
                continue;
            }

            if (TryGetMarkersAgainst(key, found: true, row, out var shadowSagas)
                && !await IsShadowedReadSafeAsync(key, row.Timestamp, shadowSagas))
            {
                throw new StaleShardRoutingException(-1, -1, -1);
            }

            result.Add(new LwwEntry(key, row, Cache.GetMergeMode(key)));
        }

        if (moved is not null)
        {
            await FillMovedRawReadsAsync(keys, result, moved, visible: true);
        }

        return result;
    }
}
