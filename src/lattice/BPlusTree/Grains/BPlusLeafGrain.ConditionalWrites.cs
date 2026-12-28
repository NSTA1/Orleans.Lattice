using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// What a conditional write decides on. It must see a key as a read does: a batch that has the key
/// prepared and is not decided yet is invisible to both.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>How often a conditional write starts over because the key changed while it waited.</summary>
    private const int MaxConditionalWriteLooks = 16;

    /// <summary>
    /// Settles which leaf decides a conditional write of <paramref name="key"/> and, if it is this one,
    /// what the key holds: the row a read returns, or none. The caller must go on to the
    /// write without waiting again.
    /// <para>
    /// The registry is asked only if a batch holds or marks the key. Other calls run meanwhile: a division
    /// can take the key away, and a write or the batch's end can change it. After such a wait this looks
    /// again from the start.
    /// </para>
    /// </summary>
    /// <exception cref="LatticeTransactionOutcomeUnavailableException">
    /// The outcome of the batch cannot be told. A read then hides the key, but "absent" would let this write
    /// replace a stored value.
    /// </exception>
    /// <exception cref="StaleShardRoutingException">
    /// A committed value is still on its way here, or the key kept changing. The caller tries again.
    /// </exception>
    private async ValueTask<(LwwValue<byte[]>? Seen, SplitResult? Recovered, GrainId? Decider)> DecideConditionalWriteAsync(string key)
    {
        SplitResult? recovered = null;
        for (var look = 0; look < MaxConditionalWriteLooks; look++)
        {
            if (MayBeDecidedElsewhere(key))
            {
                var (finished, decider) = await ResolveConditionalWriteLeafAsync(key);
                recovered = SplitResult.Combine(recovered, finished);
                if (decider is not null)
                    return (null, recovered, decider);
                if (HasInterruptedSplit)
                    continue;
            }

            // What a read shows between a batch's decision and its end can lack what the end does to the row (a delete that a later change hides).
            // This write stores what its caller made of it. So the ends come first; whoever has read before them has another version then.
            if (IsKeyPending(key))
            {
                var waiting = LookAt(key);
                await ApplyDecidedDeletesAsync(key);
                if (HasInterruptedSplit || LookAt(key) != waiting)
                    continue;
            }

            if (TryReadUntouchedByBatch(key, out var seen))
                return (seen, recovered, null);

            var before = LookAt(key);
            seen = await ReadBesideBatchAsync(key, before);
            if (!HasInterruptedSplit && LookAt(key) == before)
                return (seen, recovered, null);
        }

        throw new StaleShardRoutingException(-1, -1, -1);
    }

    /// <summary>What can change under a conditional write that waits.</summary>
    private readonly record struct ConditionalLook(
        bool PastRange, bool Held, Guid Batch, HybridLogicalClock Prepared, bool Found, HybridLogicalClock Row);

    private ConditionalLook LookAt(string key)
    {
        var held = TryFindPendingForKey(key, out var batch, out var prepared);
        var found = Cache.TryGetRow(key, out var row);
        return new(IsPastRange(key), held, batch, prepared.Timestamp, found, row.Timestamp);
    }

    /// <summary>Reads the row unless a batch holds a prepare of the key here, or marks a key that moved here.</summary>
    private bool TryReadUntouchedByBatch(string key, out LwwValue<byte[]>? seen)
    {
        var found = Cache.TryGetRow(key, out var row);
        if (IsKeyPending(key) || TryGetMarkersAgainst(key, found, row, out _))
        {
            seen = null;
            return false;
        }

        seen = found ? Live(row) : null;
        return true;
    }

    private async ValueTask<LwwValue<byte[]>?> ReadBesideBatchAsync(string key, ConditionalLook at)
    {
        Cache.TryGetRow(key, out var row);
        if (!TryFindPendingForKey(key, out var txid, out var prepared))
        {
            if (TryGetShadowedSagas(key, out var sagas) && !await IsShadowedReadSafeAsync(key, row.Timestamp, sagas))
                throw new StaleShardRoutingException(-1, -1, -1);
            return at.Found ? Live(row) : null;
        }

        (txid, prepared, var status) = await DecidePendingForReadAsync(key, txid, prepared);
        var outcome = AtomicVisibilityGate.ResolveKey(
            status, IsRecentlyTerminal(txid), prepared.IsTombstone || prepared.IsExpired(DateTimeOffset.UtcNow.Ticks));
        if (outcome == PendingReadOutcome.Hidden && status == TxStatus.Indeterminate)
            throw LatticeTransactionOutcomeUnavailableException.Create(state.State.TreeId ?? string.Empty, key, 1, [txid], null);

        return outcome switch
        {
            PendingReadOutcome.SurfacePrepared => Live(await AsCommittedAsync(key, txid, prepared)),
            PendingReadOutcome.FallThroughToPreSaga when at.Found => Live(row),
            _ => null,
        };
    }

    private static LwwValue<byte[]>? Live(in LwwValue<byte[]> row) =>
        row.IsTombstone || row.IsExpired(DateTimeOffset.UtcNow.Ticks) ? null : row;
}
