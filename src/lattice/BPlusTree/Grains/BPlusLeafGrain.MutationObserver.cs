using Orleans.Lattice.Primitives;
using Orleans.Runtime;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Invokes the silo-wide <see cref="MutationObserverDispatcher"/> for each
/// durably-committed mutation produced by this leaf. Helpers are fast-no-ops
/// when no <see cref="IMutationObserver"/> is registered, so the write path
/// pays at most one branch check when the hook is unused.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// Publishes a <see cref="MutationKind.Set"/> notification for the given
    /// key / committed LWW entry. The <see cref="LatticeMutation.IsTombstone"/>
    /// flag mirrors the entry - a <c>Set</c> may carry a tombstone when an
    /// externally-supplied value loses LWW to an existing tombstone.
    /// </summary>
    private Task PublishSetAsync(string key, LwwValue<byte[]> committed)
    {
        if (!mutationObservers.HasObservers) return Task.CompletedTask;
        var delta = LatticeAtomicBatchContext.ChangeOf(key);
        var batch = LatticeAtomicBatchContext.EntryOf(key);
        var mutation = new LatticeMutation
        {
            TreeId = ResolveObserverTreeId(),
            Kind = MutationKind.Set,
            Key = key,
            Value = committed.IsTombstone ? null : committed.Value,
            Timestamp = committed.Timestamp,
            IsTombstone = committed.IsTombstone,
            ExpiresAtTicks = committed.ExpiresAtTicks,
            OriginClusterId = committed.OriginClusterId,
            VectorClock = committed.VectorClock,
            TransactionId = LatticeTransactionContext.Current,
            Principal = LatticeAuthorContext.CurrentTrusted,
            Category = LatticeMaintenanceContext.Current,
            Delta = delta,
            AtomicBatchSize = batch?.Size ?? 0,
            AtomicBatchIndex = batch?.Index ?? 0,
            IsPrepared = LatticePreparedContext.Current,
            ShardIndex = state.State.ShardIndex ?? 0,
        };
        return mutationObservers.PublishAsync(mutation);
    }

    /// <summary>
    /// Publishes a <see cref="MutationKind.Delete"/> notification for the given
    /// key / tombstone entry stamped with the leaf's latest HLC.
    /// </summary>
    private Task PublishDeleteAsync(string key, LwwValue<byte[]> tombstone)
    {
        if (!mutationObservers.HasObservers) return Task.CompletedTask;
        var delta = LatticeAtomicBatchContext.ChangeOf(key);
        var batch = LatticeAtomicBatchContext.EntryOf(key);
        var mutation = new LatticeMutation
        {
            TreeId = ResolveObserverTreeId(),
            Kind = MutationKind.Delete,
            Key = key,
            Timestamp = tombstone.Timestamp,
            IsTombstone = true,
            OriginClusterId = tombstone.OriginClusterId,
            VectorClock = tombstone.VectorClock,
            TransactionId = LatticeTransactionContext.Current,
            Principal = LatticeAuthorContext.CurrentTrusted,
            Category = LatticeMaintenanceContext.Current,
            Delta = delta,
            AtomicBatchSize = batch?.Size ?? 0,
            AtomicBatchIndex = batch?.Index ?? 0,
            IsPrepared = LatticePreparedContext.Current,
            ShardIndex = state.State.ShardIndex ?? 0,
        };
        return mutationObservers.PublishAsync(mutation);
    }

    private string ResolveObserverTreeId()
    {
        var physicalTreeId = state.State.TreeId ?? string.Empty;
        return RequestContext.Get(LatticeEventConstants.RoutedPhysicalTreeIdRequestContextKey) is string routedPhysical
            && string.Equals(routedPhysical, physicalTreeId, StringComparison.Ordinal)
            ? RequestContext.Get(LatticeEventConstants.RoutedLogicalTreeIdRequestContextKey) as string ?? physicalTreeId
            : physicalTreeId;
    }
}
