namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The caller-facing contract of a transient storage fault on an append (issue
/// #6863). The provider's own exception type used to reach every write verb's
/// caller, so a caller had to know the WAL backend and parse its error codes to
/// tell a retryable storage stall from a real failure. A fault the provider
/// classifies as transient now surfaces as a
/// <see cref="LatticeSaturatedException"/> carrying
/// <see cref="LatticeSaturationSource.WalStorageFault"/>, whatever the backend.
/// </summary>
internal sealed partial class WalShardGrain
{
    /// <summary>
    /// Whether <paramref name="fault"/>, raised by the provider's append, is one the
    /// provider classifies as transient. A fault that is already a Lattice domain
    /// fault keeps its own contract.
    /// </summary>
    private bool IsTransientStorageFault(Exception fault)
        => fault is not ILatticeDomainFault
            && fault is not LatticeShuttingDownException
            && _provider.IsTransientAppendFault(fault);

    /// <summary>
    /// The refusal a transient provider fault on the flush of
    /// <c>[startOffset, endOffsetExclusive)</c> surfaces as. It is latched as the
    /// sticky failure and handed to every write the failure handler fails, exactly
    /// as the provider's exception was; the provider's exception is its inner
    /// exception, so any unknown-outcome mark on it is still found.
    /// </summary>
    private LatticeSaturatedException StorageFaultRefusal(long startOffset, long endOffsetExclusive, Exception fault)
    {
        LatticeMetrics.RecordSaturationRefusal(_treeId, LatticeSaturationSource.WalStorageFault);
        return new LatticeSaturatedException(
            $"WAL append to partition {_shardIndex} of tree '{_treeId}' (offsets [{startOffset},{endOffsetExclusive})) "
            + $"failed with a transient storage fault ({fault.GetType().Name}). The outcome is unknown: the write may "
            + "have been applied in whole, in part or not at all. Back off, then retry; re-issuing the same write is "
            + "safe for an idempotent write such as a set, and a write that is not idempotent should re-read first.",
            _treeId,
            LatticeSaturationSource.WalStorageFault,
            fault);
    }
}
