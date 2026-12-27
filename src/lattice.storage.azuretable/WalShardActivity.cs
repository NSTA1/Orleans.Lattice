namespace Orleans.Lattice.Storage.AzureTable;

/// <summary>
/// Per-shard coordination state an
/// <see cref="AzureTableWalStorageProvider"/> keeps so reconciliation
/// never runs against the shard's own in-motion writes (#3348), and so
/// an append cannot overlap a batch written at a different start offset.
/// </summary>
internal sealed class WalShardActivity
{
    /// <summary>
    /// Append calls (phase 0, phase 1, and the phase-2 hand-off) in
    /// motion against the shard.
    /// </summary>
    internal WalShardWriteTracker Writes { get; } = new();

    /// <summary>
    /// Appends that write their entry rows and have not handed their commit to the
    /// phase-2 worker yet: the ones a waiting commit can still take along (issue #7113).
    /// </summary>
    internal WalShardWriteTracker PhaseOne { get; } = new();

    /// <summary>
    /// Serialises <see cref="AzureTableWalStorageProvider.ReconcileAsync"/>
    /// passes against the shard, so two failure-path resyncs cannot
    /// plan against each other's half-applied commits.
    /// </summary>
    internal SemaphoreSlim ReconcileGate { get; } = new(1, 1);

    /// <summary>
    /// Rejects appends that overlap a batch starting at a different
    /// offset, without a storage round-trip on the in-order path.
    /// </summary>
    internal WalShardOverlapGuard Overlap { get; } = new();

    /// <summary>
    /// Orders this instance's phase-2 commits against every other writer of the
    /// shard through the <c>TAIL</c> row's ETag (issue #5810).
    /// </summary>
    internal WalShardCommitFence Fence { get; } = new();

    /// <summary>
    /// Batches whose phase-2 commit failed, for the next reconciliation to reclaim.
    /// </summary>
    internal WalShardFailedBatches FailedBatches { get; } = new();

    /// <summary>
    /// The shard's retained payload total, cached between manifest scans (issue #6762).
    /// </summary>
    internal WalShardRetainedBytes Retained { get; } = new();
}