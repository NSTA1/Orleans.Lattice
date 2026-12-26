namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Internal in-process seam exposing a leaf grain's projection as a
/// deterministic apply-replay surface. Implemented by
/// <see cref="Orleans.Lattice.BPlusTree.Grains.BPlusLeafGrain"/>; consumed by the in-grain replay path the
/// WAL-as-sole-commit-point promotion will introduce so a reactivating
/// leaf can rebuild its in-memory projection by replaying the
/// authoritative write-ahead log from a persisted checkpoint.
/// <para>
/// The seam ships dormant - the leaf grain continues to durably write
/// through its existing storage provider on every commit, and no caller
/// drives <see cref="Apply"/> in the foreground today. The interface is
/// pinned ahead of the activation-path flip so the replay surface and
/// the checkpoint storage shape are stable before the commit point
/// changes.
/// </para>
/// <para>
/// <see cref="Apply"/> is intentionally synchronous and operates on a
/// by-ref <see cref="LatticeMutation"/>: it must produce identical
/// in-memory state for identical input across every silo so a parallel
/// replay on a freshly-activated leaf converges on the same projection
/// the authoritative writer reached. Side effects beyond mutating the
/// in-memory <c>Entries</c> dictionary (and the leaf's clock /
/// version-vector tracking required for downstream cache-delta
/// detection) are out of scope for the replay step - a checkpoint
/// advance via <see cref="SetCheckpointOffsetAsync"/> is the only
/// durable write the seam performs.
/// </para>
/// </summary>
internal interface ILeafProjection
{
    /// <summary>
    /// Replays a single durably-committed mutation against the leaf's
    /// in-memory projection using last-writer-wins semantics. Idempotent
    /// and commutative - replaying the same mutation twice, or replaying
    /// two mutations in either order, converges to the same projection
    /// as the original commit order. Does not advance the persisted
    /// checkpoint or write to durable storage.
    /// </summary>
    /// <param name="mutation">
    /// The mutation to apply. <see cref="MutationKind.Set"/> merges a
    /// live <c>LwwValue</c> for <see cref="LatticeMutation.Key"/>;
    /// <see cref="MutationKind.Delete"/> merges a tombstone for the same
    /// key; <see cref="MutationKind.DeleteRange"/> tombstones the keys in
    /// <see cref="LatticeMutation.MatchedKeys"/>, or, if an older version logged none, every
    /// existing entry whose key falls in
    /// <c>[<see cref="LatticeMutation.Key"/>, <see cref="LatticeMutation.EndExclusiveKey"/>)</c>.
    /// All metadata (timestamp, expiry, origin cluster, vector clock) is
    /// preserved verbatim from the mutation so the projection mirrors
    /// the authoritative committed entry byte-for-byte.
    /// </param>
    void Apply(in LatticeMutation mutation);

    /// <summary>
    /// Returns the highest write-ahead-log offset whose mutation has
    /// been durably applied to this leaf's projection. A reactivating
    /// leaf resumes replay from <c>offset + 1</c>.
    /// </summary>
    Task<long> GetCheckpointOffsetAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Persists <paramref name="offset"/> as the new projection
    /// checkpoint and durably commits any in-memory state advances since
    /// the previous checkpoint. <paramref name="offset"/> must be
    /// monotonically non-decreasing - the implementation rejects an
    /// attempt to roll the checkpoint backwards with
    /// <see cref="ArgumentOutOfRangeException"/>.
    /// <para>
    /// Checkpoint advances are coalesced according to
    /// <c>LatticeOptions.MaterialiserCheckpointInterval</c> and
    /// <c>LatticeOptions.MaterialiserCheckpointEntries</c>: a call may
    /// update only the in-memory pending offset and defer the durable
    /// write until either threshold is reached, the caller invokes
    /// <see cref="FlushCheckpointAsync"/>, the grain re-asserts the
    /// same offset (force-flush), or the grain gracefully deactivates.
    /// A leaf also re-evaluates the thresholds on its periodic
    /// coverage-lag tick, so an advance left pending by the last call is
    /// persisted once the interval has elapsed even if no further call
    /// arrives; that bound is therefore the later of the interval and the
    /// next tick (<c>LatticeOptions.LeafSnapshotMaxCoverageLagSeconds</c>).
    /// Callers that require an immediate durable advance should set
    /// <c>MaterialiserCheckpointInterval = TimeSpan.Zero</c> or call
    /// <see cref="FlushCheckpointAsync"/> after each advance.
    /// </para>
    /// </summary>
    Task SetCheckpointOffsetAsync(long offset, CancellationToken cancellationToken = default);

    /// <summary>
    /// Forces an immediate durable persist of any pending checkpoint
    /// advance accumulated by <see cref="SetCheckpointOffsetAsync"/>.
    /// Callers invoke this on graceful deactivation, before a crash-
    /// sensitive operation, or whenever the caller must observe its
    /// own most-recent advance as durable. A no-op when no advance is
    /// pending.
    /// </summary>
    Task FlushCheckpointAsync(CancellationToken cancellationToken = default);
}
