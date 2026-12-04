namespace Orleans.Lattice.Replication;

/// <summary>
/// Why a scoped bootstrap-snapshot fallback pass was skipped without re-shipping
/// any committed-projection entries to the diverged peer. Surfaced on
/// <see cref="BootstrapFallbackOutcome.SkipReason"/> and mapped to the
/// <c>reason</c> tag on
/// <see cref="LatticeReplicationMetrics.BootstrapFallbackSkipped"/>.
/// </summary>
public enum BootstrapFallbackSkipReason
{
    /// <summary>The pass was not skipped (it ran, whether or not it re-shipped any entry).</summary>
    None = 0,

    /// <summary>
    /// The fallback is disabled
    /// (<see cref="LatticeReplicationOptions.BootstrapFallbackEnabled"/> is
    /// <see langword="false"/>) even though a targeted leaf re-replay could not
    /// reach the divergence: it reported the local write-ahead-log trimmed past the
    /// divergence point, or no eligible entry above the peer's cursor in the
    /// localised ranges.
    /// </summary>
    Disabled = 1,

    /// <summary>
    /// The localiser produced no leaf ranges to scope the snapshot to, so the
    /// fallback had no bounded scope to export.
    /// </summary>
    RangeEmpty = 2,

    /// <summary>
    /// The range-scoped snapshot export yielded no committed-projection entries
    /// in the divergent leaf range (the range is empty on the local tree).
    /// </summary>
    Empty = 3,

    /// <summary>
    /// Every committed-projection entry in the divergent ranges was already
    /// delivered to, and accepted by, the peer while the peer's leaf digest for
    /// that range has not changed since - the receiver diverted it (for example a
    /// strict-ingest dead letter) rather than applying it. The divergence is
    /// accounted for; the pass ships nothing and is not a remediation failure
    /// (issue #5714).
    /// </summary>
    AlreadyDelivered = 4,
}
