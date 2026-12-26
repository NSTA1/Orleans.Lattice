using System.ComponentModel;

namespace Orleans.Lattice;

/// <summary>
/// The immutable specification of a stateful-cursor scan: the range
/// to scan, the direction, and the kind of work the cursor performs. Captured
/// on <see cref="ILattice.OpenKeyCursorAsync"/> /
/// <see cref="ILattice.OpenEntryCursorAsync"/> /
/// <see cref="ILattice.OpenDeleteRangeCursorAsync"/> and persisted so the
/// cursor grain can resume across silo failovers.
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.LatticeCursorSpec)]
[Immutable]
public readonly record struct LatticeCursorSpec
{
    /// <summary>The kind of scan this cursor performs.</summary>
    [Id(0)] public LatticeCursorKind Kind { get; init; }

    /// <summary>
    /// Inclusive lower bound of the scan range, or <c>null</c> to start from
    /// the first key. For reverse scans this is still the lexicographic lower
    /// bound (the scan walks from high to low).
    /// </summary>
    [Id(1)] public string? StartInclusive { get; init; }

    /// <summary>
    /// Exclusive upper bound of the scan range, or <c>null</c> to scan to the
    /// end of the tree. For reverse scans this is still the lexicographic
    /// upper bound.
    /// </summary>
    [Id(2)] public string? EndExclusive { get; init; }

    /// <summary>
    /// When <c>true</c>, the cursor walks keys in descending lexicographic
    /// order. Not applicable to <see cref="LatticeCursorKind.DeleteRange"/> -
    /// range deletes are always forward.
    /// </summary>
    [Id(3)] public bool Reverse { get; init; }

    /// <summary>
    /// When <c>true</c>, the cursor is opened in point-in-time mode:
    /// every page is served against the registry snapshot captured at
    /// open time, and the registry pins the snapshot's saga decisions
    /// against tombstone-prune eviction for the cursor's lifetime.
    /// This is not one view of the tree: an atomic write that commits
    /// while the cursor is open can be shown in part, because its values
    /// become ordinary rows. Use <see cref="ZeroObservableWrites"/> to see it
    /// whole or not at all.
    /// <para>
    /// A point-in-time cursor whose pin TTL elapses (because the
    /// caller stalled past <see cref="LatticeOptions.MaxCursorSnapshotPinTtl"/>)
    /// fails its next step with
    /// <see cref="LatticeCursorSnapshotExpiredException"/>; opening a
    /// point-in-time cursor when any touched saga-decision registry shard's
    /// pin footprint cap would be exceeded throws
    /// <see cref="LatticeCursorRegistryPinExhaustedException"/>.
    /// </para>
    /// </summary>
    [Id(4)] public bool PointInTime { get; init; }

    /// <summary>
    /// When <c>true</c>, the cursor is opened in zero-observable-writes
    /// snapshot mode: every page is served from per-shard baselines
    /// frozen at open time (each shard's projection captured at a
    /// uniform WAL head), so writes that append after capture are
    /// invisible and a later WAL trim cannot perturb the view. The
    /// snapshot-open methods set <see cref="PointInTime"/> alongside it,
    /// but a snapshot cursor keeps no registry-decision snapshot: the frozen
    /// baselines alone decide what it serves, including which sagas it sees
    /// (a saga whose commit terminal lands beyond a shard's captured head
    /// stays invisible on that shard). Foreground writes, saga commits,
    /// replication applies and topology changes that land after a shard's
    /// capture are therefore all invisible to it.
    /// <para>
    /// Set internally by
    /// <see cref="ILattice.OpenSnapshotKeyCursorAsync"/> /
    /// <see cref="ILattice.OpenSnapshotEntryCursorAsync"/>; not a
    /// direct opt-in on the existing open methods because snapshot
    /// cursors have a different cost profile, a different failure
    /// mode (<see cref="LatticeSnapshotExpiredException"/>), and a
    /// different acceptance gate
    /// (<see cref="LatticeOptions.MaxSnapshotReplayEntries"/>).
    /// </para>
    /// </summary>
    [Id(5)] public bool ZeroObservableWrites { get; init; }

    /// <summary>
    /// Optional server-side predicate IR applied to every page this cursor
    /// yields (or, for a <see cref="LatticeCursorKind.DeleteRange"/> cursor,
    /// every key it tombstones). <c>null</c> - the default - means the cursor
    /// is unfiltered, so existing persisted specs stay valid. The IR is
    /// evaluated inside the owning leaf against each candidate value's JSON
    /// document view, exactly like the streaming-scan push-down. Because the
    /// whole spec is persisted via <c>LatticeCursorState.Spec</c>, a durable
    /// cursor that reactivates after a silo failover re-applies the identical
    /// filter without any extra state, and the deterministic IR serialization
    /// guarantees a resumed cursor re-evaluates exactly as the original open.
    /// </summary>
    [Id(6)] public LatticePredicateNode? Predicate { get; init; }
}

