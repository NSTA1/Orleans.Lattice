namespace Orleans.Lattice.Api.TreeAdmin;

/// <summary>
/// A rolled-up statistics snapshot for one tree: topology and live-key counts from
/// the cheap diagnostic projection, joined with the tree's storage byte breakdown.
/// The cheap projection does not count tombstones, so <see cref="TotalTombstones"/>
/// is reported as 0.
/// A single-call "tree health at a glance" for a management surface.
/// </summary>
[GenerateSerializer]
[Alias(ApiTreeAdminTypeAliases.TreeStatsReport)]
[Immutable]
public sealed record TreeStatsReport
{
    /// <summary>The logical tree id the statistics were sampled from.</summary>
    [Id(0)] public required string TreeId { get; init; }

    /// <summary>The number of physical shards backing the tree at sample time.</summary>
    [Id(1)] public int ShardCount { get; init; }

    /// <summary>The virtual shard count (routing fan-out) configured for the tree.</summary>
    [Id(2)] public int VirtualShardCount { get; init; }

    /// <summary>Total count of live (non-tombstoned) keys across all shards.</summary>
    [Id(3)] public long TotalLiveKeys { get; init; }

    /// <summary>Always 0 in this report because the cheap diagnostics path does not count tombstones.</summary>
    [Id(4)] public long TotalTombstones { get; init; }

    /// <summary>Bytes of durable leaf state persisted for the tree.</summary>
    [Id(5)] public long LeafStateBytes { get; init; }

    /// <summary>Bytes of persisted shard snapshots for the tree.</summary>
    [Id(6)] public long SnapshotBytes { get; init; }

    /// <summary>Bytes of write-ahead-log retained for the tree.</summary>
    [Id(7)] public long WalRetainedBytes { get; init; }

    /// <summary>
    /// Total storage bytes for the tree: physical WAL bytes plus
    /// <see cref="SnapshotBytes"/> plus <see cref="LeafStateBytes"/>. The WAL term is
    /// the <i>physical</i> WAL occupancy (framing and trimmed-but-not-yet-reclaimed
    /// bytes included; the retained figure for a provider that reports no physical
    /// size), not <see cref="WalRetainedBytes"/>, so this total can exceed the sum of
    /// the three published byte fields. The physical WAL figure is not published as
    /// a separate field.
    /// </summary>
    [Id(8)] public long TotalBytes { get; init; }

    /// <summary>
    /// <see langword="true"/> when at least one storage surface could not be measured
    /// (a partial reading), so the byte totals are a lower bound.
    /// </summary>
    [Id(9)] public bool PartialStorage { get; init; }

    /// <summary>The wall-clock instant the statistics were sampled.</summary>
    [Id(10)] public DateTimeOffset SampledAt { get; init; }

    /// <summary>
    /// <see langword="true"/> when some WAL partition of the tree did not answer
    /// in time and its last measured figures, no more than a few minutes old,
    /// stand in for it, so the byte totals are a recent estimate rather than a
    /// fresh measurement.
    /// </summary>
    [Id(11)] public bool StaleStorage { get; init; }
}
