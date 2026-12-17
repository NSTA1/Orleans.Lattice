using System.Collections.Immutable;

namespace Orleans.Lattice.Api.TreeAdmin;

/// <summary>
/// A cluster-wide storage accounting summary: total persisted bytes across every
/// tree, split by surface, plus a per-tree breakdown. The <see cref="Deep"/> flag
/// records how the numbers were obtained - by default, each tree's short-lived
/// storage-usage cache refilled from shard-root byte totals and WAL partitions,
/// or an expensive fresh leaf-walk that re-measures every shard.
/// </summary>
[GenerateSerializer]
[Alias(ApiTreeAdminTypeAliases.ClusterStorageUsageSummary)]
[Immutable]
public sealed record ClusterStorageUsageSummary
{
    /// <summary>The number of trees included in the summary.</summary>
    [Id(0)] public int TreeCount { get; init; }

    /// <summary>Bytes of write-ahead-log retained across all trees.</summary>
    [Id(1)] public long WalRetainedBytes { get; init; }

    /// <summary>Bytes of persisted shard snapshots across all trees.</summary>
    [Id(2)] public long SnapshotBytes { get; init; }

    /// <summary>Bytes of durable leaf state persisted across all trees.</summary>
    [Id(3)] public long LeafStateBytes { get; init; }

    /// <summary>
    /// Total storage bytes across all trees: the sum of every tree's
    /// <see cref="TreeStorageUsageSnapshot.TotalBytes"/>. Each tree's WAL term is the
    /// <i>physical</i> WAL occupancy (framing and trimmed-but-not-yet-reclaimed bytes
    /// included), not <see cref="WalRetainedBytes"/>, so this total can exceed
    /// <see cref="WalRetainedBytes"/> + <see cref="SnapshotBytes"/> +
    /// <see cref="LeafStateBytes"/>. The physical WAL figure is not published as a
    /// separate field.
    /// </summary>
    [Id(4)] public long TotalBytes { get; init; }

    /// <summary>
    /// <see langword="true"/> when at least one tree reported a partial reading, so
    /// the cluster totals are a lower bound.
    /// </summary>
    [Id(5)] public bool Partial { get; init; }

    /// <summary>
    /// <see langword="true"/> when the summary came from an expensive fresh leaf-walk
    /// that re-measured every shard; <see langword="false"/> when each tree used
    /// its short-lived storage-usage cache.
    /// </summary>
    [Id(6)] public bool Deep { get; init; }

    /// <summary>The wall-clock instant the summary was sampled.</summary>
    [Id(7)] public DateTimeOffset SampledAt { get; init; }

    /// <summary>
    /// The per-tree storage breakdowns. Never the default (empty when the cluster
    /// holds no trees).
    /// </summary>
    [Id(8)] public ImmutableArray<TreeStorageUsageSnapshot> Trees { get; init; } = ImmutableArray<TreeStorageUsageSnapshot>.Empty;

    /// <summary>
    /// <see langword="true"/> when at least one tree's reading carried a WAL
    /// partition's last measured figures because the partition did not answer
    /// in time, so the cluster totals are a recent estimate rather than a fresh
    /// measurement.
    /// </summary>
    [Id(9)] public bool Stale { get; init; }
}
