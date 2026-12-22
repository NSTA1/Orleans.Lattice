namespace Orleans.Lattice;

/// <summary>
/// A kind of background estate work that the estate load governor may defer
/// while a storage target it touches is shedding (epic #6907, item #6910).
/// Reported as the <c>work</c> tag on <c>orleans.lattice.estate.deferred_work</c>
/// and <c>orleans.lattice.estate.deferral_age</c>.
/// <para>
/// Foreground reads, writes, activations and their replays, saga terminals,
/// raising any hold, deactivation durability, operator-initiated operations and
/// replication shipping are never estate work and must never be gated.
/// </para>
/// </summary>
[InstrumentedEnum(
    typeof(EstateLoadGovernor),
    LatticeMetrics.EstateDeferredWorkName,
    LatticeMetrics.TagEstateWork)]
internal enum EstateWorkKind
{
    /// <summary>A scheduled WAL garbage-collection pass over one tree.</summary>
    WalGcPass = 0,

    /// <summary>A WAL GC reactivation drive of a dormant blocking leaf.</summary>
    GcReactivationDrive = 1,

    /// <summary>A leaf coverage-lag timer drive (stall, starved or catch-up).</summary>
    CoverageLagDrive = 2,

    /// <summary>A storage-usage poll or deep poll scan.</summary>
    StorageUsagePoll = 3,

    /// <summary>A tombstone compaction tick.</summary>
    TombstoneCompaction = 4,

    /// <summary>An empty-leaf reclaim.</summary>
    EmptyLeafReclaim = 5,

    /// <summary>Admitting a new shard-healing fold.</summary>
    ShardHealingFold = 6,

    /// <summary>Admitting a new hot-shard adaptive split.</summary>
    HotShardSplit = 7,
}
