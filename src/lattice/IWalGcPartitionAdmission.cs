namespace Orleans.Lattice;

/// <summary>
/// The scheduler's answer, for one WAL GC pass, to whether the pass may read,
/// scan and trim the WAL partitions backed by one storage target (epic #6907,
/// item #6912). Supplied by <see cref="LatticeWalGcScheduler"/> through
/// <see cref="IWalGcPartitionShedding"/>; an explicit
/// <see cref="ILatticeWalGc.RunOnceAsync"/> caller supplies none and is never
/// shed.
/// </summary>
internal interface IWalGcPartitionAdmission
{
    /// <summary>
    /// Whether the pass may read the head of, scan and trim every partition
    /// backed by <paramref name="target"/>. Asked once per partition, before
    /// the pass reads anything; the answer is fixed for the rest of the pass.
    /// A partition refused here keeps its trim floor exactly as a partition
    /// whose head read failed does: nothing in it is trimmed, and it is never
    /// proven empty.
    /// </summary>
    /// <param name="target">The storage target backing the partition. An empty key never sheds.</param>
    /// <returns><see langword="false"/> to skip the partition on this pass.</returns>
    bool MayCollect(StorageTargetKey target);
}
