namespace Orleans.Lattice;

/// <summary>
/// A WAL garbage collector that can skip the partitions of a shedding storage
/// target (epic #6907, item #6912). Implemented by <see cref="LatticeWalGc"/>
/// for <see cref="LatticeWalGcScheduler"/> alone: the public
/// <see cref="ILatticeWalGc.RunOnceAsync"/> never consults load shedding, so
/// an explicit caller - an operator, the replication maintenance grain - is
/// never shed.
/// </summary>
internal interface IWalGcPartitionShedding
{
    /// <summary>
    /// Runs one GC pass exactly as <see cref="ILatticeWalGc.RunOnceAsync"/>
    /// does, except that a partition <paramref name="partitionAdmission"/>
    /// refuses is skipped: its head is not read, it is not scanned and it is
    /// not trimmed, and its trim floor is held exactly as a failed head read
    /// holds it.
    /// </summary>
    /// <param name="treeName">Logical tree id to garbage-collect.</param>
    /// <param name="partitionAdmission">Decides, per storage target, whether its partitions are collected on this pass.</param>
    /// <param name="cancellationToken">Cancellation token observed between every shard scan and every storage call.</param>
    Task<LatticeWalGcReport> RunOnceAsync(
        string treeName,
        IWalGcPartitionAdmission partitionAdmission,
        CancellationToken cancellationToken);
}
