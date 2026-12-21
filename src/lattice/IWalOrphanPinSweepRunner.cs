namespace Orleans.Lattice;

/// <summary>
/// Runs one WAL GC orphan-pin sweep of a tree on behalf of
/// <see cref="BPlusTree.Grains.IWalOrphanPinSweepGrain"/> (issue #5097).
/// Implemented by <see cref="LatticeWalGcScheduler"/>, which owns the sweep.
/// </summary>
internal interface IWalOrphanPinSweepRunner
{
    /// <summary>
    /// Sweeps <paramref name="treeId"/> once, without any rate limit, and
    /// returns its outcome, or <see langword="null"/> when this silo cannot
    /// sweep (no leaf-state storage provider).
    /// </summary>
    /// <param name="treeId">The tree to sweep.</param>
    /// <param name="classifyFloorHolders">Whether to classify the floor holders.</param>
    /// <param name="cancellationToken">Abandons the sweep.</param>
    Task<WalOrphanPinSweepOutcome?> RunAsync(
        string treeId,
        bool classifyFloorHolders,
        CancellationToken cancellationToken);

    /// <summary>
    /// Asks estate load shedding whether a coordinated sweep, which reads the
    /// grain-state census, may run now (epic #6907, item #6912). The sweep is
    /// one item of <see cref="EstateWorkKind.WalGcPass"/> work on the census
    /// target; the coordinator calls this before <see cref="RunAsync"/>, keeps
    /// its demand pending and the returned stamp while it is deferred, and
    /// disposes an admission once the sweep it admitted completes. A sweep run
    /// inside a scheduler pass is not asked about here: its pass's own census
    /// admission already covers it.
    /// </summary>
    /// <param name="deferredSince">When the sweep was first deferred, from a previous admission; <see langword="null"/> on the first attempt.</param>
    /// <returns>The admission; always <see cref="EstateAdmissionDecision.Admit"/> when no gate is enabled.</returns>
    EstateAdmission AdmitSweep(DateTimeOffset? deferredSince);
}
