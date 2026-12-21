using Orleans.Concurrency;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The background-poll surface of the cluster's admin grain, keyed by
/// <see cref="LatticeConstants.AdminGrainKey"/> and implemented by the same
/// activation as <see cref="ILatticeAdmin"/>. Kept off the public
/// <see cref="ILatticeAdmin"/> so the released interface does not grow, and so
/// an operator's <see cref="ILatticeAdmin.GetTotalStorageUsageAsync"/> stays
/// distinct from the poll: only the poll defers under estate load shedding
/// (epic #6907, item #6915).
/// </summary>
[Alias(TypeAliases.ILatticeAdminPollingGrain)]
internal interface ILatticeAdminPollingGrain : IGrainWithStringKey
{
    /// <summary>
    /// The background deep storage-usage poll
    /// (<see cref="LatticeOptions.StorageUsageDeepPollInterval"/>): the same
    /// bounded, budgeted cluster roll-up as the non-force
    /// <see cref="ILatticeAdmin.GetTotalStorageUsageAsync"/>, except that each
    /// tree is read through <see cref="ILatticeStorageUsage.GetPolledReportAsync"/>,
    /// which defers the scan of every storage target that is shedding and
    /// serves its last measured figures instead.
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> for the
    /// same reason as the roll-up it mirrors: a slow tree must not block sibling
    /// administrative calls.
    /// </para>
    /// </summary>
    /// <param name="cancellationToken">Cancels the cluster-wide fan-out before it begins.</param>
    [AlwaysInterleave]
    Task PollDeepUsageAsync(CancellationToken cancellationToken = default);
}
