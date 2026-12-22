namespace Orleans.Lattice;

/// <summary>
/// The cumulative counters of one <see cref="StoragePressureTally"/> that estate
/// load shedding judges a storage target by each window (epic #6907, item
/// #6911), read without allocating by <see cref="StoragePressureTally.ReadCounters"/>.
/// A window's figures are the difference of two readings; see <see cref="Since"/>.
/// </summary>
/// <param name="Requests">Storage requests issued: <see cref="StorageCallKind.Request"/> calls, the throttle ratio's denominator.</param>
/// <param name="ThrottleRetries">Throttle and unavailability retries the storage provider made.</param>
/// <param name="Stalls">Calls of every kind that took at least the stall threshold.</param>
/// <param name="BackgroundFailures"><see cref="StorageCallKind.Background"/> calls that failed on storage.</param>
internal readonly record struct StoragePressureCounters(
    long Requests,
    long ThrottleRetries,
    long Stalls,
    long BackgroundFailures)
{
    /// <summary>The counts recorded between <paramref name="earlier"/> and this reading.</summary>
    /// <param name="earlier">An earlier reading of the same tally.</param>
    public StoragePressureCounters Since(StoragePressureCounters earlier) => new(
        Requests - earlier.Requests,
        ThrottleRetries - earlier.ThrottleRetries,
        Stalls - earlier.Stalls,
        BackgroundFailures - earlier.BackgroundFailures);
}
