namespace Orleans.Lattice;

/// <summary>
/// Why a storage target's estate load-shedding state changed (epic #6907,
/// item #6910). The first four members are <b>trip causes</b>, the inputs
/// that move a target into <see cref="EstateLoadState.Shedding"/>; the last
/// two are the governor's own exits. Reported as the <c>cause</c> tag on
/// <c>orleans.lattice.estate.load_shedding.transitions</c>.
/// </summary>
[InstrumentedEnum(
    typeof(EstateLoadGovernor),
    LatticeMetrics.EstateLoadSheddingTransitionsName,
    LatticeMetrics.TagEstateCause)]
internal enum EstateLoadCause
{
    /// <summary>
    /// Throttled or unavailable retries reached the throttle ratio of enough
    /// requests on the target in one window.
    /// </summary>
    Throttle = 0,

    /// <summary>
    /// A storage call on the target took at least
    /// <see cref="LatticeOptions.EstateStorageStallThreshold"/>.
    /// </summary>
    StorageStall = 1,

    /// <summary>
    /// A WAL partition on the target reported an acute saturation verdict
    /// (dispatch timeouts, provider failures or flush latency).
    /// </summary>
    WalSaturation = 2,

    /// <summary>
    /// A background call on the target failed on storage, for example a GC
    /// census that failed closed on a timeout.
    /// </summary>
    BackgroundStall = 3,

    /// <summary>
    /// The target stayed clean for
    /// <see cref="LatticeOptions.EstateLoadSheddingRecoveryWindow"/>, so it
    /// moved from <see cref="EstateLoadState.Shedding"/> to
    /// <see cref="EstateLoadState.Resuming"/>.
    /// </summary>
    Recovered = 4,

    /// <summary>
    /// A paced release window passed in which demand fitted inside its batch,
    /// so the target moved from <see cref="EstateLoadState.Resuming"/> to
    /// <see cref="EstateLoadState.Normal"/>.
    /// </summary>
    Released = 5,
}
