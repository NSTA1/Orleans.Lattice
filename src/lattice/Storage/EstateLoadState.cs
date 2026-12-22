namespace Orleans.Lattice;

/// <summary>
/// The estate load-shedding state of one storage target (epic #6907, item
/// #6910). The numeric value is what the
/// <c>orleans.lattice.estate.load_shedding.state</c> gauge reports, so it is
/// part of the metric contract and must not be renumbered.
/// </summary>
[InstrumentedEnum(
    typeof(EstateLoadGovernor),
    LatticeMetrics.EstateLoadSheddingTransitionsName,
    LatticeMetrics.TagEstateState)]
internal enum EstateLoadState
{
    /// <summary>
    /// The target is healthy: background estate work is admitted without
    /// metering.
    /// </summary>
    Normal = 0,

    /// <summary>
    /// An input tripped on the target recently: new background estate work
    /// that touches it is deferred, and only overdue work runs, one trickle
    /// token at a time.
    /// </summary>
    Shedding = 1,

    /// <summary>
    /// The target has been clean for the recovery window: deferred and new
    /// background work is released in paced batches, never all at once, until
    /// a release window passes in which demand fitted inside its batch.
    /// </summary>
    Resuming = 2,
}
