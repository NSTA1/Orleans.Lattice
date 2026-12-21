namespace Orleans.Lattice;

/// <summary>
/// What happened to one item of background estate work at the estate load
/// gate (epic #6907, item #6910). Reported as the <c>disposition</c> tag on
/// <c>orleans.lattice.estate.deferred_work</c>. Each item is counted once per
/// deferral episode: <see cref="Deferred"/> when it is first deferred, then
/// exactly one of <see cref="Resumed"/> or <see cref="Overdue"/> when it is
/// finally admitted, so <c>deferred</c> minus the other two is the work still
/// waiting (or abandoned by its caller).
/// </summary>
[InstrumentedEnum(
    typeof(EstateLoadGovernor),
    LatticeMetrics.EstateDeferredWorkName,
    LatticeMetrics.TagEstateDisposition)]
internal enum EstateDeferralDisposition
{
    /// <summary>The work was deferred for the first time.</summary>
    Deferred = 0,

    /// <summary>
    /// Previously deferred work ran past
    /// <see cref="LatticeOptions.EstateLoadSheddingMaxDeferral"/> on a trickle
    /// token while its target was still shedding.
    /// </summary>
    Overdue = 1,

    /// <summary>
    /// Previously deferred work was admitted by a paced release or once its
    /// targets were normal again.
    /// </summary>
    Resumed = 2,
}
