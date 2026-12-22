namespace Orleans.Lattice;

/// <summary>
/// The estate load gate's answer to one request to run background estate work
/// (epic #6907, item #6910).
/// </summary>
internal enum EstateAdmissionDecision
{
    /// <summary>Run the work now.</summary>
    Admit = 0,

    /// <summary>
    /// Do not run the work now. Keep <see cref="EstateAdmission.DeferredSince"/>
    /// and pass it back on the next attempt, so the work can become overdue.
    /// </summary>
    Defer = 1,

    /// <summary>
    /// The work has been deferred for at least
    /// <see cref="LatticeOptions.EstateLoadSheddingMaxDeferral"/> and now holds
    /// the trickle token of every shedding target it touches: run it now, then
    /// dispose the admission to return the tokens.
    /// </summary>
    Overdue = 2,
}
