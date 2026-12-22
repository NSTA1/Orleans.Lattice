namespace Orleans.Lattice;

/// <summary>
/// The seam the estate load governor's inputs feed (epic #6907, item #6910;
/// the inputs themselves are item #6911). An input judges each of its own
/// windows per storage target and reports the verdict here; the governor owns
/// every state transition, so an input never needs to know the state machine.
/// </summary>
/// <remarks>
/// Recovery is measured in time since the last trip, so an input that has
/// nothing to say about a target need not report it at all: a clean window and
/// a silent one count the same toward
/// <see cref="LatticeOptions.EstateLoadSheddingRecoveryWindow"/>.
/// </remarks>
internal interface IEstateLoadInput
{
    /// <summary>
    /// Reports that an input tripped on <paramref name="target"/> in the window
    /// just closed. Moves a <see cref="EstateLoadState.Normal"/> or
    /// <see cref="EstateLoadState.Resuming"/> target to
    /// <see cref="EstateLoadState.Shedding"/> at once, and restarts a shedding
    /// target's recovery window.
    /// </summary>
    /// <param name="target">The storage target the input tripped on. An empty key is ignored.</param>
    /// <param name="cause">
    /// Which input tripped: <see cref="EstateLoadCause.Throttle"/>,
    /// <see cref="EstateLoadCause.StorageStall"/>,
    /// <see cref="EstateLoadCause.WalSaturation"/> or
    /// <see cref="EstateLoadCause.BackgroundStall"/>.
    /// </param>
    /// <param name="evidence">
    /// The input readings that tripped it, for the Warning log on entry (for
    /// example "3 of 120 requests throttled"). Must carry no secret.
    /// </param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="cause"/> is not a trip cause.</exception>
    void ReportTrip(StorageTargetKey target, EstateLoadCause cause, string? evidence);

    /// <summary>
    /// Reports a window just closed with no input tripped on
    /// <paramref name="target"/>. Optional: it only brings the target's
    /// recovery evaluation forward to the input's cadence, and allocates
    /// nothing.
    /// </summary>
    /// <param name="target">The storage target. An empty or never-tripped key is ignored.</param>
    void ReportClean(StorageTargetKey target);
}
