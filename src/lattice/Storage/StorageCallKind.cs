namespace Orleans.Lattice;

/// <summary>
/// The class of storage call a seam records against a
/// <see cref="StoragePressureTally"/> (epic #6907, item #6909). Each class keeps
/// its own call, stall and failure counts, so a reader can tell the request-level
/// view of an account from the provider-level calls layered over it without one
/// call being counted twice in any one figure.
/// </summary>
internal enum StorageCallKind
{
    /// <summary>
    /// One storage request at the lowest seam that sees it: a single attempt on
    /// the WAL Azure Table pipeline, or one call to the Lattice grain-state
    /// provider. Its count is the denominator of the throttle ratio.
    /// </summary>
    Request = 0,

    /// <summary>
    /// A foreground-critical provider call: a WAL append provider call or a
    /// replay slice read. A successful one is also bucketed by latency.
    /// </summary>
    Foreground = 1,

    /// <summary>
    /// An estate maintenance provider call: a WAL GC head read, scan page or
    /// trim.
    /// </summary>
    Background = 2,
}
