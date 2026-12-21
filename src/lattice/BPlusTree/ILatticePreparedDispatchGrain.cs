namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// The routing tier's prepared dispatch for an atomic-write saga (issue #6900).
/// Implemented by the routing grain that implements <see cref="ILattice"/>; the
/// saga addresses it through its own <see cref="ILattice"/> reference.
/// </summary>
/// <remarks>
/// An internal-only surface: the routing grain refuses a call to it that does not
/// originate inside the cluster.
/// </remarks>
[Alias(TypeAliases.ILatticePreparedDispatchGrain)]
internal interface ILatticePreparedDispatchGrain : IGrainWithStringKey
{
    /// <summary>
    /// Writes a saga's prepared batch exactly as <see cref="ILattice.SetManyAsync"/>
    /// does, and reports the original prepare stamp of every entry, so the saga can
    /// skip its separate read-back round (issue #4522).
    /// </summary>
    /// <param name="entries">The saga's prepared batch.</param>
    /// <returns>
    /// The report, or <see langword="null"/> when the stamps cannot be vouched for:
    /// the call is not a saga prepare, the batch was dispatched more than once
    /// (a stale-routing re-route or a shard retry, which may have left buckets
    /// elsewhere), or a shard or leaf did not report - a forward, or a silo that
    /// predates the report. The saga then reads the stamps back.
    /// </returns>
    Task<PreparedDispatchReport?> SetManyPreparedAsync(List<KeyValuePair<string, byte[]>> entries);
}
