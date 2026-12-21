namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The routing tier's prepared dispatch for an atomic-write saga (issue #6900).
/// </summary>
/// <remarks>
/// <para>
/// A saga's committed-values backstop applies each key at its original prepare stamp
/// (#4522), so the saga must hold every key's stamp before it decides. It used to read
/// them back in a round of its own after the prepares: one call to every touched shard
/// root and each split-forward destination, and from each to the leaves its prepares
/// reached. The stamps exist the moment each leaf buckets its prepare, so the leaves
/// now report them in their answer to the prepare itself, and the shard roots and this
/// tier pass them back.
/// </para>
/// <para>
/// The batch runs through <see cref="SetManyAsync"/>'s path unchanged - every guard,
/// the binding check, the fan-out, its budgets and its retries - with a
/// <see cref="PreparedStampCollector"/> that gives the report up on anything that could
/// leave a key bucketed somewhere the report does not cover. Whatever the collection
/// gives up on, the saga reads the stamps back exactly as before, so a report is an
/// optimisation that is either exact or absent, never a weaker answer.
/// </para>
/// </remarks>
internal sealed partial class LatticeGrain : ILatticePreparedDispatchGrain
{
    /// <inheritdoc />
    public async Task<PreparedDispatchReport?> SetManyPreparedAsync(List<KeyValuePair<string, byte[]>> entries)
    {
        EnsureInternalOrigin(LatticeOperation.Write);
        if (!LatticePreparedContext.Current)
        {
            await SetManyAsync(entries);
            return null;
        }

        var collector = new PreparedStampCollector();
        await SetManyDispatchAsync(entries, collector, CancellationToken.None);
        return collector.ToReport();
    }
}
