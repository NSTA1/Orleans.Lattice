namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// The routing tier's report of an atomic-write saga's prepared batch
/// (<see cref="ILatticePreparedDispatchGrain.SetManyPreparedAsync"/>, issue #6900):
/// the physical tree the batch was written to, and the original prepare stamp of
/// every entry, gathered from the leaves that bucketed them. Produced only when one
/// dispatch placed every entry and every shard and leaf reported its stamps; any
/// other outcome yields no report and the saga reads the stamps back.
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.PreparedDispatchReport)]
[Immutable]
internal sealed record PreparedDispatchReport
{
    /// <summary>
    /// The physical tree whose clocks minted <see cref="Stamps"/>: a stamp orders
    /// writes only on that copy, so the saga carries them only to its shards.
    /// </summary>
    [Id(0)] public required string PhysicalTreeId { get; init; }

    /// <summary>
    /// Every entry of the batch mapped to its original prepare stamp, or to
    /// <see langword="null"/> when its prepare is not a marked last-writer-wins
    /// prepare (see <see cref="IShardRootGrain.GetOriginalPrepareStampsAsync"/>).
    /// </summary>
    [Id(1)] public required Dictionary<string, HybridLogicalClock?> Stamps { get; init; }
}
