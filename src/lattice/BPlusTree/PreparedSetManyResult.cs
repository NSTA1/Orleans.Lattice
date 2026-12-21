namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// A leaf's answer to an atomic-write saga's prepared batch write
/// (<see cref="IBPlusLeafGrain.SetManyPreparedAsync"/>, issue #6900): the split the
/// batch caused, as <see cref="IBPlusLeafGrain.SetManyAsync"/> returns it, and the
/// original prepare stamp of every entry, so the saga need not read the stamps back
/// in a separate round.
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.PreparedSetManyResult)]
[Immutable]
internal readonly record struct PreparedSetManyResult
{
    /// <summary>
    /// The <see cref="SplitResult"/> the batch produced, or <see langword="null"/>
    /// when the leaf did not split.
    /// </summary>
    [Id(0)] public SplitResult? Split { get; init; }

    /// <summary>
    /// Every entry of the batch mapped to its original prepare stamp, or to
    /// <see langword="null"/> when its prepare is not a marked last-writer-wins
    /// prepare - exactly as <see cref="IBPlusLeafGrain.GetOriginalPrepareStampsAsync"/>
    /// reports the bucket. <see langword="null"/> as a whole when the leaf did not
    /// bucket every entry itself (one was forwarded to a sibling, or the saga's
    /// terminal had already arrived), so the saga reads the stamps back instead.
    /// </summary>
    [Id(1)] public Dictionary<string, HybridLogicalClock?>? Stamps { get; init; }
}
