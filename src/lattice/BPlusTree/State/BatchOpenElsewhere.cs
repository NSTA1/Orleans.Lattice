namespace Orleans.Lattice.BPlusTree.State;

/// <summary>
/// An atomic batch that was undecided on one leaf when its key moved to another (issue #7010).
/// </summary>
/// <param name="Key">The key that moved.</param>
/// <param name="Batch">The batch's transaction id.</param>
/// <param name="PreparedAt">
/// The original stamp of the batch's prepare, or <see langword="null"/> if it is not known. A row stamped at or
/// above it holds the batch's value or a later one, so nothing is missing any more.
/// </param>
/// <param name="DeletedAt">The stamp of the batch's prepare if it deletes the key (issue #7162), for a batch of this cluster.</param>
/// <param name="ChangedAt">
/// The stamp of its prepare if it changes the key as a counter, set or map, for a batch of this cluster. Not in
/// <paramref name="PreparedAt"/>: such a change is added to a newer row, so the row's stamp does not say that it is there.
/// </param>
/// <param name="HasEnded">
/// The batch is over and its change is in the row, so nothing waits for it. It is named because a batch that is open, and writes or
/// deletes the key, still needs its prepare (issue #7131). Only at a new leaf's birth.
/// </param>
[GenerateSerializer]
[Alias(TypeAliases.BatchOpenElsewhere)]
[Immutable]
internal readonly record struct BatchOpenElsewhere(
    [property: Id(0)] string Key,
    [property: Id(1)] Guid Batch,
    [property: Id(2)] HybridLogicalClock? PreparedAt,
    [property: Id(3)] HybridLogicalClock? DeletedAt = null,
    [property: Id(4)] HybridLogicalClock? ChangedAt = null,
    [property: Id(5)] bool HasEnded = false)
{
    /// <summary>
    /// What the prepare of a whole value says of the order it counts by (<see cref="WalRecord.ValueOrder"/>): the
    /// leaf that is told need not have the prepare.
    /// </summary>
    [Id(11)] public BatchValueOrder? ValueOrder { get; init; }
}
