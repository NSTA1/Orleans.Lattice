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
[GenerateSerializer]
[Alias(TypeAliases.BatchOpenElsewhere)]
[Immutable]
internal readonly record struct BatchOpenElsewhere(
    [property: Id(0)] string Key,
    [property: Id(1)] Guid Batch,
    [property: Id(2)] HybridLogicalClock? PreparedAt);
