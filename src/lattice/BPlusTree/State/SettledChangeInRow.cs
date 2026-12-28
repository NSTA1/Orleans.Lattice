using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.State;

/// <summary>
/// A change of a counter, set or map by an atomic batch that has ended, which a row of a leaf snapshot holds (issue #7044).
/// </summary>
/// <param name="Key">The row's key.</param>
/// <param name="Batch">The batch's transaction id.</param>
/// <param name="HeldAt">
/// The stamp of the row once it had taken the change in. A plain value or a delete that is newer has replaced the change.
/// </param>
[GenerateSerializer]
[Alias(TypeAliases.SettledChangeInRow)]
[Immutable]
internal readonly record struct SettledChangeInRow(
    [property: Id(0)] string Key,
    [property: Id(1)] Guid Batch,
    [property: Id(2)] HybridLogicalClock HeldAt);
