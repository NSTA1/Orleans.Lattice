using Orleans.Lattice.Primitives;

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
/// <param name="ReplacesAt">
/// The stamp of its prepare if it deletes the key or writes it as a plain value, for a batch of this cluster only (issue #7131): the leaf keeps what is changed
/// beside such a batch. <paramref name="DeletedAt"/> is said of another cluster's delete too.
/// </param>
/// <param name="Stays">
/// What is left of the row once this batch ends, if it writes or deletes the key and is older than what lies there. The row then holds an even older change
/// too, which ended on top of that and goes with the batch (issue #7131). <see langword="null"/> if there is none, or if all of them would be larger than
/// <see cref="Grains.BPlusLeafGrain.MaxSettledChangeBytesAtBirth"/>: the older change stays then.
/// </param>
/// <param name="OnRow">The stamp of the row that <paramref name="Stays"/> was said of.</param>
[GenerateSerializer]
[Alias(TypeAliases.BatchOpenElsewhere)]
[Immutable]
internal readonly record struct BatchOpenElsewhere(
    [property: Id(0)] string Key,
    [property: Id(1)] Guid Batch,
    [property: Id(2)] HybridLogicalClock? PreparedAt,
    [property: Id(3)] HybridLogicalClock? DeletedAt = null,
    [property: Id(4)] HybridLogicalClock? ChangedAt = null,
    [property: Id(5)] bool HasEnded = false,
    [property: Id(6)] HybridLogicalClock? ReplacesAt = null,
    [property: Id(7)] LwwValue<byte[]>? Stays = null,
    [property: Id(8)] HybridLogicalClock? OnRow = null);
