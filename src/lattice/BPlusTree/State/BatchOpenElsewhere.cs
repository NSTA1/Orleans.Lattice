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
/// <param name="Under">
/// If the batch writes or deletes the key: the later plain value or delete that lies under the row, which comes back when the batch ends (issue #7131).
/// <see langword="null"/> if none does: the batch's own takes its place there then.
/// </param>
/// <param name="OnRow">
/// The stamp of the row that <paramref name="Under"/> and <paramref name="Added"/> are said of. The row can hold older changes too, which go with the batch.
/// <see langword="null"/> if nothing is known of it, or if it is too much to say
/// (<see cref="Grains.BPlusLeafGrain.MaxSettledChangeBytesAtBirth"/>, <see cref="Grains.BPlusLeafGrain.MaxRecordBytesWithWhatStays"/>,
/// <see cref="Grains.BPlusLeafGrain.MaxBytesOfWhatStaysInSnapshot"/>): the stamps decide then.
/// </param>
/// <param name="Added">The sum of the changes that count on top once the batch has ended, or <see langword="null"/> if there is none.</param>
/// <param name="HoldsOlder">Whether the row holds a change that was prepared before the batch and ended since.</param>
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
    [property: Id(7)] LwwValue<byte[]>? Under = null,
    [property: Id(8)] HybridLogicalClock? OnRow = null,
    [property: Id(9)] LwwValue<byte[]>? Added = null,
    [property: Id(10)] bool HoldsOlder = false)
{
    /// <summary>
    /// What the prepare of a whole value says of the order it counts by (<see cref="WalRecord.ValueOrder"/>): the
    /// leaf that is told need not have the prepare.
    /// </summary>
    [Id(11)] public BatchValueOrder? ValueOrder { get; init; }

    /// <summary>
    /// The kind of value that <see cref="Added"/> is. A row that is copied beside older rows does not always say its kind, and the leaf
    /// that is told may never see one of its changes. <see langword="null"/> if nothing was added.
    /// </summary>
    [Id(12)] public LatticeMergeMode? AddedAs { get; init; }

    /// <summary>
    /// Whether the leaf that says it had only read so in the record of a copied row, and does not make a read wait for the batch.
    /// No more does the leaf that is told: the batch can have ended long ago, and nobody would tell it.
    /// </summary>
    [Id(13)] public bool IsOnlyTold { get; init; }
}
