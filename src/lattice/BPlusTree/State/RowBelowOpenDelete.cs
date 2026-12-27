using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.State;

/// <summary>
/// Says of a row that all in it is older than an open atomic batch's delete, although the row has a newer stamp, because a
/// batch that was prepared before the delete has ended first (issue #7162).
/// </summary>
/// <param name="Delete">The stamp of the delete's prepare.</param>
/// <param name="Stamp">
/// The stamp a leaf gives the row that reads the same changes from its log. It tells the order right, so the row goes to
/// another leaf with this one.
/// </param>
[GenerateSerializer]
[Alias(TypeAliases.RowBelowOpenDelete)]
[Immutable]
internal readonly record struct RowBelowOpenDelete(
    [property: Id(0)] HybridLogicalClock Delete,
    [property: Id(1)] HybridLogicalClock Stamp)
{
    /// <summary>
    /// The note for a row once a change prepared at <paramref name="change"/> has been added to it, or <see langword="null"/>
    /// if the row holds something that may be newer than the delete.
    /// </summary>
    /// <param name="oldestDelete">The oldest open delete that was prepared after the change, if any.</param>
    /// <param name="row">The row before.</param>
    /// <param name="known">Its note before.</param>
    /// <param name="change">The stamp of the change's prepare.</param>
    internal static RowBelowOpenDelete? After(HybridLogicalClock? oldestDelete, in LwwValue<byte[]> row, RowBelowOpenDelete? known, HybridLogicalClock change)
    {
        if (oldestDelete is not { } above)
            return null;
        var before = row.Timestamp;
        if (known is { } note && note.Delete <= above)
            before = note.Stamp;
        else if (!row.IsTombstone && before >= above)
            return null;
        return new(above, Grains.TreeShardConsolidationGrain.JustAbove(before > change ? before : change));
    }
}
