using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.State;

/// <summary>
/// Says of a row that all in it is older than an open atomic batch's delete, although the row has a newer stamp, because a
/// batch that was prepared before the delete has ended first (issue #7162). The same for an open batch's plain value (issue #7175).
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
    /// <param name="deletes">The open deletes that were prepared after the change. The note names the oldest that all in the row is older than.</param>
    /// <param name="row">The row before.</param>
    /// <param name="known">Its note before.</param>
    /// <param name="change">The stamp of the change's prepare.</param>
    internal static RowBelowOpenDelete? After(IEnumerable<HybridLogicalClock> deletes, LwwValue<byte[]> row, RowBelowOpenDelete? known, HybridLogicalClock change)
    {
        HybridLogicalClock? oldest = null;
        foreach (var delete in deletes)
        {
            if ((known?.Delete <= delete || row.IsTombstone || row.Timestamp < delete) && !(oldest <= delete))
                oldest = delete;
        }

        if (oldest is not { } above)
            return null;
        var before = known is { } note && note.Delete <= above ? note.Stamp : row.Timestamp;
        return new(above, Grains.TreeShardConsolidationGrain.JustAbove(before > change ? before : change));
    }
}
