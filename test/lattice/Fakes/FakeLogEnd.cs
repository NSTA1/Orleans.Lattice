using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.Fakes;

/// <summary>
/// Where a fake log ends. A real log ends above every position a leaf has read, also when it was trimmed completely, was moved,
/// or its silo has restarted. A leaf takes a position at or beyond the end for a false one (issue #7037).
/// </summary>
internal static class FakeLogEnd
{
    /// <summary>
    /// The next offset of the log: <paramref name="head"/>, or just above the highest position that
    /// <paramref name="checkpoint"/> or <paramref name="snapshot"/> names. A checkpoint of 0 names none, as in a row that
    /// was never assigned one.
    /// </summary>
    internal static long Above(long head, long checkpoint, LeafSnapshotBlob? snapshot = null)
    {
        var highest = checkpoint > 0 ? checkpoint : -1;
        if (snapshot is not null)
            highest = Math.Max(highest, Math.Max(snapshot.ScalarOffsetOrSentinel(), snapshot.SnapshotOffsetsByPartition?.DefaultIfEmpty(-1).Max() ?? -1));

        return Math.Max(head, highest + 1);
    }
}
