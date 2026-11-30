namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A commit-log reader that can read one page of a WAL partition in a single
/// storage read (issue #6166). The replay page ring fills through it when the
/// registered reader implements it: an unfiltered read costs a storage round trip
/// per call whatever its size, so a fill that pages through
/// <see cref="ICommitLogReader.ReadAsync"/> pays one per small page.
/// </summary>
internal interface ICommitLogPageReader
{
    /// <summary>
    /// Appends to <paramref name="into"/>, in ascending order, the entries above
    /// <paramref name="fromOffsetExclusive"/> and at or below
    /// <paramref name="toOffsetInclusive"/> that one read of at most
    /// <paramref name="maxEntries"/> returns. The read is the same clamped,
    /// unfiltered read <see cref="ICommitLogReader.ReadAsync"/> pages through, so it
    /// may return fewer entries than asked for, and then ends where that read would
    /// have ended its page.
    /// </summary>
    /// <returns>The number of entries appended.</returns>
    ValueTask<int> ReadPageAsync(
        string treeId,
        int shardIndex,
        long fromOffsetExclusive,
        long toOffsetInclusive,
        int maxEntries,
        List<CommitLogSliceEntry> into,
        CancellationToken cancellationToken);
}