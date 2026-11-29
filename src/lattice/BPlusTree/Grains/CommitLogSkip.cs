namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// What a partition proved about a filtered reader's window (issue #6166,
/// <see cref="ICommitLogReader.SkipUnownedAsync"/>): either a prefix holding no record the
/// reader keeps, ended by <see cref="Marker"/> at <see cref="Offset"/>, or the offset the
/// reader must read through before asking again.
/// </summary>
/// <param name="Offset">
/// With <see cref="Skipped"/>, the last offset of the passed prefix; otherwise the last
/// offset the reader must read before a skip can be proved, or the window's own lower
/// bound when nothing is known.
/// </param>
/// <param name="Marker">The routing-only record at <see cref="Offset"/>, with <see cref="Skipped"/>.</param>
/// <param name="Skipped">Whether a prefix was passed.</param>
/// <param name="Entries">
/// With <see cref="Skipped"/>, every entry of the passed prefix the reader may keep, the
/// last at <see cref="Offset"/>, when the partition read kept zones itself; otherwise
/// <see langword="null"/>, and <see cref="Marker"/> alone ends the prefix.
/// </param>
internal readonly record struct CommitLogSkip(long Offset, LatticeMutation Marker, bool Skipped, CommitLogSliceEntry[]? Entries = null)
{
    /// <summary>Nothing is known about the window starting after <paramref name="fromOffsetExclusive"/>.</summary>
    public static CommitLogSkip Unknown(long fromOffsetExclusive) => new(fromOffsetExclusive, default, false);
}
