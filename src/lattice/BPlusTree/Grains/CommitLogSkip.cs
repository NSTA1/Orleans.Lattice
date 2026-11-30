namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// One step of what a partition proved about a filtered reader's window (issue #6166,
/// <see cref="ICommitLogReader.SkipUnownedAsync"/>): offsets <see cref="First"/> through
/// <see cref="Last"/> either hold no record the reader keeps - <see cref="Skipped"/>, ended
/// by <see cref="Marker"/>, the record at <see cref="Last"/> routing-only - or may hold one,
/// and must be read before the next step applies.
/// </summary>
/// <param name="First">The step's first offset.</param>
/// <param name="Last">The step's last offset.</param>
/// <param name="Marker">The routing-only record at <see cref="Last"/>, with <see cref="Skipped"/>.</param>
/// <param name="Skipped">Whether the step is passed unread.</param>
internal readonly record struct CommitLogSkip(long First, long Last, LatticeMutation Marker, bool Skipped);