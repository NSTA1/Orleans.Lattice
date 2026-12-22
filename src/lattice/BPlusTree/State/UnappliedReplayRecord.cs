namespace Orleans.Lattice.BPlusTree.State;

/// <summary>
/// The WAL position of one <see cref="UnresolvedReplayWorkEntry"/> whose effect a
/// leaf snapshot does not hold (issue #6964). See
/// <see cref="LeafSnapshotBlob.UnappliedReplayRecords"/>.
/// </summary>
/// <param name="Partition">The WAL partition the record was read from.</param>
/// <param name="Offset">The record's offset in that partition.</param>
[GenerateSerializer]
[Alias(TypeAliases.UnappliedReplayRecord)]
[Immutable]
internal readonly record struct UnappliedReplayRecord(
    [property: Id(0)] int Partition,
    [property: Id(1)] long Offset);
