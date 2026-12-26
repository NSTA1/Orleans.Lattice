namespace Orleans.Lattice.BPlusTree.State;

/// <summary>
/// The shard fold that a survivor has admitted (issue #6987): it takes this fold's saga prepares
/// into these slots although it has them sealed. A shard has at most one.
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.FoldAdmission)]
[Immutable]
internal sealed record FoldAdmission
{
    /// <summary>The fold's operation id, which is new for each fold, also of the same two shards.</summary>
    [Id(0)] public required string OperationId { get; init; }

    /// <summary>The slots the fold brings, sorted.</summary>
    [Id(1)] public required int[] Slots { get; init; }

    /// <summary>The virtual slot count <see cref="Slots"/> is expressed in.</summary>
    [Id(2)] public required int VirtualShardCount { get; init; }

    /// <summary>Whether <paramref name="slot"/> of <paramref name="virtualShardCount"/> is one of them.</summary>
    public bool Covers(int slot, int virtualShardCount) =>
        virtualShardCount == VirtualShardCount && Array.BinarySearch(Slots, slot) >= 0;
}
