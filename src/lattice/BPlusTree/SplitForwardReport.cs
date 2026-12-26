namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// A shard root's answer to <see cref="IShardRootGrain.GetSplitForwardSlotsAsync"/>: every shard
/// it passes or has passed slots to, and where each of the slots asked about went (issue #6991).
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.SplitForwardReport)]
[Immutable]
internal sealed record SplitForwardReport
{
    /// <summary>What <see cref="IShardRootGrain.GetSplitForwardTargetsAsync"/> returns.</summary>
    [Id(0)] public required List<int> Targets { get; init; }

    /// <summary>
    /// The shard that receives each slot asked about, for the slots this shard is moving or has
    /// moved; <see langword="null"/> when it is keeping all of them.
    /// </summary>
    [Id(1)] public Dictionary<int, int>? SlotTargets { get; init; }
}
