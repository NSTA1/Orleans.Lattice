namespace Orleans.Lattice.Tests.Fakes;

/// <summary>
/// Test-only facets of a substitute shard root: the separate steps its combined
/// calls fold into one grain turn, but that are not grain calls themselves. Reach
/// them through <see cref="ShardSubstituteCombinedCalls.Separate"/>.
/// </summary>
internal interface IShardSeparateCalls
{
    /// <summary>The leaf-chain moved-away seal that <c>SealMovedSlotsAndEnterRejectAsync</c> runs first.</summary>
    Task<int> MarkLeavesMovedAwayAsync(int[] sortedMovedSlots, int virtualShardCount);
}
