
namespace Orleans.Lattice;

/// <summary>
/// Thrown by <c>ShardRootGrain</c> when an incoming operation targets a key
/// whose virtual slot has been migrated to a different physical shard during
/// an adaptive split and the calling <c>LatticeGrain</c> is using a
/// stale <see cref="ShardMap"/>. The <c>LatticeGrain</c> catches this
/// exception, invalidates its cached routing snapshot, refreshes the
/// <see cref="ShardMap"/> from the registry, and retries the operation
/// against the new physical shard.
/// <para>
/// This exception is part of the internal coordination protocol between
/// <c>LatticeGrain</c> and <c>ShardRootGrain</c> during shard splits.
/// <c>LatticeGrain</c> catches and recovers from it within a 60-second
/// wall-clock retry budget; if the topology has not quiesced when that budget
/// expires, the original exception is rethrown and reaches the caller.
/// </para>
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.StaleShardRouting)]
internal sealed class StaleShardRoutingException : Exception
{
    /// <summary>
    /// The physical shard index that the request was routed to, which is no
    /// longer responsible for the requested key.
    /// </summary>
    [Id(0)] public int SourceShardIndex { get; set; }

    /// <summary>
    /// The physical shard index that now owns the requested key.
    /// </summary>
    [Id(1)] public int TargetShardIndex { get; set; }

    /// <summary>
    /// The virtual slot that was migrated.
    /// </summary>
    [Id(2)] public int VirtualSlot { get; set; }

    /// <summary>
    /// Whether the shard the caller addressed took the write and the target of its running
    /// migration refused the prepare it forwarded there (#6981). An older build never sets it.
    /// </summary>
    [Id(3)] public bool IsForwardRefusal { get; set; }

    /// <summary>Creates a new <see cref="StaleShardRoutingException"/>.</summary>
    public StaleShardRoutingException(int sourceShardIndex, int targetShardIndex, int virtualSlot)
        : base($"Virtual slot {virtualSlot} has been migrated from shard {sourceShardIndex} to shard {targetShardIndex}. Refresh the shard map and retry.")
    {
        SourceShardIndex = sourceShardIndex;
        TargetShardIndex = targetShardIndex;
        VirtualSlot = virtualSlot;
    }

    /// <summary>Parameterless constructor for Orleans serialization.</summary>
    public StaleShardRoutingException() { }
}
