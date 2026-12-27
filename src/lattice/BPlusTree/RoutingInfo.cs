using System.ComponentModel;

namespace Orleans.Lattice;

/// <summary>
/// Snapshot of the effective routing context for a Lattice tree at a point
/// in time. Returned by <see cref="Orleans.Lattice.ILattice.GetRoutingAsync(System.Threading.CancellationToken)"/> for callers
/// - typically infrastructure helpers such as the streaming bulk loader -
/// that need to address shard grains directly without re-implementing
/// alias resolution and shard-map fetching.
/// </summary>
/// <param name="PhysicalTreeId">
/// The physical tree ID after resolving any registry alias. Shard grain
/// keys must be constructed as <c>{PhysicalTreeId}/{shardIndex}</c>.
/// </param>
/// <param name="Map">
/// The effective <see cref="ShardMap"/> for the tree. Use
/// <see cref="ShardMap.Resolve"/> to map a key to a physical shard index
/// and <see cref="ShardMap.GetPhysicalShardIndices"/> to enumerate the
/// shards that may contain data.
/// </param>
[GenerateSerializer]
[Alias(TypeAliases.RoutingInfo)]
[EditorBrowsable(EditorBrowsableState.Never)]
public sealed record RoutingInfo(
    [property: Id(0)] string PhysicalTreeId,
    [property: Id(1)] ShardMap Map)
{
    /// <summary>
    /// When the silo that answered looked this up. A bulk load that runs in a client stamps with it what it sends again
    /// (issue #7153), so that the client's clock decides nothing. A remembered answer keeps the time of its look-up, so
    /// only a forced one is new. Zero from an earlier build.
    /// </summary>
    [Id(2)] internal HybridLogicalClock AnsweredAt { get; init; }
}
