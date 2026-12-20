using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The routed incarnation stamp (issue #6903): the routing tier's half of keeping a
/// router that still holds a purged tree's shard map from placing writes on shards a
/// re-created tree's map never reads.
/// </summary>
/// <remarks>
/// <para>
/// A purge never reaches the routing pair every activation of this stateless worker
/// caches, and the first write of the reused id lifts the purged shards' tombstones
/// (issue #3940). A tree registered again after its purge therefore carries
/// <see cref="TreeRegistryEntry.RecreatedAfterPurge"/>, its shard roots record the
/// registration's <see cref="TreeRegistryEntry.Lineage"/> when they are seeded, and a
/// routing pair resolved from such a row stamps that lineage on every routed call. A
/// shard root refuses a routed call whose stamp is different, or missing while every
/// silo stamps, with <see cref="StaleShardRoutingException"/>, so the router refreshes
/// its pair exactly as it does after a split.
/// </para>
/// <para>
/// <b>Snapshot binding.</b> Fan-out paths address shards by the physical tree id of
/// the routing snapshot they captured, not by the snapshot itself, and an interleaved
/// call can replace the published pair in between. A pair of a re-created tree is
/// therefore resolved with its own copy of the tree id string, and a call is stamped
/// only when the id it addresses is that instance of the published pair. Any other
/// snapshot - captured before a refresh, or resolved but not published - travels
/// unstamped and is refused, which re-routes it, rather than carrying a lineage that
/// vouches for a map it does not hold. For the same reason a stamp inherited from an
/// upstream call is removed when this call does not qualify for one.
/// </para>
/// <para>
/// <b>Cost.</b> A tree never re-created after a purge resolves no incarnation, so a
/// routed call pays one null check and one request-context read. Only a re-created,
/// unaliased tree pays the request-context write. An aliased tree is routed to another
/// physical copy, whose shard roots never compare a stamp against the logical id, so
/// it is never stamped.
/// </para>
/// </remarks>
internal sealed partial class LatticeGrain : IRoutedIncarnationCapable
{
    /// <summary>
    /// The boxed lineage of the published routing pair's incarnation, or
    /// <see langword="null"/> when that pair needs no stamp. Published and invalidated
    /// together with <c>_cachedRouting</c>.
    /// </summary>
    private object? _cachedIncarnation;

    /// <summary>
    /// Stamps the published pair's incarnation on a call addressed to
    /// <paramref name="physicalTreeId"/> when that id is the published pair's own
    /// instance, and otherwise removes any stamp the request context inherited.
    /// Call synchronously after the caller awaited its routing, as
    /// <see cref="StampRoutedIdentity"/> is.
    /// </summary>
    private void StampRoutedIncarnation(string physicalTreeId)
    {
        var incarnation = _cachedIncarnation;
        if (incarnation is not null && ReferenceEquals(_cachedRouting?.PhysicalTreeId, physicalTreeId))
        {
            RequestContext.Set(LatticeEventConstants.RoutedIncarnationRequestContextKey, incarnation);
        }
        else if (RequestContext.Get(LatticeEventConstants.RoutedIncarnationRequestContextKey) is not null)
        {
            RequestContext.Remove(LatticeEventConstants.RoutedIncarnationRequestContextKey);
        }
    }
}
