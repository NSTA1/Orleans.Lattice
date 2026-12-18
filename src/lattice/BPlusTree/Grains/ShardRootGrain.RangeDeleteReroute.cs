using Microsoft.Extensions.Logging;

namespace Orleans.Lattice.BPlusTree.Grains;

internal sealed partial class ShardRootGrain
{
    /// <summary>
    /// How many consecutive times a bounded range-delete walk re-routes off a
    /// reclaim-retired leaf before it surfaces the refusal (issue #5182). A
    /// re-route that lands on a live leaf resets the count, so this bounds a
    /// route that stays retired, not the number of folds a long walk may cross.
    /// </summary>
    internal const int MaxRangeDeleteRetiredLeafReroutes = 4;

    /// <summary>
    /// Re-resolves the leaf a range-delete walk should resume on after
    /// <paramref name="retiredLeafId"/> refused the step because empty-leaf
    /// reclaim retired it (issue #5182).
    /// </summary>
    /// <remarks>
    /// <para>
    /// The walk reached the retired leaf through a stale route: a successor
    /// pointer read before the fold unlinked it, or a cached routing entry the
    /// fold has since removed. Its range now belongs to its predecessor, so the
    /// walk descends again from the root on <paramref name="seekKey"/> - the
    /// lowest key it has not yet covered - with the routing cache cleared, as
    /// <see cref="AlignScanLandingLeafAsync"/> does on a misroute.
    /// </para>
    /// <para>
    /// A fold whose routing retirement has not landed yet still routes the
    /// range to the retired leaf. The compare-and-swap that committed it has
    /// already widened the predecessor onto that range and pointed it past the
    /// retired leaf, so the predecessor is the owner whenever it declares
    /// <paramref name="seekKey"/>. When nothing does, the retired leaf is
    /// returned and the caller's bounded retry surfaces the refusal.
    /// </para>
    /// <para>
    /// The retired leaf refused the step before it applied anything, and a
    /// range delete is idempotent on a leaf it already visited, so landing on
    /// a leaf the walk has already processed never tombstones a key twice.
    /// </para>
    /// </remarks>
    private async Task<GrainId> RerouteRangeDeleteOffRetiredLeafAsync(GrainId retiredLeafId, string seekKey)
    {
        _routingTableCache.Clear();

        var routed = state.State.RootIsLeaf
            ? state.State.RootNodeId!.Value
            : await TraverseToLeafAsync(seekKey);
        if (!IsLeafGrainId(routed))
            routed = await DescendToLeafForKeyAsync(routed, seekKey);

        if (routed == retiredLeafId)
        {
            var link = await ResolveLeafGrain(retiredLeafId).GetKeyRangeAndPrevSiblingAsync();
            if (link.PrevSibling is { } predecessorId)
            {
                var predecessor = await ResolveLeafGrain(predecessorId).GetKeyRangeAndNextSiblingAsync();
                if (predecessor.NextSibling != retiredLeafId && CoversKey(predecessor.KeyRange, seekKey))
                    routed = predecessorId;
            }
        }

        logger.LogWarning(
            "ShardRootGrain {Shard} range delete reached leaf {RetiredLeaf}, which empty-leaf reclaim has retired; re-routing at '{SeekKey}' to leaf {Leaf}.",
            context.GrainId,
            retiredLeafId,
            seekKey,
            routed);

        return routed;
    }

    private static bool CoversKey(LeafKeyRange range, string key) =>
        (range.LowKeyInclusive is null || string.CompareOrdinal(range.LowKeyInclusive, key) <= 0)
        && (range.HighKeyExclusive is null || string.CompareOrdinal(key, range.HighKeyExclusive) < 0);
}
