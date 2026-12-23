using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// Pre-resolves the transitive closure of split-forward destinations
/// for a seed set of shard indices, so callers can fan saga terminal
/// marks out flat (in parallel) instead of relying on the receiving
/// shard root to recursively forward the terminal to its own split
/// destinations. The pre-resolution moves the BFS into the saga (or
/// the cross-cluster replication-apply path) where the cancellation
/// budget is owned by the broadcast loop, bounding wall-clock under
/// cascading mid-saga splits - a recursive per-shard forward depth
/// of N collapses to a single-hop parallel fan-out at the caller, so
/// deep multi-hop reshard chains no longer compound per-shard RPC
/// time into Orleans' default response timeout.
/// </summary>
/// <remarks>
/// The expansion is breadth-first: every shard in the current
/// frontier is queried in parallel for its
/// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.GetSplitForwardTargetsAsync"/>, the
/// results are unioned against the visited set, and any newly-seen
/// destinations form the next frontier. The visited set itself acts
/// as the cycle guard - a target that's already been expanded is
/// never re-queued, even if it appears as a destination of multiple
/// upstream shards. The returned list is sorted ascending so the
/// caller's fan-out iteration is order-deterministic.
/// </remarks>
internal static class TerminalFanOutResolver
{
    /// <summary>
    /// Returns the transitive closure of <paramref name="seed"/>
    /// expanded by each shard's
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.GetSplitForwardTargetsAsync"/>. The
    /// returned list is sorted ascending and includes every seed
    /// shard plus every shard reachable through any chain of
    /// <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.SplitInProgress"/> /
    /// <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.MovedAwaySlots"/> records.
    /// </summary>
    /// <param name="grainFactory">Grain factory for resolving each
    /// shard root by its <c>{treeId}/{shardIndex}</c> grain key.</param>
    /// <param name="physicalTreeId">The physical tree id segment of
    /// the shard-root grain key - i.e. the tree the saga is acting
    /// against right now, post any online-resize alias swap.</param>
    /// <param name="seed">The seed shard indices to expand. Typically
    /// the saga's <c>TouchedShards</c> after the routing-drift /
    /// registry-participant union, or a single shard index from the
    /// cross-cluster replication apply path.</param>
    /// <param name="cancellationToken">Cooperative cancellation for
    /// the BFS expansion. Each wavefront's parallel
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.GetSplitForwardTargetsAsync"/>
    /// fan-out checks the token before issuing the RPCs.</param>
    public static async Task<List<int>> ResolveTransitiveAsync(
        IGrainFactory grainFactory,
        string physicalTreeId,
        IEnumerable<int> seed,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(grainFactory);
        ArgumentNullException.ThrowIfNull(physicalTreeId);
        return await ResolveTransitiveAsync(
            shardIndex => grainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{shardIndex}"),
            seed,
            cancellationToken).ConfigureAwait(true);
    }

    /// <summary>
    /// As <see cref="ResolveTransitiveAsync(IGrainFactory, string, IEnumerable{int}, CancellationToken)"/>,
    /// resolving each shard root through <paramref name="shardFor"/>, so a caller that
    /// already holds the shards' references reuses them rather than building new ones.
    /// </summary>
    /// <param name="shardFor">Returns the shard root of the physical tree being expanded for a shard index.</param>
    /// <param name="seed">The seed shard indices to expand.</param>
    /// <param name="cancellationToken">Cooperative cancellation for the BFS expansion.</param>
    public static async Task<List<int>> ResolveTransitiveAsync(
        Func<int, IShardRootGrain> shardFor,
        IEnumerable<int> seed,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(shardFor);
        return await ExpandAsync(
            shardIndex => shardFor(shardIndex).GetSplitForwardTargetsAsync(), seed, cancellationToken).ConfigureAwait(true);
    }

    /// <summary>
    /// As <see cref="ResolveTransitiveAsync(Func{int, IShardRootGrain}, IEnumerable{int}, CancellationToken)"/>,
    /// and also asks each shard, in the same call, where it passes <paramref name="slots"/>
    /// (issue #6991). A shard that cannot say is asked for its targets only, and leaves
    /// <see cref="SplitForwardClosure.SlotTargets"/> <see langword="null"/>.
    /// </summary>
    /// <param name="shardFor">Returns the shard root of the physical tree being expanded for a shard index.</param>
    /// <param name="seed">The seed shard indices to expand.</param>
    /// <param name="slots">The virtual slots of the saga's keys.</param>
    /// <param name="virtualShardCount">The virtual shard count <paramref name="slots"/> were computed under.</param>
    /// <param name="cancellationToken">Cooperative cancellation for the BFS expansion.</param>
    public static async Task<SplitForwardClosure> ResolveTransitiveWithSlotsAsync(
        Func<int, IShardRootGrain> shardFor,
        IEnumerable<int> seed,
        int[] slots,
        int virtualShardCount,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(shardFor);
        ArgumentNullException.ThrowIfNull(slots);

        var slotTargets = new Dictionary<int, IReadOnlyDictionary<int, int>>();
        var everyShardSaid = true;
        var shards = await ExpandAsync(
            async shardIndex =>
            {
                var shard = shardFor(shardIndex);
                SplitForwardReport? report = null;
                try
                {
                    report = await shard.GetSplitForwardSlotsAsync(slots, virtualShardCount).ConfigureAwait(true);
                }
                catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
                {
                    // A shard of an older build.
                }

                if (report is null)
                {
                    everyShardSaid = false;
                    return await shard.GetSplitForwardTargetsAsync().ConfigureAwait(true);
                }

                if (report.SlotTargets is { Count: > 0 } targets)
                    slotTargets[shardIndex] = targets;
                return report.Targets;
            },
            seed,
            cancellationToken).ConfigureAwait(true);

        return new SplitForwardClosure(shards, everyShardSaid ? slotTargets : null);
    }

    private static async Task<List<int>> ExpandAsync(
        Func<int, Task<List<int>>> forwardsOf,
        IEnumerable<int> seed,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(seed);

        var visited = new HashSet<int>();
        var frontier = new List<int>();
        foreach (var s in seed)
        {
            if (visited.Add(s))
                frontier.Add(s);
        }

        while (frontier.Count > 0)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var tasks = new Task<List<int>>[frontier.Count];
            for (var i = 0; i < frontier.Count; i++)
            {
                tasks[i] = forwardsOf(frontier[i]);
            }
            var results = await Task.WhenAll(tasks);

            var next = new List<int>();
            foreach (var children in results)
            {
                if (children is null) continue;
                foreach (var child in children)
                {
                    if (visited.Add(child))
                        next.Add(child);
                }
            }
            frontier = next;
        }

        var sorted = new List<int>(visited);
        sorted.Sort();
        return sorted;
    }
}
