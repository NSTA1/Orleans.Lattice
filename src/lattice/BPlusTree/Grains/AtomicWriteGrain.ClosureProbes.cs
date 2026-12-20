namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The saga's two split-forward closure probes, taken off its critical path
/// (issue #6896, item 1).
/// <para>
/// Before it reads back the original prepare stamps, and again before it
/// broadcasts its terminals, the coordinator resolves the transitive
/// split-forward closure of the shards it touched
/// (<see cref="TerminalFanOutResolver.ResolveTransitiveAsync(Func{int, IShardRootGrain}, IEnumerable{int}, CancellationToken)"/>):
/// one round of <see cref="IShardRootGrain.GetSplitForwardTargetsAsync"/>
/// across every touched shard, and more while it finds new ones. Neither probe
/// depends on the step before it - the read-back's on the prepare dispatch, the
/// broadcast's on the commit decision - so each is started alongside that step
/// and the round no longer adds to the saga's latency.
/// </para>
/// <para>
/// A probe taken early is used only for the physical tree and the exact seed
/// the later step resolves, and is discarded if it faulted, in which case that
/// step probes as before. A split that begins after an early probe is no
/// different from one that begins after a probe taken at the step itself, which
/// was always possible while the step's own calls were in flight: the
/// read-back's exhaustive pass re-resolves the closure under fresh routing for
/// any key the first pass misses, and the broadcast's late-participant pass
/// reaches a shard a split's sweep registered as a participant.
/// </para>
/// </summary>
internal sealed partial class AtomicWriteGrain
{
    /// <summary>
    /// Starts resolving the closure the read-back's first pass reads - the
    /// touched shards of the bound copy and every shard a split of them leads
    /// to - so it runs while the batch is being prepared. Returns
    /// <see langword="null"/> when the saga has nothing the read-back would read.
    /// </summary>
    private PrefetchedClosure? BeginReadBackClosure()
    {
        if (state.State.BoundPhysicalTreeId is not { Length: > 0 } physicalTreeId
            || state.State.TransactionId == Guid.Empty
            || state.State.Entries.Count == 0
            || state.State.TouchedShards.Count == 0)
        {
            return null;
        }

        return PrefetchedClosure.Start(this, physicalTreeId, [.. state.State.TouchedShards]);
    }

    /// <summary>
    /// Starts resolving the closure the broadcast fans its terminals out to -
    /// the touched shards and every entry's owner under the routing resolved
    /// before the decision, and every shard a split of them leads to - so it
    /// runs while the decision is being recorded. Returns
    /// <see langword="null"/> when the broadcast will resolve its seed some
    /// other way: no routing was resolved before the decision, the tree moved
    /// off the bound copy, or the touched shards were never recorded.
    /// </summary>
    private PrefetchedClosure? BeginBroadcastClosure()
    {
        if (_preDecisionRouting is not { } routing
            || state.State.TransactionId == Guid.Empty
            || state.State.Entries.Count == 0
            || state.State.TouchedShards.Count == 0
            || (state.State.BoundPhysicalTreeId is { } bound
                && !string.Equals(routing.PhysicalTreeId, bound, StringComparison.Ordinal)))
        {
            return null;
        }

        var seed = new SortedSet<int>(state.State.TouchedShards);
        foreach (var entry in state.State.Entries)
            seed.Add(routing.Map.Resolve(entry.Key));

        return PrefetchedClosure.Start(this, routing.PhysicalTreeId, [.. seed]);
    }

    /// <summary>
    /// A split-forward closure resolution started ahead of the step that uses it.
    /// Its fault is absorbed, so a probe nobody takes leaves no unobserved
    /// exception, and the step that would have used it probes for itself.
    /// </summary>
    private sealed class PrefetchedClosure
    {
        private readonly List<int> _seed;
        private readonly Task<List<int>?> _closure;

        private PrefetchedClosure(string physicalTreeId, List<int> seed, Task<List<int>?> closure)
        {
            PhysicalTreeId = physicalTreeId;
            _seed = seed;
            _closure = closure;
        }

        /// <summary>The physical tree the closure was resolved on.</summary>
        public string PhysicalTreeId { get; }

        /// <summary>
        /// Starts resolving the closure of <paramref name="sortedSeed"/> on
        /// <paramref name="physicalTreeId"/>, through the saga's own shard
        /// references.
        /// </summary>
        public static PrefetchedClosure Start(AtomicWriteGrain saga, string physicalTreeId, List<int> sortedSeed)
            => new(physicalTreeId, sortedSeed, ResolveAsync(saga, physicalTreeId, sortedSeed));

        private static async Task<List<int>?> ResolveAsync(AtomicWriteGrain saga, string physicalTreeId, List<int> seed)
        {
            try
            {
                return await TerminalFanOutResolver.ResolveTransitiveAsync(
                    shardIndex => saga.ShardRoot(physicalTreeId, shardIndex),
                    seed,
                    CancellationToken.None).ConfigureAwait(true);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                return null;
            }
        }

        /// <summary>
        /// The resolved closure when it was resolved on <paramref name="physicalTreeId"/>
        /// from exactly <paramref name="seed"/> and did not fault; otherwise
        /// <see langword="null"/>, and the caller resolves it itself.
        /// </summary>
        public Task<List<int>?> TakeIfResolvedForAsync(string physicalTreeId, IReadOnlyCollection<int> seed)
        {
            if (!string.Equals(PhysicalTreeId, physicalTreeId, StringComparison.Ordinal)
                || !SeedMatches(seed))
            {
                return Task.FromResult<List<int>?>(null);
            }

            return _closure;
        }

        private bool SeedMatches(IReadOnlyCollection<int> seed)
        {
            if (seed.Count != _seed.Count)
                return false;

            var distinct = new HashSet<int>(seed);
            return distinct.Count == _seed.Count && distinct.SetEquals(_seed);
        }
    }
}
