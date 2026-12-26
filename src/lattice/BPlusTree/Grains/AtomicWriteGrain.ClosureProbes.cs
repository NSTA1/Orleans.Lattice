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

        return PrefetchedClosure.Start(this, physicalTreeId, [.. state.State.TouchedShards], map: null);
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

        return PrefetchedClosure.Start(this, routing.PhysicalTreeId, [.. seed], routing.Map);
    }

    /// <summary>
    /// Resolves the closure of <paramref name="seed"/> on <paramref name="physicalTreeId"/>, through
    /// the saga's own shard references. With a <paramref name="map"/>, each shard also says where it
    /// passes the slots of the saga's keys, so the broadcast knows which values a shard that owns
    /// none of them needs (issue #6991).
    /// </summary>
    private async Task<SplitForwardClosure> ResolveClosureAsync(string physicalTreeId, IEnumerable<int> seed, ShardMap? map)
    {
        IShardRootGrain ShardFor(int shardIndex) => ShardRoot(physicalTreeId, shardIndex);
        if (map is null)
        {
            var shards = await TerminalFanOutResolver.ResolveTransitiveAsync(ShardFor, seed, CancellationToken.None).ConfigureAwait(true);
            return new SplitForwardClosure(shards, SlotTargets: null);
        }

        var slots = new HashSet<int>();
        foreach (var entry in state.State.Entries)
            slots.Add(ShardMap.GetVirtualSlot(entry.Key, map.VirtualShardCount));
        return await TerminalFanOutResolver.ResolveTransitiveWithSlotsAsync(
            ShardFor, seed, [.. slots], map.VirtualShardCount, CancellationToken.None).ConfigureAwait(true);
    }

    /// <summary>
    /// Completes the committed values each shard of <paramref name="closure"/> is sent.
    /// <paramref name="perShard"/> holds, for each owner by <paramref name="map"/>, its own keys. A
    /// shard that is about to own a key gets that key too, in case it lost the prepare it was
    /// given. A shard that neither owns a key nor is about to gets no value for it: it would
    /// store a row that nothing removes and a scan returns (issue #6991).
    /// </summary>
    /// <returns>The shards that are about to own a key, or <see langword="null"/> when there are none or it is not known.</returns>
    private HashSet<int>? AddReceivedBackstops(
        Dictionary<int, Dictionary<string, byte[]>> perShard, ShardMap map, SplitForwardClosure closure)
    {
        if (closure.SlotTargets is null)
        {
            // Some shard did not say what it passes on, so every shard without keys of its own
            // gets the whole batch, as before.
            Dictionary<string, byte[]>? whole = null;
            foreach (var shardIndex in closure.Shards)
            {
                if (perShard.ContainsKey(shardIndex)) continue;
                if (whole is null)
                {
                    whole = new Dictionary<string, byte[]>(state.State.Entries.Count, StringComparer.Ordinal);
                    foreach (var entry in state.State.Entries)
                        whole[entry.Key] = entry.Value;
                }

                perShard[shardIndex] = whole;
            }

            return null;
        }

        if (closure.SlotTargets.Count == 0)
            return null;

        HashSet<int>? receivers = null;
        foreach (var entry in state.State.Entries)
        {
            var slot = ShardMap.GetVirtualSlot(entry.Key, map.VirtualShardCount);
            foreach (var receiver in closure.ReceiversOf(map.Resolve(entry.Key), slot))
            {
                if (!perShard.TryGetValue(receiver, out var values))
                    perShard[receiver] = values = new Dictionary<string, byte[]>(StringComparer.Ordinal);
                values[entry.Key] = entry.Value;
                (receivers ??= []).Add(receiver);
            }
        }

        return receivers;
    }

    /// <summary>
    /// A split-forward closure resolution started ahead of the step that uses it.
    /// Its fault is absorbed, so a probe nobody takes leaves no unobserved
    /// exception, and the step that would have used it probes for itself.
    /// </summary>
    private sealed class PrefetchedClosure
    {
        private readonly List<int> _seed;
        private readonly Task<SplitForwardClosure?> _closure;

        private PrefetchedClosure(string physicalTreeId, List<int> seed, Task<SplitForwardClosure?> closure)
        {
            PhysicalTreeId = physicalTreeId;
            _seed = seed;
            _closure = closure;
        }

        /// <summary>The physical tree the closure was resolved on.</summary>
        public string PhysicalTreeId { get; }

        /// <summary>
        /// Starts resolving the closure of <paramref name="sortedSeed"/> on
        /// <paramref name="physicalTreeId"/>, as <see cref="ResolveClosureAsync"/>.
        /// </summary>
        public static PrefetchedClosure Start(AtomicWriteGrain saga, string physicalTreeId, List<int> sortedSeed, ShardMap? map)
            => new(physicalTreeId, sortedSeed, ResolveAsync(saga, physicalTreeId, sortedSeed, map));

        private static async Task<SplitForwardClosure?> ResolveAsync(
            AtomicWriteGrain saga, string physicalTreeId, List<int> seed, ShardMap? map)
        {
            try
            {
                return await saga.ResolveClosureAsync(physicalTreeId, seed, map).ConfigureAwait(true);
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
        public Task<SplitForwardClosure?> TakeIfResolvedForAsync(string physicalTreeId, IReadOnlyCollection<int> seed)
        {
            if (!string.Equals(PhysicalTreeId, physicalTreeId, StringComparison.Ordinal)
                || !SeedMatches(seed))
            {
                return Task.FromResult<SplitForwardClosure?>(null);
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
