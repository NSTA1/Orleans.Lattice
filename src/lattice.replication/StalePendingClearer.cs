using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Replication;

/// <summary>
/// Settles a re-seeded receiver's leftover pending buckets from one source
/// (issue #4533). While a sender waits for a re-seed it withholds every saga
/// record, so after a drain from an export that postdates its request, every
/// pending bucket the receiver holds from that source was staged before the
/// re-seed or re-staged by the export. Each is settled durably, through the
/// shard root's terminal mark, so a leaf's log replay never re-stages it:
/// <list type="bullet">
/// <item>A saga the export carries as a prepared row (in flight at the cut) or
/// as an unsettled row, with no decision row, is left for the terminal that
/// follows the re-seed. A saga that decided while the export ran carries both,
/// and is drained by its decision (#4627).</item>
/// <item>A saga the export carries as a decision row, or that this receiver's
/// registry has decided, is drained by that decision: the rewind cannot re-ship
/// a terminal the source already trimmed.</item>
/// <item>Any other saga was decided and purged by the source. Its bucket is
/// discarded, recording no outcome in the receiver's registry: its committed
/// values, if it committed, arrived as committed rows, and the source never
/// ships its records again (the shipper's replay filter withholds it).</item>
/// </list>
/// <para>
/// A plain full bootstrap - a tree re-added to replication, or any other full
/// unscoped drain the sender did not hold saga records back for - settles the
/// same way (issue #4692), but only the sagas that were already pending from
/// the source when the export opened (<see cref="CapturePendingAsync"/>). A
/// saga staged after that is not stale: its records were not held back, so its
/// terminal follows, and the export may not mention it at all.
/// </para>
/// </summary>
internal static class StalePendingClearer
{
    /// <summary>
    /// Settles every leftover pending saga from <paramref name="sourceClusterId"/>
    /// on <paramref name="treeName"/> and returns how many there were.
    /// </summary>
    /// <param name="onlyTransactions">
    /// When set, only these sagas may be settled; <see langword="null"/> settles
    /// every leftover saga, which is sound only after a re-seed the sender held
    /// saga records back for.
    /// </param>
    /// <param name="cancellationToken">The token cancelling this operation.</param>
    /// <param name="carriedSagas">The sagas carried by the incoming snapshot.</param>
    /// <param name="decidedSagas">The known saga decisions, keyed by transaction id.</param>
    /// <param name="grainFactory">The factory used to resolve participating grains.</param>
    /// <param name="sourceClusterId">The source cluster whose pending sagas are being settled.</param>
    /// <param name="treeName">The tree whose pending transactions are being settled.</param>
    /// <param name="physicalTreeId">
    /// The physical tree whose leaves hold the buckets, when it is not the one
    /// <paramref name="treeName"/>'s alias resolves to - a bootstrap shadow copy
    /// the drain staged into (#5691). <see langword="null"/> uses the alias target.
    /// </param>
    /// <param name="recordedVerdicts">
    /// An optional memo of the terminal (committed or aborted) verdicts the
    /// receiver's registry has recorded, shared across the calls that clear the
    /// several physical trees of one drain. A recorded terminal verdict is
    /// permanent, so a saga whose verdict is memoised is not read again; a saga
    /// recorded as still in flight is always re-read. <see langword="null"/>
    /// keeps no memo.
    /// </param>
    public static async Task<int> ClearAsync(
        IGrainFactory grainFactory,
        string treeName,
        string sourceClusterId,
        IReadOnlySet<Guid> carriedSagas,
        IReadOnlyDictionary<Guid, bool> decidedSagas,
        CancellationToken cancellationToken,
        IReadOnlySet<Guid>? onlyTransactions = null,
        string? physicalTreeId = null,
        Dictionary<Guid, TxStatus>? recordedVerdicts = null)
    {
        var registry = grainFactory.GetLatticeRegistry();
        // One entry read serves both the alias resolution and the routing map:
        // ResolveAsync and GetShardMapAsync are each a projection of it.
        var entry = await registry.GetEntryAsync(treeName).ConfigureAwait(false);
        physicalTreeId ??= entry?.PhysicalTreeId ?? treeName;
        var shardMap = entry?.ShardMap
            ?? ShardMap.GetOrCreateDefaultShared(
                LatticeConstants.DefaultVirtualShardCount,
                LatticeConstants.DefaultShardCount);
        // Per leftover saga, the shards whose leaves hold a bucket of it. Each
        // shard's leaf chain is walked independently and concurrently (bounded);
        // the per-shard results are then merged in shard order, so the map's
        // insertion order - and with it the order sagas are settled below - is
        // exactly what a shard-by-shard sequential walk produced.
        var perShard = await WalkShardsAsync(
            grainFactory, physicalTreeId, shardMap, cancellationToken,
            m => m.TransactionId != Guid.Empty
                && string.Equals(m.OriginClusterId, sourceClusterId, StringComparison.Ordinal)
                && (onlyTransactions is null || onlyTransactions.Contains(m.TransactionId))
                && (!carriedSagas.Contains(m.TransactionId) || decidedSagas.ContainsKey(m.TransactionId)))
            .ConfigureAwait(false);
        var leftover = new Dictionary<Guid, List<int>>();
        foreach (var (shardIndex, txids) in perShard)
        {
            foreach (var txid in txids)
            {
                if (!leftover.TryGetValue(txid, out var shards))
                {
                    leftover[txid] = shards = new List<int>();
                }

                shards.Add(shardIndex);
            }
        }

        using var origin = LatticeOriginContext.With(sourceClusterId);

        // Every leftover saga the export carried no verdict for is resolved
        // against the receiver's registry in one batched read per owning key,
        // rather than one call per saga inside the settle loop. A read taken
        // here observes no less than one taken just before the saga's settle:
        // settling one saga appends terminals to shard roots and records
        // nothing in the registry, so no earlier settle can change a later
        // saga's recorded verdict. The settle order below is unchanged.
        List<Guid>? unresolved = null;
        foreach (var txid in leftover.Keys)
        {
            if (!decidedSagas.ContainsKey(txid)
                && (recordedVerdicts is null || !recordedVerdicts.ContainsKey(txid)))
            {
                (unresolved ??= new List<Guid>()).Add(txid);
            }
        }

        var recorded = unresolved is null
            ? null
            : await TxRegistryFanOut.GetRecordedStatusManyAsync(grainFactory, treeName, unresolved)
                .ConfigureAwait(false);
        if (recorded is not null && recordedVerdicts is not null)
        {
            foreach (var (txid, status) in recorded)
            {
                if (status is TxStatus.Committed or TxStatus.Aborted)
                {
                    recordedVerdicts[txid] = status;
                }
            }
        }

        foreach (var (txid, shards) in leftover)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var committed = decidedSagas.TryGetValue(txid, out var exported)
                ? exported
                : (recordedVerdicts is not null && recordedVerdicts.TryGetValue(txid, out var memoised)
                    ? memoised
                    : recorded is not null && recorded.TryGetValue(txid, out var local) ? local : TxStatus.InFlight)
                    == TxStatus.Committed;

            await BoundedFanOut.ForEachAsync(
                shards,
                BoundedFanOut.DefaultWidth,
                shardIndex => grainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{shardIndex}")
                    .AppendTxTerminalAsync(txid, committed, committedValues: null, cancellationToken))
                .ConfigureAwait(false);
        }

        return leftover.Count;
    }

    /// <summary>
    /// The sagas the receiver holds a pending bucket of from
    /// <paramref name="sourceClusterId"/> on <paramref name="treeName"/>. Read
    /// before a plain bootstrap's export opens: only these may be stale.
    /// </summary>
    /// <param name="pending">
    /// When set, the sagas found are added to this set, which is returned;
    /// <see langword="null"/> starts a new one.
    /// </param>
    /// <param name="physicalTreeId">
    /// The physical tree whose leaves hold the buckets, when it is not the one
    /// <paramref name="treeName"/>'s alias resolves to - a bootstrap shadow copy
    /// an earlier attempt of the drain staged into (#6123). <see langword="null"/>
    /// uses the alias target.
    /// </param>
    public static async Task<HashSet<Guid>> CapturePendingAsync(
        IGrainFactory grainFactory,
        string treeName,
        string sourceClusterId,
        CancellationToken cancellationToken,
        HashSet<Guid>? pending = null,
        string? physicalTreeId = null)
    {
        pending ??= new HashSet<Guid>();
        var registry = grainFactory.GetLatticeRegistry();
        // One entry read serves both the alias resolution and the routing map:
        // ResolveAsync and GetShardMapAsync are each a projection of it.
        var entry = await registry.GetEntryAsync(treeName).ConfigureAwait(false);
        physicalTreeId ??= entry?.PhysicalTreeId ?? treeName;
        var shardMap = entry?.ShardMap
            ?? ShardMap.GetOrCreateDefaultShared(
                LatticeConstants.DefaultVirtualShardCount,
                LatticeConstants.DefaultShardCount);
        var perShard = await WalkShardsAsync(
            grainFactory, physicalTreeId, shardMap, cancellationToken,
            m => m.TransactionId != Guid.Empty
                && string.Equals(m.OriginClusterId, sourceClusterId, StringComparison.Ordinal))
            .ConfigureAwait(false);
        foreach (var (_, txids) in perShard)
        {
            pending.UnionWith(txids);
        }

        return pending;
    }

    /// <summary>
    /// Walks every physical shard's leaf chain, concurrently across shards and
    /// bounded by <see cref="BoundedFanOut.DefaultWidth"/>, and returns per shard
    /// (in the shard map's physical-index order) the distinct transaction ids of
    /// the pending buckets <paramref name="match"/> accepts, in first-seen order.
    /// </summary>
    /// <remarks>
    /// The shards' chains are disjoint and each is still walked strictly in
    /// sibling order, so only the latency of the walk changes: a shard-by-shard
    /// walk paid every shard's chain end to end, this one pays the longest
    /// chain. Every leaf read is a pure read (no buckets are settled during the
    /// walk), so overlapping them cannot reorder any write.
    /// </remarks>
    private static async Task<(int ShardIndex, List<Guid> TransactionIds)[]> WalkShardsAsync(
        IGrainFactory grainFactory,
        string physicalTreeId,
        ShardMap shardMap,
        CancellationToken cancellationToken,
        Func<PendingMutationSnapshot, bool> match)
    {
        var allSlots = new int[shardMap.VirtualShardCount];
        for (var i = 0; i < allSlots.Length; i++)
        {
            allSlots[i] = i;
        }

        var shardIndices = shardMap.GetPhysicalShardIndices();
        cancellationToken.ThrowIfCancellationRequested();
        return await BoundedFanOut.RunAsync(
            shardIndices.Count,
            BoundedFanOut.DefaultWidth,
            slot => WalkShardAsync(shardIndices[slot]),
            cancellationToken).ConfigureAwait(false);

        async Task<(int ShardIndex, List<Guid> TransactionIds)> WalkShardAsync(int shardIndex)
        {
            var found = new List<Guid>();
            cancellationToken.ThrowIfCancellationRequested();
            var shard = grainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{shardIndex}");
            var leafId = await shard.GetLeftmostLeafIdAsync().ConfigureAwait(false);
            while (leafId is not null)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(leafId.Value);
                var page = await leaf.GetPendingMutationsForSlotsAndNextSiblingAsync(allSlots, shardMap.VirtualShardCount).ConfigureAwait(false);
                foreach (var m in page.Mutations)
                {
                    if (match(m) && !found.Contains(m.TransactionId))
                    {
                        found.Add(m.TransactionId);
                    }
                }

                leafId = page.NextSibling;
            }

            return (shardIndex, found);
        }
    }
}
