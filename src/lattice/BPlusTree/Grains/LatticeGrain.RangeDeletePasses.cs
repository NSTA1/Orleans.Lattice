using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// How a range delete reaches every owner of its range although no shard ever refuses it
/// (#6962): it checks its routing against the registry before it stamps and after it has
/// walked, and walks again whatever moved.
/// </summary>
/// <remarks>
/// <para>
/// <b>Why it checks for itself.</b> A key operation routed by a map an adaptive split has
/// outdated is refused, and the refusal refreshes the map. A range delete's walk is not: the
/// source shard deletes what it holds and succeeds, so the keys that moved would stay alive
/// under an acknowledged delete.
/// </para>
/// <para>
/// <b>One stamp for every pass.</b> The first check runs beside the clock probe the stamp is
/// taken from, so the shards probed are the owners at some moment after the delete began. Every
/// row the delete must remove was written before then, and a shard keeps a row's stamp when it
/// hands the row on, so the one stamp sorts above all of them wherever they are by the time a
/// later pass finds them. A later pass must not take a stamp of its own: a split carries the
/// delete's tombstones to the new owner, and a client that saw a key gone may have written it
/// again since, below a fresh stamp.
/// </para>
/// </remarks>
internal sealed partial class LatticeGrain
{
    /// <summary>
    /// How long a range delete goes on walking slots that move under it, counted from the end of
    /// its first walks, before it fails. Settable for tests.
    /// </summary>
    internal TimeSpan RangeDeleteSettleBudget { get; set; } = StaleRoutingWriteRetryBudget;

    /// <summary>
    /// Reads this tree's routing from the registry and returns <paramref name="used"/> itself
    /// when it still holds, or the current routing, which this activation then uses too. Costs
    /// one registry read while nothing has moved, and never republishes an unchanged map.
    /// </summary>
    private async Task<RoutingInfo> ConfirmRoutingAsync(RoutingInfo used, CancellationToken cancellationToken)
    {
        // A system tree is never split, and the registry's own tree cannot ask the registry.
        if (TreeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
        {
            return used;
        }

        // A bootstrap copy's routing is read from its own row each time, never cached.
        if (LatticeBootstrapShadowRouteContext.TryGetPhysicalTreeId(TreeId, out _))
        {
            return await GetRoutingAsync(cancellationToken);
        }

        var entry = await grainFactory.GetLatticeRegistry().GetEntryAsync(TreeId);
        cancellationToken.ThrowIfCancellationRequested();
        var map = entry?.ShardMap ?? ShardMap.GetOrCreateDefaultShared(
            LatticeConstants.DefaultVirtualShardCount,
            entry?.ShardCount is > 0 and var pinned ? pinned : LatticeConstants.DefaultShardCount);
        if (ChangedSlotOwners(used, new RoutingInfo(entry?.PhysicalTreeId ?? TreeId, map)).Count == 0)
        {
            return used;
        }

        InvalidateShardMap();
        return await GetRoutingAsync(cancellationToken);
    }

    /// <summary>
    /// The shards that own, under <paramref name="current"/>, a slot another shard owned under
    /// <paramref name="used"/>, whether or not they were walked for other slots. Every shard when
    /// the physical tree or the slot count changed. Empty when no owner did.
    /// </summary>
    internal static IReadOnlyList<int> ChangedSlotOwners(RoutingInfo used, RoutingInfo current)
    {
        if (!string.Equals(used.PhysicalTreeId, current.PhysicalTreeId, StringComparison.Ordinal))
        {
            return current.Map.GetPhysicalShardIndices();
        }

        var before = used.Map.Slots;
        var after = current.Map.Slots;
        if (ReferenceEquals(before, after) || before.AsSpan().SequenceEqual(after))
        {
            return [];
        }

        if (before.Length != after.Length)
        {
            return current.Map.GetPhysicalShardIndices();
        }

        var owners = new SortedSet<int>();
        for (var slot = 0; slot < after.Length; slot++)
        {
            if (before[slot] != after[slot])
            {
                owners.Add(after[slot]);
            }
        }

        return [.. owners];
    }

    /// <summary>
    /// Issues a locally authored range delete's stamp above every clock on the current owners of
    /// its range (issue #4530), and returns it with the routing those owners were confirmed by.
    /// The registry is read beside the probe; only the owners of slots that had moved are probed
    /// again. No second check is needed: a slot that moves later takes its rows along with their
    /// stamps, which the probed shard's clock already covers.
    /// </summary>
    private async Task<(RoutingInfo Routing, HybridLogicalClock Stamp)> IssueRangeDeleteStampAsync(
        RoutingInfo routing, string startInclusive, string endExclusive, CancellationToken cancellationToken)
    {
        var confirming = ConfirmRoutingAsync(routing, cancellationToken);
        var probing = ProbeRangeClockAsync(
            routing.PhysicalTreeId, routing.Map.GetPhysicalShardIndices(), startInclusive, endExclusive, cancellationToken);
        await Task.WhenAll(confirming, probing);

        var clock = await probing;
        var confirmed = await confirming;
        var moved = ChangedSlotOwners(routing, confirmed);
        if (moved.Count > 0)
        {
            var movedClock = await ProbeRangeClockAsync(
                confirmed.PhysicalTreeId, moved, startInclusive, endExclusive, cancellationToken);
            clock = movedClock > clock ? movedClock : clock;
        }

        return (confirmed, HybridLogicalClock.Tick(clock));
    }

    /// <summary>
    /// Fails a range delete whose slots are still moving <see cref="RangeDeleteSettleBudget"/>
    /// after its first walks ended: acknowledging it would leave the moved keys alive.
    /// </summary>
    private void ThrowIfRangeDeleteCannotSettle(long firstWalksEnded)
    {
        if (System.Diagnostics.Stopwatch.GetElapsedTime(firstWalksEnded) >= RangeDeleteSettleBudget)
        {
            throw new TimeoutException(
                $"The range delete on tree '{TreeId}' did not finish: its shard map was still changing {RangeDeleteSettleBudget} after the first walk. " +
                "Part of the range may have been deleted. Repeating the call is safe.");
        }
    }
}
