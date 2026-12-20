using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The shard root's half of the routed incarnation (issue #6903): a shard of a tree
/// re-created after a purge admits a routed call only from a router that resolved the
/// incarnation it was seeded under.
/// </summary>
/// <remarks>
/// <para>
/// A purge never reaches the routing pairs the stateless routing tier caches, and the
/// first write of the reused id lifts the tombstones of the purged shards (issue
/// #3940). Shard roots refuse only slots a split moved away and copies an alias left,
/// so a router still holding the purged tree's map placed acknowledged writes on shards
/// the re-created tree's map never reads. Each such shard now records the lineage of the
/// registration it was seeded under (<see cref="ShardRootState.IncarnationLineage"/>,
/// set only when <see cref="TreeRegistryEntry.RecreatedAfterPurge"/>), and a routed
/// call addressed to this shard's own tree must carry the same lineage
/// (<see cref="LatticeEventConstants.RoutedIncarnationRequestContextKey"/>). Otherwise it
/// is refused with <see cref="StaleShardRoutingException"/>, which every routing path
/// already answers by re-resolving its pair from the registry - so the refused router
/// learns the new map, as it does after a split.
/// </para>
/// <para>
/// <b>What is not checked.</b> A call with no routed logical id (maintenance, an
/// atomic-write saga's terminal, a split's or fold's migration) and a call routed
/// through an alias (its logical id names another tree) are never checked: neither
/// carries a router's map of this copy. A stamp that is present and different is
/// refused whether or not every silo stamps; a missing stamp is refused only while the
/// <see cref="IRoutedIncarnationGate"/> is open, so a router on an older build keeps
/// working during a rolling upgrade.
/// </para>
/// <para>
/// <b>Ordering.</b> The check runs after the resize, retained-redirect, deletion and
/// retirement gates and after the purge tombstone's admission, so every earlier
/// refusal keeps its signal; and before the seed, so a refused call never re-seeds a
/// shard, claims a routing generation or appends to the WAL.
/// </para>
/// </remarks>
internal sealed partial class ShardRootGrain
{
    private IRoutedIncarnationGate? _routedIncarnationGate;
    private bool _routedIncarnationGateResolved;

    private bool RoutedIncarnationGateOpen()
    {
        if (!_routedIncarnationGateResolved)
        {
            _routedIncarnationGate = context.ActivationServices?.GetService<IRoutedIncarnationGate>();
            _routedIncarnationGateResolved = true;
        }

        return _routedIncarnationGate is { IsOpen: true };
    }

    /// <summary>
    /// Whether the current call may be admitted under <paramref name="incarnation"/>:
    /// it is not routed to this tree's own shards, or its routed stamp is
    /// <paramref name="incarnation"/>, or it carries no stamp while the gate is closed.
    /// Synchronous, for the hot path and the optimistic read's snapshot block.
    /// </summary>
    private bool IsRoutedUnderIncarnation(Guid incarnation)
    {
        if (RequestContext.Get(LatticeEventConstants.RoutedLogicalTreeIdRequestContextKey) is not string routed
            || !string.Equals(routed, TreeId, StringComparison.Ordinal))
        {
            return true;
        }

        return RequestContext.Get(LatticeEventConstants.RoutedIncarnationRequestContextKey) is Guid stamped
            ? stamped == incarnation
            : !RoutedIncarnationGateOpen();
    }

    /// <summary>
    /// The incarnation a seed under <paramref name="entry"/> records, after refusing a
    /// routed call that was resolved under another one - before anything is seeded, so
    /// a router still holding a purged tree's map neither seeds a shard its new map may
    /// not include nor lifts a tombstone. The registry was read in this turn, so the
    /// refusal needs no re-check.
    /// </summary>
    private Guid? AdmitSeedIncarnation(TreeRegistryEntry? entry)
    {
        var incarnation = RoutedIncarnation.Of(entry, TreeId);
        if (incarnation is { } seeded && !IsRoutedUnderIncarnation(seeded))
        {
            throw new StaleShardRoutingException(MyShardIndex, -1, -1);
        }

        return incarnation;
    }

    /// <summary>
    /// <see cref="PrepareForOperationAsync(bool, bool, bool)"/> for a call the recorded
    /// incarnation does not admit: re-checks against the registry, then prepares again.
    /// </summary>
    private async Task<bool> PrepareForOtherIncarnationAsync(bool forWrite, bool purgedAnswersEmpty, bool admitBoundSaga)
    {
        await ReconcileRoutedIncarnationAsync();
        return await PrepareForOperationAsync(forWrite, purgedAnswersEmpty, admitBoundSaga);
    }

    /// <summary>
    /// Refuses the current call unless it is routed under this shard's incarnation; a
    /// no-op on a shard with none. For the entry points that seed their own root.
    /// </summary>
    private async Task EnsureRoutedUnderIncarnationAsync()
    {
        if (state.State.IncarnationLineage is { } incarnation && !IsRoutedUnderIncarnation(incarnation))
        {
            await ReconcileRoutedIncarnationAsync();
        }
    }

    /// <summary>
    /// Settles a routed call whose stamp the recorded incarnation does not match,
    /// against the registry row as it stands now:
    /// <list type="bullet">
    /// <item>The row's incarnation is the call's stamp: the shard's record predates a
    /// lineage change (an alias leaving the tree's own shards and coming back), so it
    /// adopts the stamp and admits the call.</item>
    /// <item>The row routes this tree's own shards but no longer asks for a stamp (an
    /// older build rewrote it without the flag): the shard stops checking, as the
    /// routers that read the row have, and admits the call.</item>
    /// <item>Anything else - another incarnation, no stamp while one is asked for, an
    /// alias elsewhere, no row - refuses with <see cref="StaleShardRoutingException"/>,
    /// so the router re-resolves its pair and retries. It then stamps the row's
    /// lineage, which this shard either holds or adopts, so the refusal converges.</item>
    /// </list>
    /// </summary>
    private async Task ReconcileRoutedIncarnationAsync()
    {
        var stamped = RequestContext.Get(LatticeEventConstants.RoutedIncarnationRequestContextKey) as Guid?;
        var entry = await grainFactory.GetLatticeRegistry().GetEntryAsync(TreeId);
        if (RoutedIncarnation.Of(entry, TreeId) is { } current)
        {
            if (stamped == current)
            {
                state.State.IncarnationLineage = current;
                return;
            }
        }
        else if (entry is not null
            && (entry.PhysicalTreeId is null || string.Equals(entry.PhysicalTreeId, TreeId, StringComparison.Ordinal)))
        {
            state.State.IncarnationLineage = null;
            return;
        }

        throw new StaleShardRoutingException(MyShardIndex, -1, -1);
    }
}
