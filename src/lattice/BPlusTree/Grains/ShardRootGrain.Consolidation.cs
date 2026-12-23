using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Online shard-consolidation surface for the shard root: the two entry seams
/// a consolidation coordinator needs that an adaptive split does not.
/// <para>
/// Consolidation reuses the split's per-shard shadow-write primitive verbatim
/// for the <i>donor</i> side - <c>BeginSplitAsync</c>, <c>EnterRejectPhaseAsync</c>
/// and <c>CompleteSplitAsync</c> are directionally agnostic and already
/// mirror, freeze and retire a set of virtual slots. What the split has no
/// need for, and consolidation cannot work without, is the <i>survivor</i>
/// side:
/// </para>
/// <list type="number">
/// <item><description>
/// <see cref="ReclaimSlotsAsync"/> - the survivor is very often the shard the
/// donor was originally split <em>out of</em>, in which case it still carries
/// those slots in its permanent
/// <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.MovedAwaySlots"/>
/// map and its leaves still carry the matching seal. Re-pointing the routing
/// map onto a survivor in that state would make every reclaimed key
/// permanently unreachable: the map sends the reader to the survivor, the
/// survivor's gate throws <see cref="StaleShardRoutingException"/> pointing
/// back at the donor, the reader refreshes and is sent to the survivor again.
/// Reclaiming lifts both seals so the survivor serves the slots it now owns.
/// </description></item>
/// <item><description>
/// <see cref="AbortSplitAsync"/> - lets a consolidation that is cancelled
/// before the routing map flips put the donor back exactly as it was.
/// <c>CompleteSplitAsync</c> cannot be used for that, because it promotes the
/// slots into the permanent moved-away map, which is precisely the record an
/// abandoned operation must not leave behind.
/// </description></item>
/// </list>
/// <para>
/// <b>Durability boundary.</b> These shard-root seams only reclaim survivor
/// slots or abort a donor before the routing map flips. The terminal
/// consolidation coordinator is responsible for retiring the donor's storage
/// after the final drain; until that step succeeds, the routing-map change and
/// the storage release remain separately recoverable.
/// </para>
/// </summary>
internal sealed partial class ShardRootGrain
{
    /// <inheritdoc />
    public async Task<int> ReclaimSlotsAsync(int[] sortedSlots, int virtualShardCount)
    {
        using var structuralRouting = EnterStructuralRouting(); // #5876
        ArgumentNullException.ThrowIfNull(sortedSlots);
        if (virtualShardCount <= 0)
            throw new ArgumentOutOfRangeException(nameof(virtualShardCount), "Must be greater than 0.");

        if (sortedSlots.Length == 0) return 0;

        for (var i = 0; i < sortedSlots.Length; i++)
        {
            if (sortedSlots[i] < 0 || sortedSlots[i] >= virtualShardCount)
                throw new ArgumentOutOfRangeException(nameof(sortedSlots),
                    $"Slot {sortedSlots[i]} is outside [0, {virtualShardCount}).");
        }

        // Refuse to reclaim while this shard is itself donating the same
        // slots away through an active split. Lifting the seal underneath a
        // live split would resurrect orphan values on slots whose new owner
        // is already authoritative. The coordinator serialises consolidation
        // behind any in-flight split, so this is a defence in depth rather
        // than an expected path.
        var sip = state.State.SplitInProgress;
        if (sip is not null && sip.VirtualShardCount == virtualShardCount)
        {
            for (var i = 0; i < sortedSlots.Length; i++)
            {
                if (sip.IsMovedSlot(sortedSlots[i]))
                    throw new InvalidOperationException(
                        $"Shard {MyShardIndex} cannot reclaim slot {sortedSlots[i]} while an adaptive split is migrating it to shard {sip.ShadowTargetShardIndex}.");
            }
        }

        var moved = state.State.MovedAwaySlots;
        var recordedVsc = state.State.MovedAwayVirtualShardCount;

        // Nothing sealed at the shard layer under this virtual shard count
        // means nothing to lift at the leaf layer either: the leaf seal is
        // only ever written by MarkLeavesMovedAwayAsync, which writes the
        // shard record in the same operation.
        if (moved.Count == 0 || recordedVsc != virtualShardCount)
        {
            await EndFoldAdmissionOfAsync(sortedSlots, virtualShardCount);
            return 0;
        }

        var removed = 0;
        for (var i = 0; i < sortedSlots.Length; i++)
        {
            if (moved.ContainsKey(sortedSlots[i])) removed++;
        }

        if (removed == 0)
        {
            await EndFoldAdmissionOfAsync(sortedSlots, virtualShardCount);
            return 0;
        }

        // Keep the routing fence until every leaf has durably lifted its seal.
        // Removing it first loses the retry obligation if a leaf RPC fails:
        // a reactivated shard sees no moved slots and skips the remaining
        // leaves, which still return null for retained keys (issue #4832).
        // The coordinator has already drained the frozen donor, so unsealed
        // leaf data is authoritative, while routed reads remain fenced here.
        var leavesUnmarked = await UnmarkLeavesMovedAwayAsync(sortedSlots, virtualShardCount);

        var remaining = new Dictionary<int, int>(moved);
        for (var i = 0; i < sortedSlots.Length; i++)
            remaining.Remove(sortedSlots[i]);
        state.State.MovedAwaySlots = remaining;
        if (remaining.Count == 0)
            state.State.MovedAwayVirtualShardCount = null;

        // The fold that brings these slots needs no admission once they are not sealed (#6987).
        var admission = state.State.FoldAdmission;
        var endsAdmission = AdmitsAnyOf(sortedSlots, virtualShardCount);
        if (endsAdmission)
            state.State.FoldAdmission = null;

        try
        {
            await WriteShardStateAsync();
        }
        catch
        {
            state.State.MovedAwaySlots = moved;
            state.State.MovedAwayVirtualShardCount = recordedVsc;
            state.State.FoldAdmission = admission;
            throw;
        }

        _foldAdmissionEndUnfenced |= endsAdmission;
        await FenceEndedFoldAdmissionAsync();

        logger.LogInformation(
            "Shard {ShardIndex} of tree {TreeId} reclaimed {SlotCount} virtual slot(s) across {LeafCount} leaf/leaves during consolidation.",
            MyShardIndex, TreeId, removed, leavesUnmarked);

        return removed;
    }

    /// <summary>
    /// Whether <see cref="AbortSplitAsync"/> has cleared the migration record in memory and not
    /// yet in storage.
    /// </summary>
    private bool _abortUnsaved;

    /// <inheritdoc />
    public async Task AbortSplitAsync()
    {
        var sip = state.State.SplitInProgress;
        if (sip is null)
        {
            // The caller repeats an abort whose write failed. Without this write the stored
            // record would return with the next activation, and nothing would own it (#6981).
            if (_abortUnsaved)
            {
                await WriteShardStateAsync();
                _abortUnsaved = false;
            }

            return;
        }

        // Past the freeze the donor's leaves have been sealed and the routing
        // map may already have flipped, so the operation is no longer
        // reversible. Refusing here is what keeps "cancel" a safe verb: a
        // caller can always ask, and can never tear a half-flipped tree.
        if (sip.Phase is ShardSplitPhase.Reject or ShardSplitPhase.Complete)
            throw new InvalidOperationException(
                $"Shard {MyShardIndex} of tree '{TreeId}' cannot abort a slot migration that has already reached phase {sip.Phase}.");

        NoteStructuralRoutingChange(); // #5876
        state.State.SplitInProgress = null;
        _abortUnsaved = true;
        await WriteShardStateAsync();
        _abortUnsaved = false;
    }

    /// <summary>
    /// Walks this shard's leaf chain lifting the moved-away seal for
    /// <paramref name="sortedSlots"/> on every leaf, and returns the number of
    /// leaves visited. Idempotent: a leaf that carries no seal for the given
    /// slots is a no-op, so a re-driven reclaim after a crash converges.
    /// </summary>
    private async Task<int> UnmarkLeavesMovedAwayAsync(int[] sortedSlots, int virtualShardCount)
    {
        if (state.State.RootNodeId is null) return 0;

        await PrepareForOperationAsync();

        // Decided by node TYPE rather than the RootIsLeaf flag so a corrupt
        // flag over an internal root descends to the leftmost leaf instead of
        // blind-casting, matching MarkLeavesMovedAwayAsync.
        var leafId = RootIsLeafTyped
            ? state.State.RootNodeId!.Value
            : (await GetLeftmostLeafIdAsync())!.Value;

        // Same shape as MarkLeavesMovedAwayAsync: the walk stays inside this
        // turn because whole-walk atomicity is what makes the unseal
        // unobservable ("no read crosses the freeze observing an unsealed leaf
        // under a frozen shard"), but the per-leaf writes fan out rather than
        // running serially. See FanOutOverLeafChainAsync and issue 1960.
        return await FanOutOverLeafChainAsync(
            leafId,
            nameof(UnmarkLeavesMovedAwayAsync),
            leaf => leaf.UnmarkSlotsMovedAwayAsync(sortedSlots, virtualShardCount));
    }
}
