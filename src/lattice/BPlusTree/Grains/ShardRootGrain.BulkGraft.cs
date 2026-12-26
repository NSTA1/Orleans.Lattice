using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Attaches a bulk append's leaves behind the shard's real last leaf (issue #7090). The leaf the
/// append looked up can divide at any time until its leaves are attached: the fill can take it
/// over its byte limit, and so can a write beside the append. Attaching behind the old half would
/// drop the new one from the leaf chain, and its keys with it.
/// </summary>
internal sealed partial class ShardRootGrain
{
    /// <summary>
    /// How often a graft asks one leaf again before it fails and stays pending for the next
    /// operation. A leaf keeps an interrupted division without a fault only while its projection is
    /// being rebuilt; its next activation resumes the division.
    /// </summary>
    private const int MaxGraftAttemptsPerLeaf = 4;

    /// <summary>The pause before a graft asks the same leaf again, doubled each time.</summary>
    private static readonly TimeSpan GraftAttemptPause = TimeSpan.FromMilliseconds(100);

    /// <summary>
    /// Attaches <paramref name="graft"/>'s leaves behind the last leaf, following the chain from
    /// the leaf the graft names. <c>Attached</c> is <see langword="false"/> when a leaf that is not
    /// one of the graft's begins inside its range: a write beside the append put keys there and a
    /// division followed. No attachment keeps that chain in order, so the graft is given up with
    /// none of its leaves in the tree, and the append's entries are merged instead.
    /// </summary>
    private async Task<(bool Attached, long[]? ReadFrontier)> AttachBulkGraftAsync(PendingBulkGraft graft)
    {
        var first = graft.NewLeaves[0];
        var walk = new WalkToTheRight();
        for (var attempt = 0; ;)
        {
            var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(graft.ExistingRightmostLeafId);
            var chain = await leaf.GetKeyRangeAndNextSiblingAsync();
            if (attempt == 0 && !walk.Reaches(graft.ExistingRightmostLeafId, chain))
            {
                // Pending, it would fail every operation of the shard from now on.
                await GiveUpUnlinkedBulkGraftAsync(graft, chain.NextSibling);
                return (false, null);
            }

            if (chain.KeyRange.LowKeyInclusive is { } low && string.CompareOrdinal(first.SeparatorKey, low) <= 0)
            {
                if (await LeadsToAsync(chain.NextSibling, first.LeafId))
                {
                    return (true, null);
                }

                await GiveUpBulkGraftAsync(graft);
                return (false, null);
            }

            // Read before the narrow because a leaf on 10.6.0 cannot refuse it: there a
            // division between the two calls still goes unseen.
            if (chain.NextSibling is null || chain.NextSibling == first.LeafId)
            {
                // Before the leaf links the graft: a division after that names its own new half.
                await grainFactory.GetGrain<IBPlusLeafGrain>(first.LeafId).SetPrevSiblingAsync(graft.ExistingRightmostLeafId);
                var (attached, readFrontier) = await NarrowAndRelocateAsync(graft, leaf, chain.KeyRange.HighKeyExclusive);
                if (attached)
                {
                    return (true, readFrontier);
                }
            }

            if (await MoveGraftBehindNewHalfAsync(graft, leaf) is { } moved)
            {
                (graft, attempt) = (moved, 0);
            }
            else if (++attempt == MaxGraftAttemptsPerLeaf)
            {
                if (chain.NextSibling is { } behind && behind != first.LeafId)
                {
                    // The leaf still declares keys of the next one. Whatever keeps it so may last.
                    await GiveUpUnlinkedBulkGraftAsync(graft, behind);
                    return (false, null);
                }

                throw new InvalidOperationException(
                    $"Shard {MyShardIndex} of tree '{TreeId}' could not complete an interrupted division, so bulk append '{graft.OperationId}' is not attached yet. The next operation on the shard retries it.");
            }
            else
            {
                await Task.Delay(GraftAttemptPause * (1 << (attempt - 1)));
            }
        }
    }

    /// <summary>
    /// Has <paramref name="leaf"/>'s division completed and linked, and stores
    /// <paramref name="graft"/> anew with the new half as the leaf to attach behind. Returns
    /// <see langword="null"/> when nothing but the graft is behind the leaf.
    /// </summary>
    private async Task<PendingBulkGraft?> MoveGraftBehindNewHalfAsync(PendingBulkGraft graft, IBPlusLeafGrain leaf)
    {
        await LinkLeavesBehindAsync(leaf, required: false);
        var chain = await leaf.GetKeyRangeAndNextSiblingAsync();
        if (chain.NextSibling is not { } next || next == graft.NewLeaves[0].LeafId || !await HasEndedDivisionAsync(chain))
        {
            return null;
        }

        // An attempt that attached the graft here and died before it moved this leaf's rows left
        // them behind. The leaf has its bound already, so this call only hands them back.
        var separator = graft.NewLeaves[0].SeparatorKey;
        if (BulkGraftSeamsAvailable
            && chain.KeyRange.HighKeyExclusive is { } high && string.CompareOrdinal(high, separator) <= 0
            && await leaf.NarrowHighKeyAsync(separator, relocationTargets: graft.NewLeaves) is { Rows.Count: > 0 } kept)
        {
            var stranded = kept.Rows.FindAll(row => string.CompareOrdinal(row.Key, separator) >= 0);
            await RelocateStrandedRowsAsync(graft, leaf, stranded);
        }

        var moved = graft with { ExistingRightmostLeafId = next };
        if (state.State.PendingBulkGraft?.OperationId == graft.OperationId)
        {
            state.State.PendingBulkGraft = moved;
            await WriteShardStateAsync();
        }

        return moved;
    }

    /// <summary>
    /// The leaf behind <paramref name="leaf"/> once its division has ended and is linked. Until then the old half still
    /// declares and takes the new one's keys, so an append must not go past it (issue #7084).
    /// </summary>
    private async Task<GrainId?> FollowDividedLeafAsync(IBPlusLeafGrain leaf)
    {
        for (var attempt = 1; ; attempt++)
        {
            await LinkLeavesBehindAsync(leaf);
            var chain = await leaf.GetKeyRangeAndNextSiblingAsync();
            if (await HasEndedDivisionAsync(chain))
            {
                return chain.NextSibling;
            }

            if (attempt == MaxGraftAttemptsPerLeaf)
            {
                throw new InvalidOperationException(
                    $"Shard {MyShardIndex} of tree '{TreeId}' could not complete an interrupted division, so a bulk append would lose keys. Nothing was appended; retry it.");
            }

            await Task.Delay(GraftAttemptPause * (1 << (attempt - 1)));
        }
    }

    /// <summary>
    /// Whether the leaf of <paramref name="chain"/> no longer declares keys of the leaf behind it. One that begins
    /// before it is not its new half: such a chain turns back, and the walk along it ends there.
    /// </summary>
    private async Task<bool> HasEndedDivisionAsync(LeafChainLink chain) =>
        chain.NextSibling is not { } next
        || (await grainFactory.GetGrain<IBPlusLeafGrain>(next).GetKeyRangeAndNextSiblingAsync()).KeyRange.LowKeyInclusive is not { } from
        || (chain.KeyRange.HighKeyExclusive is { } to && string.CompareOrdinal(to, from) <= 0)
        || (chain.KeyRange.LowKeyInclusive is { } own && string.CompareOrdinal(from, own) < 0);

    /// <summary>Whether the leaf chain from <paramref name="from"/> reaches <paramref name="target"/>.</summary>
    private async Task<bool> LeadsToAsync(GrainId? from, GrainId target)
    {
        var walk = new WalkToTheRight();
        while (from is { } leaf && leaf != target)
        {
            var link = await grainFactory.GetGrain<IBPlusLeafGrain>(leaf).GetKeyRangeAndNextSiblingAsync();
            from = walk.Reaches(leaf, link) ? link.NextSibling : null;
        }

        return from is not null;
    }

    /// <summary>
    /// Bounds a walk along the leaf chain, which runs in the shard root's turn: a chain that turns back or runs in a
    /// circle would otherwise block the shard for good.
    /// </summary>
    private sealed class WalkToTheRight
    {
        private readonly HashSet<GrainId> _reached = [];
        private string? _low;

        /// <summary>Whether <paramref name="leaf"/> is new to the walk and does not begin before the one reached last.</summary>
        internal bool Reaches(GrainId leaf, LeafChainLink link)
        {
            var low = link.KeyRange.LowKeyInclusive;
            if (!_reached.Add(leaf) || (_low is not null && low is not null && string.CompareOrdinal(low, _low) < 0))
            {
                return false;
            }

            _low = low ?? _low;
            return true;
        }
    }

    /// <summary>
    /// Gives <paramref name="graft"/> up unless its first leaf is already in the chain from <paramref name="next"/> on.
    /// Then an attempt that died has linked it, and the leaf it was linked behind may still hold acknowledged rows of
    /// its range: only the pending graft keeps them there until they are moved. So the graft stays, and the call fails.
    /// </summary>
    private async Task GiveUpUnlinkedBulkGraftAsync(PendingBulkGraft graft, GrainId? next)
    {
        if (await LeadsToAsync(next, graft.NewLeaves[0].LeafId))
        {
            throw new InvalidOperationException(
                $"Shard {MyShardIndex} of tree '{TreeId}' could not complete an interrupted division behind which bulk append '{graft.OperationId}' is already linked. The next operation on the shard retries it.");
        }

        await GiveUpBulkGraftAsync(graft);
    }

    private async Task GiveUpBulkGraftAsync(PendingBulkGraft graft)
    {
        if (state.State.PendingBulkGraft?.OperationId != graft.OperationId)
        {
            return;
        }

        NoteStructuralRoutingChange(); // #5876
        state.State.PendingBulkGraft = null;
        try
        {
            await WriteShardStateAsync();
        }
        catch
        {
            state.State.PendingBulkGraft = graft;
            throw;
        }

        await FinishBulkSwitchAsync(graft.OperationId, [], relocated: false, closeNow: false, applyHint: false);
    }

    /// <summary>
    /// Completes a bulk append whose leaves could not be attached: every entry is merged into the
    /// leaf the routing names, as entries below the shard's right edge are. The leaves it created
    /// are then cleared: nothing reads or writes them, and their materialiser pins would hold the
    /// tree's WAL back.
    /// </summary>
    /// <remarks>
    /// They are recorded as owed a clear in the write that completes the append, never earlier. Their
    /// ids are derived from the operation, so until then a retry can still find and count on them.
    /// </remarks>
    private async Task AppendByMergingAsync(PendingBulkGraft graft, List<KeyValuePair<string, byte[]>> sortedEntries)
    {
        await ResolveBelowEdgeAsync(sortedEntries, sortedEntries.Count, HybridLogicalClock.Zero, mirrored: null);
        if (HasHandOffStorage())
        {
            // The fence that closes the switch would write a marker row for each of the leaves.
            await UpdateHandOffMarkerAsync(m => m.BulkLeafCounts.Remove(graft.OperationId));
        }

        state.State.LastCompletedBulkOperationId = graft.OperationId;
        foreach (var leaf in graft.NewLeaves)
        {
            if (!state.State.PendingLeafClears.Contains(leaf.LeafId))
                state.State.PendingLeafClears.Add(leaf.LeafId);
        }

        await WriteShardStateAsync();
        await MirrorBulkAppendAsync(mirrored: null, sortedEntries);
        await RetryPendingLeafClearsAsync();
    }

    /// <summary>
    /// Carries out the clears owed to <paramref name="leaves"/> before a bulk append creates them.
    /// An operation id that comes back later derives the same leaf ids again, and a clear still owed
    /// from its first use would delete the new leaf.
    /// </summary>
    private async Task ClearLeavesOwedBeforeReuseAsync(GrainId[] leaves)
    {
        if (state.State.PendingLeafClears.Count == 0)
        {
            return;
        }

        var reused = false;
        foreach (var leaf in leaves)
        {
            if (!state.State.PendingLeafClears.Contains(leaf))
                continue;

            reused = true;
            if (!await TryClearPendingLeafAsync(leaf, "an unused bulk append"))
            {
                throw new InvalidOperationException(
                    $"Shard {MyShardIndex} of tree '{TreeId}' could not clear a leaf left over from an earlier bulk append of the same id. Nothing was appended; retry it.");
            }
        }

        if (reused)
        {
            await WriteShardStateAsync();
            _pendingLeafClearsNeedPersist = false;
        }
    }
}