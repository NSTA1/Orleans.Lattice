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
    /// <summary>How often a graft asks one leaf again before it fails and stays pending for the next operation.</summary>
    private const int MaxGraftAttemptsPerLeaf = 3;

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
        for (var attempt = 0; ;)
        {
            var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(graft.ExistingRightmostLeafId);
            var chain = await leaf.GetKeyRangeAndNextSiblingAsync();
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
                throw new InvalidOperationException(
                    $"Shard {MyShardIndex} of tree '{TreeId}' could not complete an interrupted division, so bulk append '{graft.OperationId}' is not attached yet. The next operation on the shard retries it.");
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
        if (chain.NextSibling is not { } next || next == graft.NewLeaves[0].LeafId)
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

    /// <summary>Whether the leaf chain from <paramref name="from"/> reaches <paramref name="target"/>.</summary>
    private async Task<bool> LeadsToAsync(GrainId? from, GrainId target)
    {
        while (from is { } leaf && leaf != target)
        {
            from = (await grainFactory.GetGrain<IBPlusLeafGrain>(leaf).GetKeyRangeAndNextSiblingAsync()).NextSibling;
        }

        return from is not null;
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
    }

    /// <summary>
    /// Completes a bulk append whose leaves could not be attached: every entry is merged into the
    /// leaf the routing names, as entries below the shard's right edge are. The leaves it created
    /// stay outside the tree, as those of an append that failed before its graft do.
    /// </summary>
    private async Task AppendByMergingAsync(string operationId, List<KeyValuePair<string, byte[]>> sortedEntries)
    {
        await ResolveBelowEdgeAsync(sortedEntries, sortedEntries.Count, HybridLogicalClock.Zero, mirrored: null);
        state.State.LastCompletedBulkOperationId = operationId;
        await WriteShardStateAsync();
        await MirrorBulkAppendAsync(mirrored: null, sortedEntries);
    }
}