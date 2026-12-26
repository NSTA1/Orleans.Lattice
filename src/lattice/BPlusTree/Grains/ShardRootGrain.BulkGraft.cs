using Microsoft.Extensions.Logging;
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
    /// How long calls fail at once after a stored graft could not be completed. Every call completes a stored graft
    /// first, and asking the leaf again each time would hold the shard's turn for most of a second per call.
    /// </summary>
    internal TimeSpan HeldGraftPause { get; set; } = TimeSpan.FromSeconds(2);

    /// <summary>How often a graft that cannot be completed is reported.</summary>
    private static readonly TimeSpan HeldGraftWarningPause = TimeSpan.FromMinutes(1);

    /// <summary>The operation whose graft could not be completed last.</summary>
    private string? _heldGraft;

    /// <summary>The <see cref="Environment.TickCount64"/> until which calls fail at once for it, and from which the next warning is due.</summary>
    private long _graftHeldUntil;
    private long _graftHeldWarningDue;

    /// <summary>
    /// Attaches <paramref name="graft"/>'s leaves behind the last leaf, following the chain from
    /// the leaf the graft names. <c>Attached</c> is <see langword="false"/> when a leaf that is not
    /// one of the graft's begins inside its range: a write beside the append put keys there and a
    /// division followed. No attachment keeps that chain in order, so the graft is given up with
    /// none of its leaves in the tree, and the append's entries are merged instead. The same goes for
    /// a damaged chain that runs in a circle.
    /// </summary>
    private async Task<(bool Attached, long[]? ReadFrontier)> AttachBulkGraftAsync(PendingBulkGraft graft)
    {
        var first = graft.NewLeaves[0];
        var reached = new HashSet<GrainId>();
        for (var attempt = 0; ;)
        {
            var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(graft.ExistingRightmostLeafId);
            var chain = await leaf.GetKeyRangeAndNextSiblingAsync();
            if (attempt == 0 && !reached.Add(graft.ExistingRightmostLeafId))
            {
                // The chain runs in a circle. Such damage does not end by itself, so a stored graft would fail every
                // operation of the shard for good. Every leaf of the circle has a next one, so no other call can have
                // attached the graft there; a chain that only turns back has an end, and there it is attached. Unless
                // an attempt that died has linked it already: then it may still owe rows.
                if (await LeadsToAsync(chain.NextSibling, first.LeafId))
                {
                    throw HoldGraft(graft);
                }

                await GiveUpBulkGraftAsync(graft);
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
                throw HoldGraft(graft);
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
        // them behind. The leaf has its bound already, so this call only hands them back. It is
        // made whether or not the append-fence gate is open, which it is not while any silo joins:
        // a leaf that cannot answer it cannot give its rows up either, so the graft stays stored.
        var separator = graft.NewLeaves[0].SeparatorKey;
        if (chain.KeyRange.HighKeyExclusive is { } high && string.CompareOrdinal(high, separator) <= 0
            && await leaf.NarrowHighKeyAsync(separator, relocationTargets: graft.NewLeaves) is { Rows.Count: > 0 } kept)
        {
            var stranded = kept.Rows.FindAll(row => string.CompareOrdinal(row.Key, separator) >= 0);
            await RelocateStrandedRowsAsync(graft, leaf, stranded);
        }

        var moved = graft with { ExistingRightmostLeafId = next };
        if (state.State.PendingBulkGraft is { } stored && stored.OperationId == graft.OperationId)
        {
            // What a rebuild has noted since this call read the graft stays (issue #7122).
            moved = moved with { EntriesMayBeMissing = stored.EntriesMayBeMissing };
            NoteStructuralRoutingChange(); // #5876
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
                    $"Shard {MyShardIndex} of tree '{TreeId}' could not complete an interrupted division of leaf {leaf.GetGrainId()}, so a bulk append would lose keys. Nothing was appended; retry it. If that keeps failing, restart the silo that hosts the leaf: it completes its division when it opens.");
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
        var reached = new HashSet<GrainId>();
        while (from is { } leaf && leaf != target)
        {
            from = reached.Add(leaf) ? (await grainFactory.GetGrain<IBPlusLeafGrain>(leaf).GetKeyRangeAndNextSiblingAsync()).NextSibling : null;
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
    /// Keeps <paramref name="graft"/> stored, because the leaf it goes behind has not ended its division, and returns
    /// what the call fails with. It is never given up for that (issue #7090): another call can be completing it at the
    /// same time and see the division end, and the old leaf may hold acknowledged rows of the graft's range, which only
    /// a stored graft has moved.
    /// </summary>
    private InvalidOperationException HoldGraft(PendingBulkGraft graft)
    {
        var now = Environment.TickCount64;
        (_heldGraft, _graftHeldUntil) = (graft.OperationId, now + (long)HeldGraftPause.TotalMilliseconds);
        if (now >= _graftHeldWarningDue)
        {
            _graftHeldWarningDue = now + (long)HeldGraftWarningPause.TotalMilliseconds;
            logger.LogWarning(
                "Shard {ShardIndex} of tree '{TreeId}' refuses every call: bulk append '{OperationId}' waits for leaf {LeafId} to end its division, and that leaf may still hold acknowledged rows of the append's range. Each later call tries again. If this lasts, restart the silo that hosts the leaf: it completes its division when it opens. If the leaf cannot open, rebuild the shard's leaf projections with RebuildLeafProjectionAsync (issue #7090).",
                MyShardIndex, TreeId, graft.OperationId, graft.ExistingRightmostLeafId);
        }

        return CreateHeldGraftRefusal(graft);
    }

    /// <summary>The fault of the last attempt to complete a stored graft; tells it from every other refusal of a call.</summary>
    private Exception? _graftFault;

    /// <summary>
    /// Prepares a projection rebuild of the shard. A stored graft that cannot be completed does not refuse it, as it
    /// does every other call: a leaf that cannot open may be what the graft waits for, and the rebuild is what opens
    /// it. The graft stays stored, and the next call completes it.
    /// </summary>
    /// <returns>The graft that is still stored, if any: the walk ends before its leaves.</returns>
    private async Task<PendingBulkGraft?> PrepareForRebuildAsync()
    {
        try
        {
            await PrepareForOperationAsync();
        }
        catch (Exception ex) when (ReferenceEquals(ex, _graftFault))
        {
            logger.LogWarning(
                ex,
                "Shard {ShardIndex} of tree '{TreeId}' rebuilds its leaf projections although bulk append '{OperationId}' could not be completed. The append stays stored, of its new leaves only those that do not open are rebuilt, and the next call completes it.",
                MyShardIndex, TreeId, state.State.PendingBulkGraft?.OperationId);
        }

        return state.State.PendingBulkGraft;
    }

    private void ThrowIfGraftIsHeld(PendingBulkGraft graft)
    {
        if (graft.OperationId == _heldGraft && Environment.TickCount64 < _graftHeldUntil)
        {
            throw CreateHeldGraftRefusal(graft);
        }
    }

    private InvalidOperationException CreateHeldGraftRefusal(PendingBulkGraft graft) => new(
        $"Shard {MyShardIndex} of tree '{TreeId}' could not complete an interrupted division of leaf {graft.ExistingRightmostLeafId}, so bulk append '{graft.OperationId}' is not attached yet. The next operation on the shard retries it.");

    /// <summary>The operation whose graft this activation has linked completely.</summary>
    private string? _linkedGraft;

    /// <summary>
    /// Links the leaves of <paramref name="graft"/> to their parents, each at the one that covers its keys. That need
    /// not be the last one: a batch write beside the append can link halves of later leaves first, and it completes the
    /// graft too, as does the next call when the append broke off. The parents can have divided since (issue #7125).
    /// </summary>
    /// <remarks>
    /// Nothing else links under the gate, so a parent serves until it divides or a leaf lies beyond its range: a usual
    /// append goes down the tree once. A leaf that is linked already is handed to its parent again, which gives it its
    /// parent pointer if the pass before stopped in between.
    /// </remarks>
    private async Task LinkGraftedLeavesAsync(PendingBulkGraft graft)
    {
        using var routingMutation = EnterRoutingMutation();
        await _splitLinkGate.WaitAsync().ConfigureAwait(ConfigureAwaitOptions.ContinueOnCapturedContext);
        try
        {
            // Another call has linked them, or has completed the append, while this one waited.
            if (_linkedGraft == graft.OperationId || state.State.PendingBulkGraft?.OperationId != graft.OperationId)
            {
                return;
            }

            GraftParent? parent = null;
            foreach (var entry in graft.NewLeaves)
            {
                if (RootIsLeafTyped)
                {
                    await LinkSplitLockedAsync(
                        new SplitResult { PromotedKey = entry.SeparatorKey, NewSiblingId = entry.LeafId, ChildIsLeaf = true }, 0);
                    continue;
                }

                if (parent is not { } known || known.FirstChild == entry.LeafId
                    || (known.HighKeyExclusive is { } high && string.CompareOrdinal(entry.SeparatorKey, high) >= 0))
                {
                    parent = known = await FindGraftParentAsync(entry.SeparatorKey);
                }

                // A parent keeps its first leaf without a key, so it would not recognise it and would enter it twice.
                if (known.LeadsToFirstChild && known.FirstChild == entry.LeafId)
                {
                    continue;
                }

                var divided = await ResolveInternalGrain(known.Id).AcceptSplitAsync(entry.SeparatorKey, entry.LeafId);
                InvalidateRoutingTable(known.Id);
                if (divided is not null)
                {
                    await LinkSplitLockedAsync(divided, 1);
                    parent = null;
                }
            }

            _linkedGraft = graft.OperationId;
        }
        finally
        {
            _inFlightChildLinks.Clear();
            _splitLinkGate.Release();
        }
    }

    /// <summary>
    /// A parent of leaves: its first leaf, the key from which on another parent takes over, and whether the key it was
    /// looked up for leads to its first leaf.
    /// </summary>
    private readonly record struct GraftParent(GrainId Id, GrainId FirstChild, string? HighKeyExclusive, bool LeadsToFirstChild);

    /// <summary>The parent whose range covers <paramref name="key"/>, read from the parents themselves.</summary>
    private async Task<GraftParent> FindGraftParentAsync(string key)
    {
        string? high = null;
        var current = state.State.RootNodeId!.Value;
        for (var level = 0; level < MaxTreeDescentLevels; level++)
        {
            var table = await ResolveInternalGrain(current).GetRoutingTableAsync();
            var next = Array.FindIndex(table.SeparatorKeys, 1, separator => string.CompareOrdinal(key, separator) < 0);
            var child = table.ChildIds[next < 0 ? ^1 : next - 1];
            high = LowerBound(high, table.HighKeyExclusive);
            if (table.ChildrenAreLeaves && IsLeafGrainId(child))
            {
                return new GraftParent(current, table.ChildIds[0], high, child == table.ChildIds[0]);
            }

            high = LowerBound(high, next < 0 ? null : table.SeparatorKeys[next]);
            current = child;
        }

        throw new InvalidOperationException(
            $"Shard {MyShardIndex} of tree '{TreeId}' found no parent for key '{key}' within {MaxTreeDescentLevels} levels; the tree may be damaged.");

        static string? LowerBound(string? one, string? other) =>
            one is null || (other is not null && string.CompareOrdinal(other, one) < 0) ? other : one;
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
            NoteStructuralRoutingChange(); // #5876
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
    /// <param name="graft">The graft.</param>
    /// <param name="sortedEntries">The append's entries.</param>
    /// <param name="clearLeaves"><see langword="false"/> when the leaves are in the tree and only their entries may be missing.</param>
    private async Task AppendByMergingAsync(PendingBulkGraft graft, List<KeyValuePair<string, byte[]>> sortedEntries, bool clearLeaves = true)
    {
        await ResolveBelowEdgeAsync(sortedEntries, sortedEntries.Count, HybridLogicalClock.Zero, mirrored: null);
        if (!clearLeaves)
        {
            state.State.LastCompletedBulkOperationId = graft.OperationId;
            await WriteShardStateAsync();
            await MirrorBulkAppendAsync(mirrored: null, sortedEntries);
            return;
        }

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