using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Where a call goes for a key a division has moved off this leaf (issues #6951 and
/// #6959).
/// </summary>
/// <remarks>
/// <para>
/// A division copies each row to the new sibling and then removes it here, and only
/// later does a parent route the moved keys to the sibling. Until then a read still
/// arrives here, and this leaf's own rows no longer say whether the key exists. So a
/// row found here, a tombstone or an expired one included, is an answer; a miss is
/// one only for a key no division has moved.
/// </para>
/// <para>
/// Local rows first is what makes this safe: a row is on the sibling before it leaves
/// this leaf, so a key is always on one of them. A row still here is at least as new as
/// the copy the sibling holds, with one exception: a value with an older stamp that lands
/// here after the newer row has moved is returned until the division's last sweep takes it
/// along (issue #7047).
/// </para>
/// <para>
/// A read is forwarded only to the right. That covers every division, which moves keys
/// right and never left, and it cannot form a cycle: a leaf's reads are not
/// interleaved, so two neighbours forwarding to each other would each wait for the
/// other. A forwarded read takes no mutation scope and no split gate, so it never
/// waits for the division.
/// </para>
/// <para>
/// A conditional write must be decided by the leaf that commits it, so it does wait: it
/// finishes the division as any write does, and then goes whole to the leaf that covers
/// the key.
/// </para>
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// Resolves the leaf that answers for <paramref name="key"/> when this leaf holds no
    /// row for it, or returns <see langword="false"/> when the key's absence here is
    /// final.
    /// </summary>
    private bool TryResolveMovedReadTarget(string key, out GrainId target)
    {
        target = default;
        var high = state.State.HighKeyExclusive;
        if (high is not null && string.CompareOrdinal(key, high) >= 0)
        {
            // Past the declared range: the span forward's own target, which while a
            // division is in flight is the pre-split successor.
            return TryResolveSpanForwardTarget(key, out target, out _);
        }

        // The declared range still covers the key. It has moved only if a division is in
        // flight, the key is in the half it moves, and the chain names the sibling. The
        // recorded intent alone is not enough: until its birth the sibling must not be
        // called (issues #4654 and #4775), and no row leaves here before the chain names it.
        if (!HasInterruptedSplit
            || state.State.SplitSiblingId is not { } sibling
            || state.State.NextSibling != sibling
            || state.State.SplitKey is not { } splitKey
            || string.CompareOrdinal(key, splitKey) < 0)
        {
            return false;
        }

        target = sibling;
        return true;
    }

    /// <summary>The value of a key this leaf holds no row for.</summary>
    private Task<byte[]?> GetMovedAsync(string key) =>
        TryResolveMovedReadTarget(key, out var target)
            ? grainFactory.GetGrain<IBPlusLeafGrain>(target).GetAsync(key)
            : Task.FromResult<byte[]?>(null);

    /// <summary>Whether a key this leaf holds no row for exists.</summary>
    private Task<bool> ExistsMovedAsync(string key) =>
        TryResolveMovedReadTarget(key, out var target)
            ? grainFactory.GetGrain<IBPlusLeafGrain>(target).ExistsAsync(key)
            : Task.FromResult(false);

    /// <summary>
    /// The versioned value of a key this leaf holds no row for, or <see langword="null"/>
    /// when its absence here is final. The routing stamps are dropped: they describe the
    /// leaf that answered, not this one, which is the leaf the caller would send its next
    /// optimistic read to.
    /// </summary>
    private async Task<VersionedValue?> GetMovedWithVersionAsync(string key) =>
        TryResolveMovedReadTarget(key, out var target)
            ? await grainFactory.GetGrain<IBPlusLeafGrain>(target).GetWithVersionAsync(key)
                with { LeafRoutingEpoch = default, LeafRoutingGeneration = 0 }
            : null;

    /// <summary>
    /// Whether another leaf may be the one to decide a conditional write of
    /// <paramref name="key"/>: a division is in flight here, or the key is past this leaf's
    /// range. Never true for a key below the range, which keeps going left as a plain set.
    /// </summary>
    private bool MayBeDecidedElsewhere(string key) => HasInterruptedSplit || IsPastRange(key);

    private bool IsPastRange(string key) =>
        state.State.HighKeyExclusive is { } high && string.CompareOrdinal(key, high) >= 0;

    /// <summary>
    /// Finishes any division in flight and returns the leaf that decides a conditional
    /// write of <paramref name="key"/>, or <see langword="null"/> when it is this one. The
    /// mutation scope covers the wait only, as the write that follows opens its own.
    /// </summary>
    private async Task<(SplitResult? Recovered, GrainId? Decider)> ResolveConditionalWriteLeafAsync(string key)
    {
        SplitResult? recovered = null;
        using (EnterMutationScope())
        {
            do
            {
                if (NeedsSplitRecovery)
                {
                    recovered = SplitResult.Combine(recovered, await RecoverSplitForWriteAsync());
                }
            }
            while (HasInterruptedSplit);
        }

        await HandOnBeforePassingOnAsync();
        return IsPastRange(key) && TryResolveSpanForwardTarget(key, out var target, out _)
            ? (recovered, target)
            : (recovered, null);
    }

    // The two forwards are methods of their own so that their closures are allocated only
    // when a call is forwarded, not by every conditional write.
    private Task<GetOrSetResult> ForwardGetOrSetAsync(GrainId target, string key, byte[] value, WalRoutingStamp routing)
    {
        var sibling = grainFactory.GetGrain<IBPlusLeafGrain>(target);
        return WalFenceSeamRetry.RunAsync(
            () => ForwardedStampedOrPlainAsync(
                target,
                routing,
                () => sibling.GetOrSetStampedAsync(key, value, routing),
                () => sibling.GetOrSetAsync(key, value)),
            WalFenceSeamRetry.CallerLeaf,
            state.State.TreeId);
    }

    private Task<CasResult> ForwardSetIfVersionAsync(
        GrainId target, string key, byte[] value, HybridLogicalClock expectedVersion, WalRoutingStamp routing)
    {
        var sibling = grainFactory.GetGrain<IBPlusLeafGrain>(target);
        return WalFenceSeamRetry.RunAsync(
            () => ForwardedStampedOrPlainAsync(
                target,
                routing,
                () => sibling.SetIfVersionStampedAsync(key, value, expectedVersion, routing),
                () => sibling.SetIfVersionAsync(key, value, expectedVersion)),
            WalFenceSeamRetry.CallerLeaf,
            state.State.TreeId);
    }

    /// <summary>
    /// Adds the division a conditional write waited for to what its commit returned, unless
    /// the commit already hands the same division back as still unlinked.
    /// </summary>
    private static SplitResult? WithRecovered(SplitResult? recovered, SplitResult? committed)
    {
        if (recovered is not null
            && (committed?.NewSiblingId == recovered.NewSiblingId
                || committed?.Additional?.Any(s => s.NewSiblingId == recovered.NewSiblingId) == true))
        {
            return committed;
        }

        return SplitResult.Combine(recovered, committed);
    }

    /// <summary>
    /// Notes a miss in a batched raw read for the leaf that answers it. Allocates only
    /// when a division has moved a requested key.
    /// </summary>
    private void NoteMovedRawRead(string key, int index, ref Dictionary<GrainId, List<int>>? moved)
    {
        if (!TryResolveMovedReadTarget(key, out var target))
        {
            return;
        }

        moved ??= [];
        if (!moved.TryGetValue(target, out var indices))
        {
            moved[target] = indices = [];
        }

        indices.Add(index);
    }

    /// <summary>
    /// Fills the misses <see cref="NoteMovedRawRead"/> noted from the leaves that answer
    /// them, with the same read this leaf was asked for.
    /// </summary>
    private async Task FillMovedRawReadsAsync(
        List<string> keys, List<LwwEntry?> result, Dictionary<GrainId, List<int>> moved, bool visible)
    {
        foreach (var (target, indices) in moved)
        {
            var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(target);
            var asked = indices.ConvertAll(i => keys[i]);
            var rows = visible ? await leaf.GetVisibleRawEntriesAsync(asked) : await leaf.GetRawEntriesAsync(asked);
            for (var i = 0; i < indices.Count; i++)
            {
                result[indices[i]] = rows[i];
            }
        }
    }
}
