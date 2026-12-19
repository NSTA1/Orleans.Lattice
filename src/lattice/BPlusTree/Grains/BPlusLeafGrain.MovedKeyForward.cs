namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Key-addressed operations on a key this leaf has handed to a sibling but that
/// routing can still send here (issue #5847).
/// </summary>
/// <remarks>
/// <para>
/// A division moves the rows at or above its split key to the new sibling batch
/// by batch, narrows this leaf's span, and only then does a parent learn the
/// separator that routes those keys to the sibling. Until the parent does,
/// every moved key still reaches this leaf, which no longer holds it. Inline, the
/// root turn that carried the division and its link held reads off the moved
/// range for that whole time; once the division completes on the leaf's own
/// turn, nothing does, so a read answered from this leaf's rows alone reports an
/// acknowledged key absent.
/// </para>
/// <para>
/// The remedy is the B-link "move right": an operation that finds no row here
/// for a moved key is served by the leaf that now holds it. Only an absent row
/// is forwarded. A row still here - one not yet transferred, or a newer write
/// that landed before the narrow - is authoritative, and so is a tombstone. Once
/// the span has narrowed no row at or above the bound can remain here (the
/// straggler sweep and the narrow run in one synchronous step), so an absent row
/// is held by the target or by nobody.
/// </para>
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// Resolves the leaf that holds <paramref name="key"/> when this leaf has no
    /// row for it and may have moved it: at or above the split key of a division
    /// still transferring rows (the new sibling), or at or above this leaf's high
    /// bound (its successor, resolved exactly as span admission resolves a write).
    /// Returns <see langword="false"/> for a key this leaf owns, so the common miss
    /// costs two field reads.
    /// </summary>
    private bool TryResolveMovedKeyTarget(string key, out GrainId target)
    {
        var high = state.State.HighKeyExclusive;
        if (HasInterruptedSplit
            && state.State.SplitKey is { } splitKey
            && state.State.SplitSiblingId is { } sibling
            && string.CompareOrdinal(key, splitKey) >= 0
            && (high is null || string.CompareOrdinal(key, high) < 0)
            && !sibling.Equals(context.GrainId))
        {
            target = sibling;
            return true;
        }

        if (high is not null && string.CompareOrdinal(key, high) >= 0)
        {
            return TryResolveSpanForwardTarget(key, out target, out _);
        }

        target = default;
        return false;
    }

    private IBPlusLeafGrain MovedKeyLeaf(GrainId target) => grainFactory.GetGrain<IBPlusLeafGrain>(target);

    /// <summary>Records <paramref name="index"/> of a batch under the leaf now holding its key.</summary>
    private static void AddMovedKey(
        ref Dictionary<GrainId, List<int>>? moved, GrainId target, int index)
    {
        moved ??= [];
        if (!moved.TryGetValue(target, out var indices))
        {
            moved[target] = indices = [];
        }

        indices.Add(index);
    }

    /// <summary>
    /// The decision a conditional write (<c>GetOrSet</c>, version-checked set)
    /// takes from this leaf's row is wrong for a key it has moved: an absent row
    /// reads as "no value" while the sibling holds one. While a division is still
    /// transferring, such a write first waits for it, as a plain write's recovery
    /// does, so it is never sent to the sibling before this leaf narrows. Returns
    /// the division the wait completed, for the caller to report.
    /// </summary>
    private async Task<SplitResult?> AwaitTransferForMovedKeyAsync(string key)
    {
        if (HasInterruptedSplit
            && state.State.SplitKey is { } splitKey
            && string.CompareOrdinal(key, splitKey) >= 0
            && !Cache.TryGetRow(key, out _))
        {
            return await RecoverSplitForWriteAsync();
        }

        return null;
    }

    /// <summary>
    /// The span forward a conditional write on a moved key takes once this leaf
    /// has narrowed: the same target a plain write's span admission picks.
    /// </summary>
    private bool TryResolveNarrowedMovedKeyTarget(string key, out GrainId target)
    {
        if (!HasInterruptedSplit
            && state.State.HighKeyExclusive is { } high
            && string.CompareOrdinal(key, high) >= 0
            && !Cache.TryGetRow(key, out _))
        {
            return TryResolveSpanForwardTarget(key, out target, out _);
        }

        target = default;
        return false;
    }
}
