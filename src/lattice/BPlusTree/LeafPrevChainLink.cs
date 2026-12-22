namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// One leaf's persisted key range together with its left-sibling pointer, read
/// in a single grain turn by
/// <see cref="IBPlusLeafGrain.GetKeyRangeAndPrevSiblingAsync"/> so a reverse
/// leaf-chain walk that needs both to advance pays one grain call per leaf
/// instead of two. The mirror of <see cref="LeafChainLink"/>. Not part of the
/// end-user API surface.
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.LeafPrevChainLink)]
[Immutable]
internal readonly record struct LeafPrevChainLink
{
    /// <summary>The leaf's persisted owned-key-range bounds.</summary>
    [Id(0)] public LeafKeyRange KeyRange { get; init; }

    /// <summary>The leaf's left sibling, as <see cref="IBPlusLeafGrain.GetPrevSiblingAsync"/> returns it.</summary>
    [Id(1)] public GrainId? PrevSibling { get; init; }

    /// <summary>
    /// The right sibling, when the leaf's last division created it (#6966);
    /// <see langword="null"/> otherwise, and from an older build.
    /// </summary>
    [Id(2)] public GrainId? DividedInto { get; init; }

    /// <summary>Whether that division is still moving rows.</summary>
    [Id(3)] public bool Dividing { get; init; }

    /// <summary>
    /// How long ago that division ended, or the leaf activated if that is later. Meaningful
    /// only with <see cref="DividedInto"/> and without <see cref="Dividing"/>.
    /// </summary>
    [Id(4)] public TimeSpan SinceDivision { get; init; }

    /// <summary>
    /// Whether the division that made <see cref="DividedInto"/> was still under way at some
    /// point after <paramref name="timestamp"/>, a reading of <see cref="System.Diagnostics.Stopwatch"/>
    /// taken here. What the sibling answered since then may lack rows. Errs towards yes.
    /// </summary>
    public bool DividedSince(long timestamp) =>
        DividedInto is not null
        && (Dividing || SinceDivision <= System.Diagnostics.Stopwatch.GetElapsedTime(timestamp));
}
