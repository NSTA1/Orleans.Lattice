namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// One leaf's persisted key range together with its right-sibling pointer, read
/// in a single grain turn by
/// <see cref="IBPlusLeafGrain.GetKeyRangeAndNextSiblingAsync"/> so a bounded
/// leaf-chain walk that needs both to advance pays one grain call per leaf
/// instead of two. Not part of the end-user API surface.
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.LeafChainLink)]
[Immutable]
internal readonly record struct LeafChainLink
{
    /// <summary>The leaf's persisted owned-key-range bounds.</summary>
    [Id(0)] public LeafKeyRange KeyRange { get; init; }

    /// <summary>The leaf's right sibling, as <see cref="IBPlusLeafGrain.GetNextSiblingAsync"/> returns it.</summary>
    [Id(1)] public GrainId? NextSibling { get; init; }

    /// <summary>
    /// Whether the leaf was dividing when it gave the count or keys this link came with, and
    /// so answered for the whole range it declares, the half it is moving to a new sibling
    /// included (#6966). <see cref="NextSibling"/> then names the leaf after that sibling, or
    /// the sibling itself when what follows it is not known. Set only by <see cref="IBPlusLeafGrain.CountAndNextSiblingAsync"/> and
    /// <see cref="IBPlusLeafGrain.GetKeysAndNextSiblingAsync"/>; <see langword="false"/> from an
    /// older build.
    /// </summary>
    [Id(2)] public bool Dividing { get; init; }

    /// <summary>
    /// Whether the leaf was dividing and answered only for the rows it still held (#7102).
    /// <see cref="NextSibling"/> then names the new sibling, which begins below the upper bound this
    /// leaf declares, so a walk must not go on from that bound. <see langword="false"/> from an older
    /// build, and from the reads that set <see cref="Dividing"/>.
    /// </summary>
    [Id(3)] public bool NextBeginsBelowHigh { get; init; }

    /// <summary>Whether that answer already reached the end of the chain.</summary>
    public bool AnsweredToTheEnd => Dividing && KeyRange.HighKeyExclusive is null;
}
