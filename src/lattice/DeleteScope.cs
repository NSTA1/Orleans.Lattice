namespace Orleans.Lattice;

/// <summary>
/// What a leaf knew of undecided atomic batches when it stamped a delete, so that an opening gives
/// the result the leaf had (issue #7006). A batch's commit and a delete can lie in different log
/// partitions, and neither their stamps nor their offsets say which of them the leaf applied first.
/// </summary>
/// <remarks>
/// <para>
/// A prepare this leaf stamped below the delete was there when the delete came. If it is neither
/// spared nor from an open batch, its batch had been settled by then, and the delete removed its
/// value: a commit read later must not bring it back.
/// </para>
/// <para>
/// A plain value of an open batch is spared by key, which needs no order: it stays if the key had
/// no value to delete, and otherwise loses to the delete's newer stamp, as it did on the leaf. A
/// CRDT change is added to what the row holds, so there the order counts, and the batch is named:
/// the opening applies the delete first and the commit after it.
/// </para>
/// <para>
/// A prepare that brought its stamp from another leaf, shard or cluster can lie below the delete and
/// still have arrived after it. There the log positions decide (<see cref="CarriedPreparesUpTo"/>):
/// unlike a clock they are the same for every leaf, so one that came later never looks older.
/// </para>
/// </remarks>
[GenerateSerializer]
[Alias(TypeAliases.DeleteScope)]
[Immutable]
internal sealed record DeleteScope
{
    /// <summary>A single delete no undecided batch touches, as nearly all are.</summary>
    public static DeleteScope NoneOpen { get; } = new();

    /// <summary>The undecided batches with a CRDT change on a covered key, or <see langword="null"/> for none.</summary>
    [Id(0)] public Guid[]? OpenBatches { get; init; }

    /// <summary>
    /// The keys the delete left alone, or <see langword="null"/> for none: those without a value
    /// that an undecided batch had prepared one for, and those whose CRDT row was newer.
    /// </summary>
    [Id(1)] public string[]? SparedKeys { get; init; }

    /// <summary>A range delete's lowest key the leaf answered for, or <see langword="null"/> for no bound.</summary>
    [Id(2)] public string? LowKeyInclusive { get; init; }

    /// <summary>The end of the keys the leaf answered for, or <see langword="null"/> for no bound.</summary>
    [Id(3)] public string? HighKeyExclusive { get; init; }

    /// <summary>
    /// Per log partition, the highest offset of a prepare with a stamp from elsewhere that the leaf
    /// had taken in when it stamped the delete, or <see langword="null"/> if it knew of none, and
    /// from an older build. An older decoder skips it.
    /// </summary>
    [Id(4)] public long[]? CarriedPreparesUpTo { get; init; }

    /// <summary>
    /// Whether the leaf that wrote <paramref name="delete"/>, which carries this scope, had taken in
    /// the prepare recorded there. <see langword="false"/> if that is not known.
    /// </summary>
    public bool HadTakenIn(in LatticeMutation delete, in CarriedPrepareRecord prepare) =>
        delete.ShardIndex == prepare.Shard && CarriedPreparesUpTo is { } upTo
        && (uint)prepare.Partition < (uint)upTo.Length && prepare.Offset <= upTo[prepare.Partition];

    /// <summary>
    /// Whether <paramref name="delete"/>, which carries this scope, removed <paramref name="key"/>
    /// if it had a value. Every leaf of a shard reads a range delete's record, but it says nothing
    /// about another leaf's keys: that leaf wrote its own, or had nothing to delete.
    /// </summary>
    public bool Covers(in LatticeMutation delete, string key) => delete.Kind == MutationKind.Delete
        ? key == delete.Key && SparedKeys is null
        : string.CompareOrdinal(key, delete.Key) >= 0 && string.CompareOrdinal(key, delete.EndExclusiveKey) < 0
            && (LowKeyInclusive is null || string.CompareOrdinal(key, LowKeyInclusive) >= 0)
            && (HighKeyExclusive is null || string.CompareOrdinal(key, HighKeyExclusive) < 0)
            && delete.MatchedKeys?.Contains(key) != false
            && SparedKeys?.AsSpan().Contains(key) != true;
}
