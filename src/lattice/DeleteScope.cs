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
/// A plain value of an open batch needs no word: it stays if the key had no value to delete, since a
/// range delete does not list the key then, and otherwise loses to the delete's newer stamp, as it did on
/// the leaf. A CRDT change is added to what the row holds, so there the order counts, and the batch is
/// named: the opening applies the delete first and the commit after it.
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
    /// The key of a single delete that left it alone because its CRDT row was newer, or
    /// <see langword="null"/>. A range delete does not list such a key.
    /// </summary>
    [Id(1)] public string[]? SparedKeys { get; init; }

    // Ids 2 and 3 were used by builds that were never released.

    /// <summary>
    /// Per log partition, the highest offset of a prepare with a stamp from elsewhere that the leaf
    /// had taken in when it stamped the delete, or <see langword="null"/> if it knew of none, and
    /// from an older build. An older decoder skips it.
    /// </summary>
    [Id(4)] public long[]? CarriedPreparesUpTo { get; init; }

    /// <summary>
    /// For the row that this record has left: what each batch leaves of it that is open, and deletes the key or writes it as a plain value (issue #7131).
    /// The row alone does not say what of it came before such a batch. <see langword="null"/> if there is none. An older decoder skips it.
    /// </summary>
    [Id(5)] public BPlusTree.State.BatchOpenElsewhere[]? WhatStays { get; init; }

    /// <summary>
    /// When the <see cref="OpenBatches"/> prepared their changes, one by one, if this is a copied row that said so (issue #7131). The log has no prepare of such a batch.
    /// <see langword="null"/> if none is known. An older decoder skips it.
    /// </summary>
    [Id(6)] public HybridLogicalClock[]? OpenBatchesPreparedAt { get; init; }

    /// <summary>
    /// Whether the leaf that wrote <paramref name="delete"/>, which carries this scope, had taken in
    /// the prepare recorded there. <see langword="false"/> if that is not known.
    /// </summary>
    public bool HadTakenIn(in LatticeMutation delete, in CarriedPrepareRecord prepare) =>
        delete.ShardIndex == prepare.Shard && CarriedPreparesUpTo is { } upTo
        && (uint)prepare.Partition < (uint)upTo.Length && prepare.Offset <= upTo[prepare.Partition];

    /// <summary>
    /// Whether <paramref name="delete"/>, which carries this scope, removed <paramref name="key"/>
    /// if it had a value. A range delete removed the keys it lists, and says nothing about another. A plain write that
    /// carries a scope replaced its key.
    /// </summary>
    public bool Covers(in LatticeMutation delete, string key) => delete.Kind is MutationKind.Delete or MutationKind.Set
        ? key == delete.Key && SparedKeys is null
        : delete.MatchedKeys?.Contains(key) == true;
}
