using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.State;

/// <summary>
/// One prepared-but-not-yet-terminal saga mutation carried in a
/// <see cref="LeafBaselineFreeze"/>. Flattens the live leaf's in-memory
/// pending-transaction buckets (keyed by transaction id, then key) into a
/// single serializable row so the frozen baseline can be shipped from the
/// leaf to the shard root and back without round-tripping nested
/// dictionaries.
/// <para>
/// Re-seeding these into the capture-time fold before replaying the
/// <c>(leaf_frontier, capturedHead]</c> tail is load-bearing: a saga whose
/// prepare landed at or before the leaf's frozen frontier (so it lives in the
/// leaf's persisted pending-tx state, not its cache) but whose terminal
/// (commit / abort) lands in the tail would otherwise drain an empty bucket
/// and silently lose the committed write. Seeding the frozen pending bucket
/// first makes the tail's terminal resolve against the real prepared
/// mutation, exactly as a live activation's two-pass replay does.
/// </para>
/// </summary>
[GenerateSerializer]
[Immutable]
[Alias(TypeAliases.LeafBaselinePendingEntry)]
internal readonly record struct LeafBaselinePendingEntry(
    [property: Id(0)] Guid TransactionId,
    [property: Id(1)] string Key,
    [property: Id(2)] LwwValue<byte[]> Value,
    [property: Id(3)] byte[]? Delta,
    [property: Id(4)] LatticeMergeMode Mode)
{
    /// <summary>
    /// Whether the frozen leaf gave the prepare its stamp itself, so that a delete's stamp can be
    /// compared with it (issue #7006). <see langword="false"/> from a silo that predates the member.
    /// </summary>
    [Id(5)] public bool StampedHere { get; init; }

    /// <summary>
    /// The shard that logged a prepare with a stamp from elsewhere (see <see cref="CarriedPrepareRecord"/>),
    /// or <see langword="null"/> for any other prepare, and from a silo that predates the member.
    /// </summary>
    [Id(6)] public int? CarriedShard { get; init; }

    /// <summary>The log partition of that record.</summary>
    [Id(7)] public int CarriedPartition { get; init; }

    /// <summary>The offset of that record.</summary>
    [Id(8)] public long CarriedOffset { get; init; }

    /// <summary>What the prepare of a whole value says of the order it counts by (<see cref="WalRecord.ValueOrder"/>).</summary>
    [Id(9)] public BatchValueOrder? ValueOrder { get; init; }

    /// <summary>The three together. A method, so that no serializer takes it for a member.</summary>
    internal CarriedPrepareRecord? Carried() =>
        CarriedShard is { } shard ? new(shard, CarriedPartition, CarriedOffset) : null;
}
