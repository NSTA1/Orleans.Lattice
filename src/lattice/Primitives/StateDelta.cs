using Orleans.Lattice;

namespace Orleans.Lattice.Primitives;

/// <summary>
/// A delta representing changes to a leaf node since a given version.
/// Contains only the entries whose <see cref="Orleans.Lattice.Primitives.LwwValue{T}.Timestamp"/> is
/// strictly newer than the corresponding entry in the requester's version vector.
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.StateDelta)]
internal sealed record StateDelta
{
    /// <summary>The changed entries: key → LWW-wrapped value (including tombstones).</summary>
    [Id(0)] public required Dictionary<string, LwwValue<byte[]>> Entries { get; init; }

    /// <summary>
    /// The version vector of the sender <em>at the time the delta was extracted</em>.
    /// The receiver should merge this into its own vector after applying the entries.
    /// </summary>
    [Id(1)] public required VersionVector Version { get; init; }

    /// <summary>
    /// If the leaf has been split, the key at which it was split. Cache consumers
    /// should prune any locally held entries with keys ≥ this value because those
    /// entries now belong to a different leaf.
    /// </summary>
    [Id(2)] public string? SplitKey { get; init; }

    /// <summary>
    /// Sorted virtual-slot indices that have migrated away from the source
    /// leaf since the requester's <see cref="Version"/>. Cache consumers
    /// should prune any locally held entries whose key hashes (via
    /// <c>ShardMap.GetVirtualSlot</c> with <see cref="MovedAwayVsc"/>) into
    /// one of these slots, because those keys are now owned by a different
    /// shard and the leaf's read entrypoints have started returning null
    /// for them.
    /// </summary>
    [Id(3)] public int[]? MovedAwaySlots { get; init; }

    /// <summary>
    /// The virtual shard count in force when <see cref="MovedAwaySlots"/>
    /// was populated. Required by cache consumers to map keys into slots
    /// for the prune pass.
    /// </summary>
    [Id(4)] public int? MovedAwayVsc { get; init; }

    /// <summary>
    /// The leaf's activation-scoped delivery cursor at the moment this
    /// delta was extracted. Consumed by <c>LeafCacheGrain</c> as the
    /// cursor to present on its next refresh. <see cref="LeafDeliveryCursor.Empty"/>
    /// when the producing path is not the cursor-based delivery seam
    /// (for example <c>TreeMergeGrain</c> and <c>TreeShardSplitGrain</c>
    /// pass an empty <see cref="VersionVector"/> to <c>GetDeltaSinceAsync</c>
    /// for a full-snapshot drain; those paths ignore the cursor).
    /// </summary>
    [Id(5)] public LeafDeliveryCursor DeliveryCursor { get; init; }

    /// <summary>
    /// The key at and above which the leaf's declared range ends, or
    /// <see langword="null"/> when it has no upper bound or a build that does not send
    /// one answered. Set only on a cache refresh, in the same turn as the rows. A cache
    /// asked for a key past it must pass a miss on, because the read may have been routed
    /// by a parent that does not yet know a newer leaf (issue #6977).
    /// </summary>
    [Id(6)] public string? HighKeyExclusive { get; init; }

    /// <summary>
    /// The newest delete the leaf knows under each row that stands on one (issue #7049), or <see langword="null"/> for
    /// none. Set, with the three below, for rows that are copied to another shard, not on a cache refresh.
    /// </summary>
    [Id(7)] public Dictionary<string, HybridLogicalClock>? DeletesUnderRows { get; init; }

    /// <summary>
    /// Rows stamped up to here may stand on a delete that <see cref="DeletesUnderRows"/> does not name.
    /// <see langword="null"/> from a build that does not say.
    /// </summary>
    [Id(8)] public HybridLogicalClock? DeletesUnknownUpTo { get; init; }

    /// <summary>The kind of each row the leaf knows one of, where that is not <see cref="TreeKind"/>.</summary>
    [Id(9)] public Dictionary<string, LatticeMergeMode>? Kinds { get; init; }

    /// <summary>The kind of CRDT value the tree is declared for, or <see langword="null"/>.</summary>
    [Id(10)] public LatticeMergeMode? TreeKind { get; init; }

    /// <summary>
    /// As <see cref="LwwEntry.OpenChanges"/>, for the rows that have an open change. A row that is missing has none, and there are none at all if
    /// this is empty. <see langword="null"/> from a build that does not say.
    /// </summary>
    [Id(11)] public Dictionary<string, Guid[]?>? OpenChanges { get; init; }

    /// <summary>As <see cref="LwwEntry.OpenChangesPreparedAt"/>, for the rows that <see cref="OpenChanges"/> names.</summary>
    [Id(12)] public Dictionary<string, HybridLogicalClock[]>? OpenChangesPreparedAt { get; init; }

    /// <summary>
    /// By key, the open batches that delete it or write it as a plain value, with what each leaves of the row when it ends (issue #7131). <see langword="null"/> if there is none, and from a build that does not say.
    /// </summary>
    [Id(13)] public Dictionary<string, BPlusTree.State.BatchOpenElsewhere[]>? OpenReplacements { get; init; }

    /// <summary><c>true</c> if there were no changes to send.</summary>
    public bool IsEmpty => Entries.Count == 0;
}
