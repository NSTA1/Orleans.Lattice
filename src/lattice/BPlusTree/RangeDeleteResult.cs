namespace Orleans.Lattice;

/// <summary>
/// Result of a leaf-level range delete operation (see
/// <see cref="BPlusTree.IBPlusLeafGrain.DeleteRangeAsync"/>).
/// <para>
/// <see cref="Deleted"/> is the number of live entries that were tombstoned
/// inside the leaf. <see cref="PastRange"/> is <c>true</c> when the leaf
/// has observed at least one key whose ordinal comparison is
/// <c>&gt;= endExclusive</c> - i.e. all subsequent leaves in the chain
/// are guaranteed to lie strictly beyond the delete range and do not need
/// to be walked. A leaf that is dividing at a key inside the range reports
/// <c>false</c> whatever keys it holds, because rows it has already moved are on
/// the next leaf. So does a leaf whose own range ends inside the delete range: keys
/// beyond it are rows an earlier division moved away.
/// </para>
/// <para>
/// The shard-root coordinator uses <see cref="PastRange"/> to
/// terminate the leaf-chain walk deterministically. Relying solely on
/// <see cref="Deleted"/> = 0 is unsafe on sparse multi-shard trees where
/// an early leaf legitimately has no range-matching keys but later
/// leaves do - the coordinator must keep walking until a leaf reports
/// <see cref="PastRange"/> = <c>true</c>, at which point it can stop.
/// </para>
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.RangeDeleteResult)]
[Immutable]
[System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
public readonly record struct RangeDeleteResult
{
    /// <summary>
    /// The number of live entries tombstoned by this operation, without those of virtual slots
    /// that have moved to another shard: that shard counts the same keys (#6963).
    /// </summary>
    [Id(0)] public int Deleted { get; init; }

    /// <summary>
    /// <c>true</c> when the leaf's range reaches <c>endExclusive</c> and it has at least one key <c>&gt;= endExclusive</c>,
    /// signalling that no subsequent leaf in the chain can contain range-matching keys.
    /// </summary>
    [Id(1)] public bool PastRange { get; init; }

    /// <summary>
    /// The explicit set of keys this leaf tombstoned when the range delete
    /// carried a predicate, or <see langword="null"/> for an unconditional
    /// range delete. The shard-root coordinator aggregates these per-leaf sets
    /// into the single per-shard <see cref="MutationKind.DeleteRange"/>
    /// notification so replication apply tombstones exactly the matched set
    /// rather than re-deriving it from the range bounds. <see langword="null"/>
    /// keeps the unconditional range-delete observer payload unchanged.
    /// </summary>
    [Id(2)] public IReadOnlyList<string>? MatchedKeys { get; init; }

    /// <summary>
    /// Every leaf split this range delete caused, for the shard root to link,
    /// or <see langword="null"/> when none did (issue #3523). A split that
    /// interleaves with the delete's WAL append can move a matched key to a new
    /// sibling before its tombstone is applied; the tombstone is then forwarded
    /// to the leaf that declares the key, and the forwarded merge can divide
    /// that leaf. Left unlinked, such a division orphans the new leaf.
    /// <para>
    /// Carried in a new field slot so the wire shape stays compatible across a
    /// rolling upgrade: an older leaf never sets it, which reads as
    /// <see langword="null"/>, and an older shard root skips it.
    /// </para>
    /// </summary>
    [Id(3)] internal BPlusTree.SplitResult? Split { get; init; }

    /// <summary>
    /// The sealed slots this delete met, with the rows it tombstoned in them, or
    /// <see langword="null"/> when it met none or the leaf runs an older build (#6963).
    /// </summary>
    [Id(4)] internal BPlusTree.SealedSlotDeletes? SealedSlots { get; init; }

    /// <summary>
    /// The keys whose CRDT row is newer than the delete and can still hold what was in it before the delete
    /// began, or <see langword="null"/> when there are none or the leaf runs an older build (#7033). The leaf
    /// has left them alone. The router deletes each with a call of its own.
    /// </summary>
    [Id(5)] internal IReadOnlyList<string>? NewerCrdtKeys { get; init; }
}
