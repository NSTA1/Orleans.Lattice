namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// The grain-state writes each operation of <see cref="WriteBudgetTests"/> may make (epic
/// #6938). Each budget is what the operation costs today, so a change that adds one write to
/// it fails; the item named beside a budget lowers it in the same change that earns it.
/// </summary>
internal static class WriteBudgets
{
    /// <summary>
    /// Writes a batch that splits one leaf awaits: the division's own and its link's, since the
    /// batch runs the division unless its tree sets
    /// <see cref="LatticeOptions.AsyncBatchLeafSplitCompletion"/>.
    /// </summary>
    public const int SplitBatchAwaited = 22;

    /// <summary>
    /// The same with that option on: what a plain batch awaits, since the shard root runs the
    /// division behind the call.
    /// </summary>
    public const int DeferredSplitBatchAwaited = 0;

    /// <summary>
    /// Every write a split-bearing batch leads to, on the call or behind it. The budgets below
    /// bound three of its rows; this one catches a write added to any other. An item that
    /// lowers one of them lowers this with it.
    /// </summary>
    public const int WritesPerSplit = 23;

    /// <summary>
    /// Snapshots a newborn leaf stores until it is quiet, if it is not written to: all from its own
    /// timer, one or two depending on when that first ticks. The division itself stores none.
    /// </summary>
    public const int SnapshotsPerNewLeaf = 2;

    /// <summary>
    /// Writes to the parent node per split: the donor's digest publish, the link, which
    /// carries the sibling's digest (S3, #6944), and the batch's own digest publish, which any
    /// plain batch makes and a division that outlasts the coalescing window does not absorb.
    /// </summary>
    public const int ParentWritesPerSplit = 3;

    /// <summary>
    /// Writes to the new sibling's leaf row per split: its birth, which records its parent
    /// (S3, #6944).
    /// </summary>
    public const int SiblingLeafWritesPerSplit = 1;

    /// <summary>
    /// WAL pin slots written to seed a newborn leaf's pins, one per WAL partition. S2 (#6943)
    /// puts them all in one slot.
    /// </summary>
    public const int PinSlotWritesPerBirthSeed = WriteBudgetClusterFixture.WalPartitions;

    /// <summary>
    /// Writes a range delete awaits whatever the shard count: the fence's opening write. The
    /// close runs behind the call (#6940).
    /// </summary>
    public const int RangeDeleteAwaitedFixed = 1;

    /// <summary>
    /// Writes a range delete awaits for each shard while a range-delete window is open: none.
    /// The burst's first delete opened the token every shard holds its leaves by (#6941).
    /// </summary>
    public const int RangeDeleteAwaitedPerShard = 0;

    /// <summary>
    /// Fence-row and generation-claim writes per isolated range delete, on the call or behind
    /// it: the fence's open, its closing mark and its removal, and one claim per WAL partition
    /// (#6940). Deletes that share a close share all but the first.
    /// </summary>
    public const int FenceWritesPerRangeDelete = 3 + WriteBudgetClusterFixture.WalPartitions;

    /// <summary>
    /// <c>_lattice_shard-handoff</c> writes per range delete for each shard, on the call or
    /// behind it, while a range-delete window is open: none (#6941).
    /// </summary>
    public const int MarkerWritesPerRangeDeletePerShard = 0;

    /// <summary>
    /// <c>_lattice_shard-handoff</c> writes for each shard over a whole burst of range deletes,
    /// from its first delete to the end of its window: the token's open, and the one write that
    /// removes it and takes over the window's closes (#6941).
    /// </summary>
    public const int MarkerWritesPerRangeDeleteBurstPerShard = 2;

    /// <summary>
    /// Shard-root writes of the compaction dirty-leaf hint in each
    /// <see cref="LatticeOptions.DirtyLeafStreamFlushIntervalMs"/> of a stream of deletes, after
    /// the one that persists the stream's first delete.
    /// </summary>
    public const int DirtyHintWritesPerStreamInterval = 1;
}
