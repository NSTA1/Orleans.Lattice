namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// The grain-state writes each operation of <see cref="WriteBudgetTests"/> may make (epic
/// #6938). Each budget is what the operation costs today, so a change that adds one write to
/// it fails; the item named beside a budget lowers it in the same change that earns it.
/// </summary>
internal static class WriteBudgets
{
    /// <summary>
    /// Writes a batch that splits one leaf awaits: what a plain batch awaits, since the shard
    /// root runs the division behind the call.
    /// </summary>
    public const int SplitBatchAwaited = 0;

    /// <summary>
    /// Every write a split-bearing batch leads to, on the call or behind it. The budgets below
    /// bound three of its rows; this one catches a write added to any other. An item that
    /// lowers one of them lowers this with it.
    /// </summary>
    public const int WritesPerSplit = 25;

    /// <summary>
    /// Writes to the parent node per split: the donor's digest publish, the link, the
    /// sibling's digest seed, and the batch's own digest publish, which any plain batch makes
    /// and a division that outlasts the coalescing window does not absorb. S3 (#6944) folds
    /// the first three into the link's one write.
    /// </summary>
    public const int ParentWritesPerSplit = 4;

    /// <summary>
    /// Writes to the new sibling's leaf row per split: its birth, and the link's re-parenting.
    /// S3 (#6944) removes the second by creating the sibling with its parent.
    /// </summary>
    public const int SiblingLeafWritesPerSplit = 2;

    /// <summary>
    /// WAL pin slots written to seed a newborn leaf's pins, one per WAL partition. S2 (#6943)
    /// puts them all in one slot.
    /// </summary>
    public const int PinSlotWritesPerBirthSeed = WriteBudgetClusterFixture.WalPartitions;

    /// <summary>
    /// Writes a range delete awaits whatever the shard count: the fence's own four and one
    /// generation claim per WAL partition. R1 (#6940) takes the close off the call, which
    /// leaves the fence's opening write.
    /// </summary>
    public const int RangeDeleteAwaitedFixed = 4 + WriteBudgetClusterFixture.WalPartitions;

    /// <summary>
    /// Writes a range delete awaits for each shard: its marker's open and its close. R1 (#6940)
    /// removes the close, and R2 (#6941) the open once a burst's token is open.
    /// </summary>
    public const int RangeDeleteAwaitedPerShard = 2;

    /// <summary>
    /// <c>_lattice_shard-handoff</c> writes per range delete for each shard, on the call or
    /// behind it. R2 (#6941) writes them once per burst.
    /// </summary>
    public const int MarkerWritesPerRangeDeletePerShard = 2;

    /// <summary>
    /// Shard-root writes of the compaction dirty-leaf hint for a burst of
    /// <see cref="DeletesPerBurst"/> deletes, each more than a flush interval after the last:
    /// one per delete. M1 (#6945) bounds the rate.
    /// </summary>
    public const int DirtyHintWritesPerBurst = DeletesPerBurst;

    /// <summary>The deletes in the burst <see cref="DirtyHintWritesPerBurst"/> is set for.</summary>
    public const int DeletesPerBurst = 4;
}