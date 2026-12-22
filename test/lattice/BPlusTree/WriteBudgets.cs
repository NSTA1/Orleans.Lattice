namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// The grain-state writes each operation of <see cref="WriteBudgetTests"/> may make (epic
/// #6938). Each budget is what the operation costs today, so a change that adds one write to
/// it fails; the item named beside a budget lowers it in the same change that earns it.
/// </summary>
internal static class WriteBudgets
{
    /// <summary>
    /// Writes a batch that splits one leaf awaits. S1 (#6942) takes the split off the call,
    /// which leaves what a plain batch awaits.
    /// </summary>
    public const int SplitBatchAwaited = 24;

    /// <summary>
    /// Writes to the parent node per split: the donor's digest publish, the link, and the
    /// sibling's digest seed. S3 (#6944) folds them into the link's one write.
    /// </summary>
    public const int ParentWritesPerSplit = 3;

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
    /// Writes a range delete awaits whatever the shard count: the fence's opening write. The
    /// close runs behind the call (#6940).
    /// </summary>
    public const int RangeDeleteAwaitedFixed = 1;

    /// <summary>
    /// Writes a range delete awaits for each shard: its marker's open. R2 (#6941) removes it
    /// once a burst's token is open.
    /// </summary>
    public const int RangeDeleteAwaitedPerShard = 1;

    /// <summary>
    /// Fence-row and generation-claim writes per isolated range delete, on the call or behind
    /// it: the fence's open, its closing mark and its removal, and one claim per WAL partition
    /// (#6940). Deletes that share a close share all but the first.
    /// </summary>
    public const int FenceWritesPerRangeDelete = 3 + WriteBudgetClusterFixture.WalPartitions;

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