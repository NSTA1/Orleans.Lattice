using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6877: a leaf created after its WAL partition was trimmed through
/// (TRIMMARK == TAIL, no entry left to read) seeds that partition's checkpoint at
/// the trim floor, so its never-written release can follow instead of the
/// <c>(Zero, -1)</c> block pin standing for ever and holding the whole tree's WAL.
/// </summary>
/// <remarks>
/// <para>
/// <b>The defect.</b> The checkpoint advances only over entries a replay reads.
/// A partition trimmed through before the leaf existed has none, so the leaf's
/// checkpoint stayed at <c>-1</c>, the #3453 never-written release (which needs a
/// persisted checkpoint <c>&gt;= 0</c>) could never fire, and every drive graded
/// NoAdvance until the WAL GC scheduler gave up.
/// </para>
/// <para>
/// <b>Why the seed cannot lose data.</b> Every offset at or below the trim
/// watermark is unreadable to every reader from every start, so a replay from
/// <c>-1</c> and a replay from the watermark read exactly the same entries. The
/// seed is also bounded by the head the replay probed, and is taken only when
/// that replay read nothing and the leaf never checkpointed the partition.
/// </para>
/// </remarks>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// The production shape: the partition held only other leaves' entries and
    /// was trimmed through them before this leaf was created. One drive persists
    /// the seeded checkpoint, captures, and publishes the never-written release.
    /// </summary>
    [Test]
    public async Task DriveStarvedCheckpointAsync_lifts_a_never_written_leaf_created_after_its_partition_was_trimmed_through()
    {
        var wal = new GrowingWal();
        wal.GrowTo(3);
        wal.TrimThrough(3);
        var (grain, state, published) = CreateNeverWrittenLeafWithPinCapture(wal.Coordinator, walShard: wal.Shard);

        await ActivateAsync(grain);
        published.Clear();

        var verdict = await grain.DriveStarvedCheckpointAsync();

        Assert.Multiple(() =>
        {
            Assert.That(state.State.Clock, Is.EqualTo(HybridLogicalClock.Zero),
                "precondition: the leaf applied nothing, so it is still never-written.");
            Assert.That(state.State.ProjectionCheckpointOffset, Is.EqualTo(3L),
                "the drive must persist the checkpoint seeded at the trim floor. Pre-fix it stayed at -1: "
                    + "the partition held no entry for the replay to scan through.");
            Assert.That(published.Select(p => (p.Frontier, p.PublishedOffset)),
                Is.EqualTo(new[] { (HybridLogicalClock.Zero, 3L) }),
                "the never-written release (Zero, 3) must replace the (Zero, -1) block pin.");
            Assert.That(published.All(p => p.PublishedOffset <= p.PersistedCheckpoint), Is.True,
                "the release never exceeds the persisted checkpoint (#3476).");
            Assert.That(verdict, Is.EqualTo(LeafStarvationDriveOutcome.Lifted),
                "the drive lifted the block and must say so; NoAdvance is the give-up loop of the issue.");
        });
    }

    /// <summary>
    /// The activation replay seeds the trimmed-through partition, so a tree
    /// already in this state heals on the leaf's next activation as well as on a
    /// drive.
    /// </summary>
    [Test]
    public async Task ActivateAsync_seeds_a_never_checkpointed_trimmed_through_partition_at_the_trim_floor()
    {
        var wal = new GrowingWal();
        wal.GrowTo(3);
        wal.TrimThrough(3);
        var (grain, _, _) = CreateNeverWrittenLeafWithPinCapture(wal.Coordinator, walShard: wal.Shard);

        await ActivateAsync(grain);

        Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(3L),
            "the replay read nothing below the trim watermark 3, and nothing there is readable by any "
                + "replay, so the leaf's checkpoint starts at the trim floor.");
    }

    /// <summary>
    /// The seed is bounded by the trim watermark, not by the head: offsets above
    /// the watermark that the replay could not read are a hole (an in-flight
    /// append), not a trim, and may still land and belong to this leaf.
    /// </summary>
    [Test]
    public async Task ActivateAsync_never_seeds_past_the_trim_watermark_over_an_unreadable_hole()
    {
        var wal = new GrowingWal();
        wal.GrowTo(3);
        wal.TrimThrough(3, watermark: 1);
        var (grain, _, _) = CreateNeverWrittenLeafWithPinCapture(wal.Coordinator, walShard: wal.Shard);

        await ActivateAsync(grain);

        Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(1L),
            "only offsets at or below the trim watermark are known to be unreadable for ever.");
    }

    /// <summary>
    /// A shard that cannot vouch for a watermark (no provider support, or a silo
    /// predating it) seeds nothing: the partition keeps its block, as before.
    /// </summary>
    [Test]
    public async Task ActivateAsync_does_not_seed_when_the_shard_reports_no_trim_watermark()
    {
        var wal = new GrowingWal();
        wal.GrowTo(3);
        wal.TrimThrough(3);
        wal.TrimWatermark = null;
        var (grain, _, _) = CreateNeverWrittenLeafWithPinCapture(wal.Coordinator, walShard: wal.Shard);

        await ActivateAsync(grain);

        Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(-1L),
            "without a trusted watermark an unreadable prefix is not proven trimmed, so the seed fails closed.");
    }

    /// <summary>
    /// A partially trimmed partition was never affected: the replay reads the
    /// surviving suffix and its scanned-through checkpoint already lands above
    /// the trim floor.
    /// </summary>
    [Test]
    public async Task ActivateAsync_scans_through_a_partially_trimmed_partition_past_its_trim_floor()
    {
        var wal = new GrowingWal();
        wal.GrowTo(3);
        wal.TrimThrough(1);
        var (grain, _, _) = CreateNeverWrittenLeafWithPinCapture(wal.Coordinator, walShard: wal.Shard);

        await ActivateAsync(grain);

        Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(3L));
    }
}
