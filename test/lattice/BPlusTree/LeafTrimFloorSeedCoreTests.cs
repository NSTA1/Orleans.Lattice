using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Unit tests for <see cref="LeafTrimFloorSeedCore"/> (issue #6877): a
/// never-checkpointed partition whose replay read nothing starts at the trim
/// floor, bounded by the watermark and the probed head, and nothing else is
/// ever seeded.
/// </summary>
[TestFixture]
public sealed class LeafTrimFloorSeedCoreTests
{
    [Test]
    public void A_never_checkpointed_trimmed_through_partition_seeds_at_the_trim_watermark()
    {
        Assert.That(
            LeafTrimFloorSeedCore.Resolve(persistedCheckpoint: -1, scanStart: -1, scannedThrough: -1, newestOffset: 6, trimWatermark: 6),
            Is.EqualTo(6L));
    }

    [Test]
    public void The_seed_never_passes_the_trim_watermark_over_an_unreadable_hole()
    {
        Assert.That(
            LeafTrimFloorSeedCore.Resolve(persistedCheckpoint: -1, scanStart: -1, scannedThrough: -1, newestOffset: 6, trimWatermark: 3),
            Is.EqualTo(3L),
            "offsets above the watermark the replay could not read are in flight, not trimmed");
    }

    [Test]
    public void The_seed_never_passes_the_newest_offset_the_replay_probed()
    {
        Assert.That(
            LeafTrimFloorSeedCore.Resolve(persistedCheckpoint: -1, scanStart: -1, scannedThrough: -1, newestOffset: 4, trimWatermark: 9),
            Is.EqualTo(4L),
            "an offset assigned after the probe was never shown to this replay");
    }

    [Test]
    public void Nothing_is_seeded_without_a_trusted_watermark_or_with_nothing_trimmed()
    {
        Assert.Multiple(() =>
        {
            Assert.That(
                LeafTrimFloorSeedCore.Resolve(-1, -1, -1, newestOffset: 6, trimWatermark: null),
                Is.EqualTo(-1L), "an unvouched watermark fails closed");
            Assert.That(
                LeafTrimFloorSeedCore.Resolve(-1, -1, -1, newestOffset: 6, trimWatermark: -1),
                Is.EqualTo(-1L), "an untrimmed partition has no floor to seed");
        });
    }

    /// <summary>
    /// A durable checkpoint below the trim is the fall-off case the activation
    /// guard and the detector own; a replay that read something already moved
    /// past the floor; a pending checkpoint is a scan start of its own; and an
    /// empty partition has nothing assigned. None of them is seeded or probed.
    /// </summary>
    [Test]
    public void Only_a_never_checkpointed_partition_whose_replay_read_nothing_is_seeded()
    {
        Assert.Multiple(() =>
        {
            Assert.That(LeafTrimFloorSeedCore.Resolve(persistedCheckpoint: 2, 2, 2, newestOffset: 6, trimWatermark: 6), Is.EqualTo(-1L));
            Assert.That(LeafTrimFloorSeedCore.Resolve(-1, scanStart: 3, scannedThrough: 3, newestOffset: 6, trimWatermark: 6), Is.EqualTo(-1L));
            Assert.That(LeafTrimFloorSeedCore.Resolve(-1, -1, scannedThrough: 5, newestOffset: 6, trimWatermark: 4), Is.EqualTo(-1L));
            Assert.That(LeafTrimFloorSeedCore.Resolve(-1, -1, -1, newestOffset: -1, trimWatermark: 2), Is.EqualTo(-1L));

            Assert.That(LeafTrimFloorSeedCore.NeedsProbe(2, 2, 2, 6), Is.False);
            Assert.That(LeafTrimFloorSeedCore.NeedsProbe(-1, 3, 3, 6), Is.False);
            Assert.That(LeafTrimFloorSeedCore.NeedsProbe(-1, -1, 5, 6), Is.False);
            Assert.That(LeafTrimFloorSeedCore.NeedsProbe(-1, -1, -1, -1), Is.False);
            Assert.That(LeafTrimFloorSeedCore.NeedsProbe(-1, -1, -1, 6), Is.True);
        });
    }

    /// <summary>
    /// Exhaustively over a small grid: a seed is never above the watermark or the
    /// probed head, and never taken from a non-sentinel start.
    /// </summary>
    [Test]
    public void A_seed_is_always_within_both_bounds()
    {
        for (var persisted = -1L; persisted <= 2; persisted++)
        for (var start = -1L; start <= 2; start++)
        for (var scanned = -1L; scanned <= 2; scanned++)
        for (var newest = -1L; newest <= 3; newest++)
        foreach (var watermark in new long?[] { null, -1, 0, 1, 2, 3, 5 })
        {
            var seed = LeafTrimFloorSeedCore.Resolve(persisted, start, scanned, newest, watermark);
            if (seed < 0)
            {
                continue;
            }

            Assert.That(
                seed <= watermark && seed <= newest && persisted < 0 && start < 0 && scanned <= start,
                Is.True,
                $"persisted {persisted}, start {start}, scanned {scanned}, newest {newest}, watermark {watermark}: seed {seed}");
        }
    }
}
