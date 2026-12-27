using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A counter leaves its shard and comes back as a copy (issue #7079). In between the leaf opened and passed
/// over its own old records of it, the delete too, but could not count them as read. It reads them once more.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>The leaf's shard is 0, and has every key but this one if that is routed elsewhere.</summary>
    private static ShardMap RoutedToShard(string key, int shard)
    {
        var map = new ShardMap { Slots = new int[64] };
        map.Slots[ShardMap.GetVirtualSlot(key, 64)] = shard;
        return map;
    }

    [Test]
    public async Task What_was_deleted_before_a_counter_left_stays_deleted_when_it_comes_back(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values("open append", "open batch", "open batch that is not recorded")] string holds,
        [Values("one change", "joined copy")] string before, [Values] bool range, [Values(0, 1)] int rangeIn,
        [Values("as it left", "deleted there", "range deleted there")] string comesBack, [Values("drive", "drive, opens from a snapshot", "opens from a snapshot")] string reads)
    {
        var it = new DeletedBatchLeaf(mode, range, rangeIn, 1) { Undeclared = true, Cap = holds.EndsWith("recorded") ? 0 : LatticeOptions.DefaultMaxDurableUnresolvedReplayWork };
        it.Leaf.Map = RoutedToShard(it.Key, 0);
        if (holds == "open append")
        {
            it.Leaf.Wal[1].HoldOpen(1);
            it.Leaf.Wal[1].GrowTo(1);
        }

        await it.OpenAsync();
        var batch = Guid.NewGuid();
        if (holds.StartsWith("open batch"))
            await PrepareAsync(it.Leaf.Grain, batch, [1], DeferredWorkKey(1, 41));
        await it.WriteAsync(it.Key, 8);
        var elsewhere = new DeletedBatchLeaf(mode, range: comesBack.StartsWith("range"), rangeIn, 1) { Undeclared = true };
        await elsewhere.OpenAsync();
        if (before == "joined copy")
        {
            await elsewhere.WriteAsync(elsewhere.Key, 2);
            await CopyRowAsync(elsewhere, it);
        }

        await it.DeleteAsync();
        await it.WriteAsync(it.Key, 5);
        var row = it.Leaf.Grain.EntriesForTest[it.Key];
        Assert.That(it.Decode(row.Value!), Is.EqualTo(5), "precondition: as it leaves");
        var leftAt = row.Timestamp;

        it.Leaf.Crash();
        it.Leaf.Map = RoutedToShard(it.Key, 1);
        await it.Leaf.ActivateAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.Null, "precondition: the leaf passed over its records");
        var expected = 5;
        if (comesBack.EndsWith("deleted there"))
        {
            await elsewhere.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row }, isCrossShardMigration: true);
            await elsewhere.DeleteAsync();
            await elsewhere.WriteAsync(it.Key, expected = 3);
            // The shards share the log, so the leaf reads what the other one did meanwhile.
            for (var partition = 0; partition < 2; partition++)
            {
                foreach (var record in (await LogOfAsync(elsewhere, partition)).Where(record => (record.Key == it.Key || record.Kind == MutationKind.DeleteRange) && record.Timestamp >= leftAt))
                    Log(it.Leaf, partition, record with { ShardIndex = 1 });
            }

            row = elsewhere.Leaf.Grain.EntriesForTest[it.Key];
        }

        it.Leaf.Map = RoutedToShard(it.Key, 0);
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row }, isCrossShardMigration: true);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "precondition: it is back");
        if (reads.StartsWith("drive"))
        {
            if (holds == "open append")
                it.Leaf.Wal[1].Land(1, BuildCommittedSet(DeferredWorkKey(1, 42), DeferredWorkValue("late"), hlcPhysical: 50));
            await it.WriteAsync(it.Neighbour, 2);
            await it.Leaf.Grain.DriveStarvedCheckpointAsync();
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "after it read on");
        }

        if (reads.EndsWith("snapshot"))
        {
            await it.Leaf.Grain.CaptureSnapshotAsync();
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "after it opened again");
        }
    }

    /// <summary>
    /// An increase is on its way to the log when its silo stops, and lands only after the counter has left. The
    /// other shard never gets it. If it lands while the counter is away, it stays out for good, as in v10.6.0.
    /// If it lands once the counter is back, it counts; v10.6.0 leaves it out then too.
    /// </summary>
    [Test]
    public async Task An_increase_that_lands_after_its_counter_has_left_counts_if_the_counter_is_back(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool increasedSince,
        [Values] bool increasedThere, [Values] bool opensWhileAway, [Values] bool landsWhileAway)
    {
        var it = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        it.Leaf.Map = RoutedToShard(it.Key, 0);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var late = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await late.OpenAsync();
        using (LatticeHlcOverrideContext.With(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync())))
            await late.WriteAsync(late.Key, 16);
        var record = (await LogOfAsync(late, 1)).Single(record => record.Key == late.Key);
        var log = it.Leaf.Wal[1];
        var open = log.NewestOffset + 1;
        log.HoldOpen(open);
        log.GrowTo(open);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        if (increasedSince)
            await it.WriteAsync(it.Key, 2);

        var there = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await there.OpenAsync();
        await there.Leaf.Grain.MergeManyAsync(new() { [it.Key] = it.Leaf.Grain.EntriesForTest[it.Key] }, isCrossShardMigration: true);
        if (increasedThere)
            await there.WriteAsync(it.Key, 4);
        var expected = 8 + (increasedSince ? 2 : 0) + (increasedThere ? 4 : 0);
        it.Leaf.Map = RoutedToShard(it.Key, 1);
        if (opensWhileAway)
        {
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }

        async Task LandAsync()
        {
            log.Land(open, record);
            await it.WriteAsync(it.Neighbour, 2);
            await it.Leaf.Grain.DriveStarvedCheckpointAsync();
        }

        if (landsWhileAway)
            await LandAsync();
        Assert.That(await there.ReadAsync(it.Key), Is.EqualTo(expected), "the other shard, which has the counter now");
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = there.Leaf.Grain.EntriesForTest[it.Key] }, isCrossShardMigration: true);
        it.Leaf.Map = RoutedToShard(it.Key, 0);
        if (!landsWhileAway)
            await LandAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected + (landsWhileAway ? 0 : 16)), "back here");
        await it.WriteAsync(it.Key, 1);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected + (landsWhileAway ? 1 : 17)), "a new one counts");
    }

    /// <summary>
    /// The leaf that made and deleted the changes ran on a silo whose clock was ahead, and the one that passes
    /// over them knows nothing of their stamps. A change made while the copy is being logged counts all the same.
    /// </summary>
    [Test]
    public Task What_a_silo_with_a_clock_ahead_had_deleted_stays_deleted_when_the_counter_comes_back(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool increasedMeanwhile, [Values] bool snapshot) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        it.Leaf.Map = RoutedToShard(it.Key, 0);
        await it.OpenAsync();
        // Only now: a leaf that opens behind an open append reads before it deletes, and stores its clock with that.
        var open = it.Leaf.Wal[1].Head;
        it.Leaf.Wal[1].HoldOpen(open);
        it.Leaf.Wal[1].GrowTo(open);
        using (LatticeHlcOverrideContext.With(new() { WallClockTicks = DateTime.UtcNow.AddMinutes(5).Ticks }))
            await it.WriteAsync(it.Key, 8);
        await it.DeleteAsync();
        await it.WriteAsync(it.Key, 5);
        var row = it.Leaf.Grain.EntriesForTest[it.Key];
        it.Leaf.Crash();
        it.Leaf.Map = RoutedToShard(it.Key, 1);
        await it.Leaf.ActivateAsync();
        Assert.That((await it.Leaf.Grain.GetClockAsync()).WallClockTicks, Is.LessThan(DateTime.UtcNow.AddMinutes(1).Ticks), "precondition: the leaf does not know their time");

        it.Leaf.Map = RoutedToShard(it.Key, 0);
        var held = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
        var copy = it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row }, isCrossShardMigration: true);
        var increase = increasedMeanwhile ? it.WriteAsync(it.Key, 7) : Task.CompletedTask;
        it.Leaf.Writer!.HoldReplies = null;
        held.SetResult();
        await copy;
        await increase;
        var expected = increasedMeanwhile ? 12 : 5;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        it.Leaf.Wal[1].Land(open, BuildCommittedSet(DeferredWorkKey(1, 42), DeferredWorkValue("late"), hlcPhysical: 50));
        await it.WriteAsync(it.Neighbour, 2);
        if (snapshot)
            await it.Leaf.Grain.CaptureSnapshotAsync();
        await it.Leaf.Grain.DriveStarvedCheckpointAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "after it read on");
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "after it opened again");
    });

    /// <summary>
    /// The counter's only copy arrives after the map has changed, from a shard whose clock is ahead, while the
    /// counter's first increase here is being logged. The leaf had passed over the key. The increase counts.
    /// </summary>
    [Test]
    public Task An_increase_that_is_being_logged_as_the_first_copy_comes_back_counts(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool hadOldChanges, [Values] bool copyIsAhead,
        [Values] bool snapshotBeforeItLands, [Values] bool readsOn, [Values] bool readsBeforeTheCopy) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        it.Leaf.Map = RoutedToShard(it.Key, 0);
        it.Leaf.Wal[1].HoldOpen(1);
        it.Leaf.Wal[1].GrowTo(1);
        await it.OpenAsync();
        if (hadOldChanges)
        {
            await it.WriteAsync(it.Key, 8);
            await it.DeleteAsync();
        }

        it.Leaf.Crash();
        it.Leaf.Map = RoutedToShard(it.Key, 1);
        await it.Leaf.ActivateAsync();
        it.Leaf.Map = RoutedToShard(it.Key, 0);
        // It gets no further than the append that is still open.
        if (readsBeforeTheCopy)
            await it.Leaf.Grain.DriveStarvedCheckpointAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.Null, "precondition: nothing of it is back yet");
        var there = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await there.OpenAsync();
        await there.WriteAsync(it.Key, 3);
        var row = there.Leaf.Grain.EntriesForTest[it.Key];
        if (copyIsAhead)
            row = row with { Timestamp = row.Timestamp with { WallClockTicks = DateTime.UtcNow.AddMinutes(5).Ticks } };

        var held = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
        var increase = it.WriteAsync(it.Key, 7);
        it.Leaf.Writer!.HoldReplies = null;
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row }, isCrossShardMigration: true);
        if (snapshotBeforeItLands)
        {
            // This partition is stuck, so only progress in the other one lets the leaf store a snapshot.
            await it.Leaf.Grain.SetAsync(DeferredWorkKey(0, 7), DeferredWorkValue("other"));
            await it.Leaf.Grain.DriveStarvedCheckpointAsync();
            await it.Leaf.Grain.CaptureSnapshotAsync();
            Assert.That(it.Leaf.Stored, Is.Not.Null, "precondition: it holds the copy, not the increase");
        }

        held.SetResult();
        await increase;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(10), "the open leaf");
        if (readsOn)
        {
            it.Leaf.Wal[1].Land(1, BuildCommittedSet(DeferredWorkKey(1, 42), DeferredWorkValue("late"), hlcPhysical: 50));
            await it.WriteAsync(it.Neighbour, 2);
            await it.Leaf.Grain.DriveStarvedCheckpointAsync();
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(10), "after it read on");
        }

        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(10), "after it opened again");
    });

    /// <summary>
    /// The leaf had the counter all along, and its first copy arrives before an increase that an earlier run of
    /// the leaf made. The leaf has passed over nothing of it, so the increase is new to it and counts.
    /// </summary>
    [Test]
    public async Task An_increase_of_an_earlier_run_that_lands_after_the_first_copy_counts(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode)
    {
        var it = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        it.Leaf.Map = RoutedToShard(it.Key, 0);
        it.Leaf.Wal[1].HoldOpen(1);
        it.Leaf.Wal[1].GrowTo(1);
        await it.OpenAsync();
        await it.WriteAsync(it.Neighbour, 2);
        var before = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await before.OpenAsync();
        await before.WriteAsync(before.Key, 7);
        var increase = (await LogOfAsync(before, 1)).Single(record => record.Key == before.Key);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        var there = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await there.OpenAsync();
        await there.WriteAsync(it.Key, 3);
        var row = there.Leaf.Grain.EntriesForTest[it.Key];
        Assert.That(row.Timestamp, Is.GreaterThan(increase.Timestamp), "precondition: the copy is newer");

        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row }, isCrossShardMigration: true);
        it.Leaf.Wal[1].Land(1, increase);
        await it.WriteAsync(it.Neighbour, 1);
        await it.Leaf.Grain.DriveStarvedCheckpointAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(10), "the open leaf");
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(10), "after it opened again");
    }
}
