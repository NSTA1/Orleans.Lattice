using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// An increase is still being logged when its leaf opens on another silo, whose clock is behind (issue #7082). It lands
/// in the log with a stamp the leaf does not know, and a delete that the leaf makes afterwards has an older one.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const int LateAmount = 16;

    /// <summary>The record of an increase that another activation of the leaf has stamped <paramref name="ahead"/> of the time.</summary>
    private static async Task<LatticeMutation> LateIncreaseAsync(LatticeMergeMode mode, TimeSpan ahead)
    {
        var other = CounterLeaf(mode, undeclared: true);
        await other.OpenAsync();
        using (LatticeHlcOverrideContext.With(new() { WallClockTicks = DateTime.UtcNow.Add(ahead).Ticks }))
            await other.WriteAsync(other.Key, LateAmount);
        return (await LogOfAsync(other, 1)).Single(record => record.Key == other.Key);
    }

    private static void Land(DeletedBatchLeaf it, LatticeMutation late)
    {
        var log = it.Leaf.Wal[1];
        log.GrowTo(log.NewestOffset + 1, _ => late);
    }

    /// <summary>What a point-in-time snapshot shows that reads the log from its start.</summary>
    private static async Task<int?> FoldFromStartAsync(DeletedBatchLeaf it, bool lastPartitionFirst = false)
    {
        var folder = new SnapshotProjectionFolder(MaterialiserTreeId, new()) { Shard = 0 };
        List<LatticeMutation> deferred = [];
        foreach (var partition in lastPartitionFirst ? new[] { 1, 0 } : [0, 1])
        {
            foreach (var record in await LogOfAsync(it, partition))
            {
                if (SnapshotProjectionFolder.IsDeferredKind(record.Kind))
                    deferred.Add(record);
                else
                    folder.Apply(record);
            }
        }

        foreach (var record in folder.InApplyOrder(deferred))
            folder.Apply(record);
        return folder.Entries.TryGetValue(it.Key, out var row) && row is { IsTombstone: false, Value: { } value } ? it.Decode(value) : null;
    }

    [Test]
    public async Task A_deleted_amount_stays_deleted_beside_a_late_increase_of_a_silo_whose_clock_was_ahead(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode,
        [Values("one key", "range logged in 0", "range logged in 1")] string delete,
        [Values("before the delete", "after the delete", "after the next increase")] string lands,
        [Values("none", "older than the late one", "newer than the late one")] string next,
        [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(mode, undeclared: true, range: delete != "one key", rangeIn: delete.EndsWith('0') ? 0 : 1);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        await it.WriteAsync(it.Key, 4);
        var late = await LateIncreaseAsync(mode, TimeSpan.FromSeconds(30));
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        if (lands == "before the delete")
            Land(it, late);

        await it.DeleteAsync();
        Assert.That(it.Leaf.Grain.EntriesForTest[it.Key].Timestamp, Is.LessThan(late.Timestamp), "precondition: the increase is newer than the delete");
        if (lands == "after the delete")
            Land(it, late);
        if (next != "none")
        {
            HybridLogicalClock? ahead = next.StartsWith("newer") ? new() { WallClockTicks = DateTime.UtcNow.AddSeconds(60).Ticks } : null;
            using (ahead is { } stamp ? LatticeHlcOverrideContext.With(stamp) : null)
                await it.WriteAsync(it.Key, 1);
        }

        if (lands == "after the next increase")
            Land(it, late);
        int? open = next == "none" ? null : 1;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(open), "the open leaf");
        await it.PadAsync();

        var read = await ReadAfterAsync(it, how, it.Key);

        // The increase had begun before the delete, so it may count or not. Only the order in the key's own part of the log
        // says whether it came first, and a range delete can stand in another.
        var withLate = (open ?? 0) + LateAmount;
        int?[] allowed = delete != "one key" ? [open, withLate] : [lands == "before the delete" ? open : withLate];
        Assert.That(allowed, Does.Contain(read));
        Assert.That(allowed, Does.Contain(await FoldFromStartAsync(it)), "folded from the start");
        if (how == "online snapshot")
            return;
        await it.Leaf.Grain.RebuildProjectionFromWalAsync();
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That(allowed, Does.Contain(await it.ReadAsync(it.Key)), "after a rebuild");
    }

    /// <summary>
    /// A confirmed increase can look like a late one: it is newer than a delete that it does not name, because its silo is of
    /// v10.6.0, the deleted key had been cleaned up, or it comes from another region. It must not go with the delete.
    /// </summary>
    [Test]
    public async Task An_increase_that_can_have_come_after_the_delete_is_not_taken_for_a_late_one(
        [Values("v10.6.0", "after a clean-up", "another region", "deleted by another region")] string from,
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode,
        [Values("one key", "range logged in 0", "range logged in 1")] string delete,
        [Values] bool increasedAgain, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(mode, undeclared: true, range: delete != "one key", rangeIn: delete.EndsWith('0') ? 0 : 1);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        var other = await LateIncreaseAsync(mode, TimeSpan.FromSeconds(30));
        if (from == "v10.6.0")
            other = other with { KnowsDeletes = false };
        if (from == "another region")
            other = other with { OriginClusterId = "elsewhere" };
        if (from.EndsWith("region"))
            Land(it, other);
        using (from.StartsWith("deleted") ? LatticeOriginContext.With("elsewhere") : null)
            await it.DeleteAsync();
        if (from == "after a clean-up")
        {
            // Another key was deleted after the increase and cleaned up too, so the newest stamp says nothing about this key.
            var deleted = await it.Leaf.Grain.GetClockAsync();
            await ClockPassesAsync(deleted);
            other = await LateIncreaseAsync(mode, TimeSpan.Zero);
            Assert.That(other.Timestamp, Is.GreaterThan(deleted), "precondition: the increase is newer than the delete");
            await ClockPassesAsync(other.Timestamp);
            await it.WriteAsync(DeferredWorkKey(1, 50), 1);
            await it.Leaf.Grain.DeleteAsync(DeferredWorkKey(1, 50));
            await it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
        }

        if (!from.EndsWith("region"))
            Land(it, other);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That(await it.ReadAsync(it.Key) & LateAmount, Is.EqualTo(LateAmount), "the leaf that opens next");
        if (increasedAgain)
            await it.WriteAsync(it.Key, 1);
        await it.PadAsync();

        var read = await ReadAfterAsync(it, how, it.Key);

        var both = LateAmount + (increasedAgain ? 1 : 0);
        Assert.That(read & both, Is.EqualTo(both));
        Assert.That(await FoldFromStartAsync(it) & both, Is.EqualTo(both), "folded from the start");
        if (how == "online snapshot")
            return;
        await it.Leaf.Grain.RebuildProjectionFromWalAsync();
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That(await it.ReadAsync(it.Key) & both, Is.EqualTo(both), "after a rebuild");
    }

    /// <summary>Waits until a stamp that is taken from the clock is newer than this one.</summary>
    private static Task ClockPassesAsync(HybridLogicalClock stamp) =>
        TestPoll.UntilAsync(() => DateTimeOffset.UtcNow.Ticks > stamp.WallClockTicks, "the clock to pass a stamp");

    /// <summary>A delete that another shard logged knows nothing of what this one acknowledged, so a newer row is no sign of a late increase.</summary>
    [Test]
    public async Task What_this_shard_acknowledged_stays_beside_an_older_delete_of_another_shard(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values("one key", "range logged in 0", "range logged in 1")] string delete,
        [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(mode, undeclared: true, range: true, rangeIn: delete.EndsWith('0') ? 0 : 1);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        var stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        if (delete != "one key")
            await LogDeleteOfAnotherShardAsync(it, delete.EndsWith('0') ? 0 : 1, scoped: true);
        using (LatticeHlcOverrideContext.With(new() { WallClockTicks = DateTime.UtcNow.AddSeconds(30).Ticks }))
            await it.WriteAsync(it.Key, 4);

        // It stands behind both increases, so neither is gone by the order in the log.
        if (delete == "one key")
            Land(it, new() { TreeId = MaterialiserTreeId, Kind = MutationKind.Delete, Key = it.Key, Timestamp = stamp, IsTombstone = true, ShardIndex = 1, DeleteScope = DeleteScope.NoneOpen });
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(6));
        Assert.That(await FoldFromStartAsync(it), Is.EqualTo(6), "folded from the start");
    }

    /// <summary>
    /// The snapshot is one of v10.6.0, which does not say what had been deleted, and claims less than it holds. The leaf reads
    /// the delete again and leaves the row alone. The next increase has to say so, for the opening that starts from the same snapshot.
    /// </summary>
    [Test]
    public async Task An_increase_after_an_opening_that_left_a_row_alone_is_not_taken_for_a_late_one(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode)
    {
        var it = CounterLeaf(mode, undeclared: true, range: true, rangeIn: 0);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        await it.DeleteAsync();
        await it.WriteAsync(it.Key, 4);
        await StoreSnapshotAsync(it);
        var stored = it.Leaf.Stored!;
        stored.DeletesUnderRows = null;
        stored.DeletesUnknownUpTo = null;
        stored.SnapshotOffset = stored.SnapshotOffsetsByPartition![0] = -1;
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(4), "precondition: the delete left the row alone");
        await it.WriteAsync(it.Key, 1);
        it.Leaf.Crash();
        it.Leaf.Stored = stored;

        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(5));
    }

    /// <summary>A counter can be stored as a plain value, as a batch does. That does not say which delete it came after, and must not go with it.</summary>
    [Test]
    public async Task A_plain_value_that_a_counter_goes_on_from_is_not_taken_for_a_late_increase(
        [Values("one key", "range logged in 0", "range logged in 1")] string delete, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true, range: delete != "one key", rangeIn: delete.EndsWith('0') ? 0 : 1);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        await it.DeleteAsync();
        await it.Leaf.Grain.SetAsync(it.Key, GCounterState(("p", 4)));
        await it.WriteAsync(it.Key, 1);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(5), "precondition: the open leaf");
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(5));
        Assert.That(await FoldFromStartAsync(it), Is.EqualTo(5), "folded from the start");
    }

    /// <summary>A leaf that stores a snapshot while it opens, and stops then, has not read the range delete yet. The next opening starts from that snapshot.</summary>
    [Test]
    public async Task A_snapshot_in_the_middle_of_an_opening_says_which_increases_can_have_come_after_a_delete(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values("v10.6.0", "after a clean-up")] string from)
    {
        var it = CounterLeaf(mode, undeclared: true, range: true, rangeIn: 0);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        await it.DeleteAsync();
        if (from == "after a clean-up")
            await it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
        Land(it, await LateIncreaseAsync(mode, TimeSpan.FromSeconds(30)) with { KnowsDeletes = from != "v10.6.0" });
        for (var i = 0; i < 40; i++)
            await it.WriteAsync(DeferredWorkKey(0, 60 + i), 1);
        it.Leaf.Crash();
        it.Leaf.Stored = null;
        it.Leaf.Wal[0].OnRead = async () =>
        {
            await it.Leaf.Grain.CaptureSnapshotAsync();
            throw new OperationCanceledException("cut short");
        };
        Assert.That(async () => await it.Leaf.ActivateAsync(), Throws.InstanceOf<OperationCanceledException>());
        it.Leaf.Wal[0].OnRead = null;
        List<string> stored = [];
        foreach (var row in it.Leaf.Stored!.EnumerateRows())
            stored.Add(row.Key);
        Assert.That(stored, Does.Contain(it.Key), "precondition: the snapshot has the increase");
        it.Leaf.Crash();

        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key) & LateAmount, Is.EqualTo(LateAmount));
        await it.Leaf.Grain.CaptureSnapshotAsync();
        Assert.That(it.Leaf.Stored!.UnplacedChanges, Is.Null, "an open leaf has read every delete");
    }
}
