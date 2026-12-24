using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Stamps that meet (issue #7036). Where a silo's clock lags behind the stamps, the next one is a single
/// step above the last. It is then the stamp under which a leaf notes the delete below the change, and a
/// tombstone wins a tie.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static readonly string[] WaysToReadItAgain = ["again", "opens from the log", "opens from a snapshot", "opens from a snapshot that claims less", "online snapshot"];

    private static async Task<int?> ReadInThisWayAsync(DeletedBatchLeaf it, string how)
    {
        if (how != "again")
            return await ReadAfterAsync(it, how, it.Key);
        foreach (var partition in new[] { 1, 0 })
        {
            foreach (var record in await LogOfAsync(it, partition))
                ((ILeafProjection)it.Leaf.Grain).Apply(record);
        }

        return await it.ReadAsync(it.Key);
    }

    /// <summary>The next stamp of a leaf, a minute ahead of the clock if that lags.</summary>
    private static async Task<HybridLogicalClock> NextStampAsync(DeletedBatchLeaf it, bool lagging) =>
        lagging ? new() { WallClockTicks = DateTime.UtcNow.AddMinutes(1).Ticks, Counter = 5 } : HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()) with { Counter = 5 };

    private static HybridLogicalClock Steps(HybridLogicalClock stamp, int steps) => stamp with { Counter = stamp.Counter + steps };

    /// <summary>Writes with a stamp this many steps above <paramref name="stamp"/>, or with the leaf's next one.</summary>
    private static async Task WriteAtAsync(DeletedBatchLeaf it, int amount, HybridLogicalClock stamp, int? steps)
    {
        using (steps is { } above ? LatticeHlcOverrideContext.With(Steps(stamp, above)) : null)
            await it.WriteAsync(it.Key, amount);
    }

    private static async Task CopyAtAsync(DeletedBatchLeaf it, LatticeMergeMode mode, int amount, HybridLogicalClock stamp)
    {
        var row = mode == LatticeMergeMode.GCounter ? await RowOfAnotherShardAsync(it, amount, $"other{amount}") : LwwValue<byte[]>.Create([(byte)amount], stamp);
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row with { Timestamp = stamp } }, isCrossShardMigration: true);
    }

    [Test]
    public async Task A_change_just_above_a_delete_is_still_there_when_it_is_read_again(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode,
        [Values] bool range, [Values(0, 1)] int rangeIn, [Values(-1, 1, 2, null)] int? steps, [Values] bool lagging,
        [ValueSource(nameof(WaysToReadItAgain))] string how)
    {
        if (mode == LatticeMergeMode.LwwRegister && steps == -1)
            Assert.Ignore("an ordinary write below a delete loses to it");
        var it = new DeletedBatchLeaf(mode, range, rangeIn, 1) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        var delete = await NextStampAsync(it, lagging);
        using (LatticeHlcOverrideContext.With(delete))
            await it.DeleteAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.Null, "precondition: deleted");

        await WriteAtAsync(it, 3, delete, steps);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(3), "the open leaf");
        Assert.That(await ReadInThisWayAsync(it, how), Is.EqualTo(3), how);
    }

    /// <summary>
    /// While a shard moves, a range delete visits the new shard twice under one stamp. A copy that
    /// comes in between is deleted by the second visit, and stays deleted.
    /// </summary>
    [Test]
    public async Task A_copy_between_two_visits_of_a_range_delete_stays_deleted(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode, [Values(0, 1)] int rangeIn,
        [Values(1, 2)] int copies, [Values(1, 2, null)] int? steps, [Values] bool lagging, [Values] bool opensBetween, [ValueSource(nameof(WaysToReadItAgain))] string how)
    {
        var it = new DeletedBatchLeaf(mode, range: true, rangeIn, 1) { Undeclared = true };
        await it.OpenAsync();
        var delete = await NextStampAsync(it, lagging);
        using (LatticeHlcOverrideContext.With(delete))
            await it.DeleteAsync();
        await CopyAtAsync(it, mode, 2, Steps(delete, -2));
        if (copies == 2)
            await CopyAtAsync(it, mode, 8, Steps(delete, -1));
        using (LatticeHlcOverrideContext.With(delete))
            await it.DeleteAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.Null, "precondition: deleted");
        if (opensBetween)
        {
            await StoreSnapshotAsync(it);
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }

        await WriteAtAsync(it, 3, delete, steps);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(3), "the open leaf");
        Assert.That(await ReadInThisWayAsync(it, how), Is.EqualTo(3), how);
    }

    /// <summary>
    /// A change from elsewhere, as a replicated one, is older than a range delete that found no row of
    /// its key but removed another, so the leaf has logged it. The change counts on the open leaf, and
    /// when it is read again.
    /// </summary>
    [Test]
    public async Task A_change_older_than_a_range_delete_that_found_no_row_counts_when_it_is_read_again(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values(0, 1)] int rangeIn, [Values(0, 1, 10)] int minutesOlder,
        [Values] bool inBatches, [Values] bool changedAfterwards, [ValueSource(nameof(WaysToReadItAgain))] string how)
    {
        if (minutesOlder == 10 && !changedAfterwards)
            Assert.Ignore("older than what the leaf remembers of its deletes: an opening removes it, as in v10.6.0");
        var it = new DeletedBatchLeaf(mode, range: true, rangeIn, 1) { Undeclared = true, WritesInBatches = inBatches };
        await it.OpenAsync();
        var delete = await NextStampAsync(it, lagging: false);
        using (LatticeHlcOverrideContext.With(delete))
            await it.DeleteAsync();
        Assert.That(await it.ReadAsync(it.Neighbour), Is.Null, "precondition: another key was deleted");
        using (LatticeHlcOverrideContext.With(Steps(delete, -1) with { WallClockTicks = delete.WallClockTicks - TimeSpan.FromMinutes(minutesOlder).Ticks }))
            await it.WriteAsync(it.Key, 2);
        if (changedAfterwards)
            await it.WriteAsync(it.Key, 3);
        var expected = changedAfterwards ? 5 : 2;

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        Assert.That(await ReadInThisWayAsync(it, how), Is.EqualTo(expected), how);
    }

    /// <summary>
    /// The old shard had nothing to delete and its clock lags, so an increase acknowledged there after
    /// the delete is stamped below it (issue #7052). Its copy comes after the only visit, and counts.
    /// </summary>
    [Test]
    public async Task An_increase_after_a_range_delete_that_is_copied_with_an_older_stamp_counts(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values(0, 1)] int rangeIn, [Values] bool lagging, [ValueSource(nameof(WaysToReadItAgain))] string how)
    {
        var old = new DeletedBatchLeaf(mode, range: true, rangeIn, 1) { Undeclared = true };
        await old.OpenAsync();
        await old.WriteAsync(old.Key, 2);
        var it = new DeletedBatchLeaf(mode, range: true, rangeIn, 1) { Undeclared = true };
        await it.OpenAsync();
        var copy = old.Leaf.Grain.EntriesForTest[old.Key];
        var delete = lagging ? await NextStampAsync(it, lagging) : Steps(copy.Timestamp, 1);
        using (LatticeHlcOverrideContext.With(delete))
            await it.DeleteAsync();
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = copy }, isCrossShardMigration: true);

        await it.WriteAsync(it.Key, 3);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(5), "the open leaf");
        Assert.That(await ReadInThisWayAsync(it, how), Is.EqualTo(5), how);
    }

    /// <summary>A copy replaces the one before it, whose stamp is one step below or further away.</summary>
    [Test]
    public async Task A_copy_just_above_the_copy_it_replaces_is_still_there_when_it_is_read_again(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode, [Values(1, 2)] int steps, [Values] bool lagging,
        [Values] bool snapshotBetween, [Values] bool changedAfterwards, [ValueSource(nameof(WaysToReadItAgain))] string how)
    {
        var it = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await it.OpenAsync();
        var stamp = await NextStampAsync(it, lagging);
        await CopyAtAsync(it, mode, 2, stamp);
        if (snapshotBetween)
            await StoreSnapshotAsync(it);
        await CopyAtAsync(it, mode, 8, Steps(stamp, steps));
        if (changedAfterwards)
            await it.WriteAsync(it.Key, 3);
        var expected = !changedAfterwards ? 8 : mode == LatticeMergeMode.GCounter ? 11 : 3;

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        Assert.That(await ReadInThisWayAsync(it, how), Is.EqualTo(expected), how);
    }
}
