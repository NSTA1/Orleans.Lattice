using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A counter that came as a copy: the leaf does not know yet that it is one, until it is increased here.
/// Records and calls that know it must not take the row for an ordinary value, or an amount that was
/// deleted comes back.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static async Task CopyRowAsync(DeletedBatchLeaf from, DeletedBatchLeaf to, bool resize = false)
    {
        using (resize ? LatticeCrdtJoinMergeContext.BeginScope() : null)
            await to.Leaf.Grain.MergeManyAsync(new() { [to.Key] = from.Leaf.Grain.EntriesForTest[from.Key] }, isCrossShardMigration: !resize);
    }

    private static async Task<DeletedBatchLeaf> UndeclaredLeafAsync(LatticeMergeMode mode, bool range = false, int rangeIn = 0)
    {
        var it = new DeletedBatchLeaf(mode, range, rangeIn, 1) { Undeclared = true };
        await it.OpenAsync();
        return it;
    }

    /// <summary>A counter was copied to the leaf twice, and increased there in between: the second copy was logged as joined.</summary>
    private static async Task<DeletedBatchLeaf> LeafThatJoinedACopyAsync(LatticeMergeMode mode, bool range, int rangeIn)
    {
        var first = await UndeclaredLeafAsync(mode);
        await first.WriteAsync(first.Key, 2);
        var it = await UndeclaredLeafAsync(mode, range, rangeIn);
        await CopyRowAsync(first, it);
        await it.WriteAsync(it.Key, 4);
        await first.WriteAsync(first.Key, 1);
        await CopyRowAsync(first, it);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(7), "precondition: joined");
        Assert.That((await LogOfAsync(it, 1)).Count(record => record.JoinedAs == mode), Is.EqualTo(1), "precondition: logged as joined");
        return it;
    }

    /// <summary>
    /// Issue #7104: what the copy of a resize relies on. A dividing leaf still names its old upper
    /// bound, its live rows do not show a delete, and the slot delta does.
    /// </summary>
    [Test]
    public async Task A_dividing_leaf_shows_its_old_bound_and_reports_its_deletes_only_in_the_slot_delta()
    {
        var state = new FakePersistentState<LeafNodeState>();
        var grain = CreateGrain(state);
        await grain.SetAsync("a", [1]);
        await grain.SetAsync("z", [1]);
        await grain.DeleteAsync("z");
        state.State.HighKeyExclusive = "zz";
        ArmInterruptedSplit(state, CreateSplitSiblingStub(), splitKey: "m");

        var live = await grain.GetLiveRawEntriesAndNextSiblingAsync();
        var delta = await grain.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), [.. Enumerable.Range(0, 16)], 16);

        Assert.Multiple(() =>
        {
            Assert.That(live.KeyRange.HighKeyExclusive, Is.EqualTo("zz"));
            Assert.That(live.Entries.Select(row => row.Key), Is.EqualTo(new[] { "a" }));
            Assert.That(delta.Delta.Entries["z"].IsTombstone, Is.True);
        });
    }

    /// <summary>
    /// Issue #7104: both halves of a dividing leaf hold a part of the counter, and a shard split, a merge or
    /// a resize copies them one after the other. The parts are joined, whichever comes first. The tree must
    /// declare the kind of value: a copy does not say it, so elsewhere the newer part replaces the older one.
    /// </summary>
    [Test]
    public async Task Both_parts_of_a_counter_are_joined_when_they_are_copied_one_after_the_other(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool resize,
        [Values] bool newerFirst, [ValueSource(nameof(WaysToReadItAgain))] string how)
    {
        var (older, newer) = (await UndeclaredLeafAsync(mode), await UndeclaredLeafAsync(mode));
        await older.WriteAsync(older.Key, 2);
        using (LatticeHlcOverrideContext.With(HybridLogicalClock.Tick(await older.Leaf.Grain.GetClockAsync())))
            await newer.WriteAsync(newer.Key, 4);
        Assert.That(newer.Leaf.Grain.EntriesForTest[newer.Key].Timestamp, Is.GreaterThan(older.Leaf.Grain.EntriesForTest[older.Key].Timestamp), "precondition");
        var it = new DeletedBatchLeaf(mode, range: false, rangeIn: 0, readLast: 1);
        await it.OpenAsync();

        await CopyRowAsync(newerFirst ? newer : older, it, resize);
        await CopyRowAsync(newerFirst ? older : newer, it, resize);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(6), "the open leaf");
        Assert.That(await ReadInThisWayAsync(it, how), Is.EqualTo(6), how);
    }

    /// <summary>
    /// The counter moves to a shard that joins a copy, is deleted there and increased, and moves on. The
    /// next shard gets a copy with the new amount only, and reads the joined record of the one before.
    /// </summary>
    [Test]
    public async Task What_was_deleted_where_a_copy_had_been_joined_stays_deleted_on_the_next_shard(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool range, [Values(0, 1)] int rangeIn,
        [Values("copied once", "copied again", "increased here", "increased here, copied again")] string then, [ValueSource(nameof(WaysToReadItAgain))] string how)
    {
        var before = await LeafThatJoinedACopyAsync(mode, range, rangeIn);
        await before.DeleteAsync();
        await before.WriteAsync(before.Key, 8);
        var it = await UndeclaredLeafAsync(mode, range, rangeIn);
        for (var partition = 0; partition < 2; partition++)
        {
            foreach (var record in await LogOfAsync(before, partition))
                Log(it.Leaf, partition, record with { ShardIndex = 1 });
        }

        await CopyRowAsync(before, it);
        if (then.StartsWith("increased here"))
            await it.WriteAsync(it.Key, 16);
        if (then.EndsWith("copied again"))
            await CopyRowAsync(before, it);
        var expected = then.StartsWith("increased here") ? 24 : 8;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "precondition: the open leaf");

        Assert.That(await ReadInThisWayAsync(it, how), Is.EqualTo(expected), how);

        var next = await UndeclaredLeafAsync(mode);
        await CopyRowAsync(it, next);
        Assert.That(await next.ReadAsync(next.Key), Is.EqualTo(expected), "moved on once more");
    }

    /// <summary>The same on the leaf that had joined the copy. The counter is deleted there, moves away and comes back, or a resize copies it.</summary>
    [Test]
    public async Task What_was_deleted_after_a_copy_was_joined_stays_deleted_when_a_plain_copy_follows(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool range, [Values(0, 1)] int rangeIn,
        [Values] bool resize, [Values] bool increasedAfterwards, [ValueSource(nameof(WaysToReadItAgain))] string how)
    {
        var it = await LeafThatJoinedACopyAsync(mode, range, rangeIn);
        await it.DeleteAsync();
        int[] slot = [ShardMap.GetVirtualSlot(it.Key, LatticeConstants.DefaultVirtualShardCount)];
        if (!resize)
            await it.Leaf.Grain.MarkSlotsMovedAwayAsync(slot, LatticeConstants.DefaultVirtualShardCount);
        var other = await UndeclaredLeafAsync(mode);
        using (LatticeHlcOverrideContext.With(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync())))
            await other.WriteAsync(other.Key, 8);
        await CopyRowAsync(other, it, resize);
        if (!resize)
            await it.Leaf.Grain.UnmarkSlotsMovedAwayAsync(slot, LatticeConstants.DefaultVirtualShardCount);
        if (increasedAfterwards)
            await it.WriteAsync(it.Key, 16);
        var expected = increasedAfterwards ? 24 : 8;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "precondition: the open leaf");

        Assert.That(await ReadInThisWayAsync(it, how), Is.EqualTo(expected), how);
    }

    /// <summary>A copied counter is increased here for the first time while its delete is being logged.</summary>
    [Test]
    public Task A_copied_counter_that_is_increased_while_its_delete_is_logged_starts_from_nothing(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool range, [Values] bool resize,
        [Values] bool inBatches, [ValueSource(nameof(WaysToReadItAgain))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var old = await UndeclaredLeafAsync(mode);
        await old.WriteAsync(old.Key, 2);
        var it = new DeletedBatchLeaf(mode, range, 0, 1) { Undeclared = true, WritesInBatches = inBatches };
        await it.OpenAsync();
        await CopyRowAsync(old, it, resize);
        var held = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
        var delete = it.DeleteAsync();
        it.Leaf.Writer!.HoldReplies = null;
        var increase = it.WriteAsync(it.Key, 7);
        held.SetResult();
        await delete;
        await increase;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(7), "the open leaf");

        Assert.That(await ReadInThisWayAsync(it, how), Is.EqualTo(7), how);
    });
}
