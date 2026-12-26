using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A range delete gets its stamp at the router. A counter that is increased before it arrives is newer than it, and
/// holds what was in it before as well (issue #7033). The leaf leaves such a row alone and says so.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static async Task<IReadOnlyList<string>?> RangeDeleteAsync(DeletedBatchLeaf leaf, HybridLogicalClock stamp)
    {
        using var pinned = LatticeHlcOverrideContext.With(stamp);
        return (await leaf.Leaf.Grain.DeleteRangeAsync(leaf.RangeStart, leaf.Neighbour + "\0")).NewerCrdtKeys;
    }

    private static async Task<HybridLogicalClock> StampAsync(DeletedBatchLeaf leaf) => HybridLogicalClock.Tick(await leaf.Leaf.Grain.GetClockAsync());

    [Test]
    public async Task A_range_delete_reports_a_counter_that_was_increased_ahead_of_it(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool undeclared, [Values] bool wholeValues)
    {
        var leaf = new DeletedBatchLeaf(mode, range: false, rangeIn: 1, readLast: 1) { Undeclared = undeclared, WritesWholeValues = wholeValues };
        await leaf.OpenAsync();
        await leaf.WriteAsync(leaf.Key, 2);
        var stamp = await StampAsync(leaf);
        await leaf.WriteAsync(leaf.Key, 4);

        Assert.That(await RangeDeleteAsync(leaf, stamp), Is.EqualTo(new[] { leaf.Key }));
        Assert.That(await leaf.ReadAsync(leaf.Key), Is.EqualTo(6), "the leaf has no stamp to delete it with");
        Assert.That(await leaf.ReadAsync(leaf.Neighbour), Is.Null, "the older one is deleted as ever");
    }

    /// <summary>The increase has its stamp, and its record is on its way to the log.</summary>
    [Test]
    public async Task A_range_delete_reports_a_counter_with_an_increase_that_is_being_logged()
    {
        var leaf = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await leaf.OpenAsync();
        await leaf.WriteAsync(leaf.Key, 2);
        var stamp = await StampAsync(leaf);
        var hold = leaf.Leaf.Writer!.HoldAppends = new TaskCompletionSource();
        var increase = leaf.WriteAsync(leaf.Key, 4);
        leaf.Leaf.Writer.HoldAppends = null;
        Assert.That(increase.IsCompleted, Is.False, "precondition: it is being logged");

        var reported = await RangeDeleteAsync(leaf, stamp);
        hold.SetResult();
        await increase;

        Assert.That(reported, Is.EqualTo(new[] { leaf.Key }));
        Assert.That(await leaf.ReadAsync(leaf.Key), Is.EqualTo(6));
    }

    /// <summary>The delete that follows does with an undecided batch what every delete does: the batch comes after it.</summary>
    [Test]
    public async Task A_batch_that_is_undecided_beside_a_range_delete_counts_after_the_delete_that_follows_it([ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var leaf = CounterLeaf(LatticeMergeMode.GCounter, undeclared: false);
        await leaf.OpenAsync();
        await leaf.WriteAsync(leaf.Key, 2);
        var batch = Guid.NewGuid();
        await leaf.PrepareAsync(batch, 8);
        var stamp = await StampAsync(leaf);
        await leaf.WriteAsync(leaf.Key, 4);
        Assert.That(await RangeDeleteAsync(leaf, stamp), Is.EqualTo(new[] { leaf.Key }));

        await leaf.Leaf.Grain.DeleteAsync(leaf.Key);
        await leaf.CommitAsync(batch);

        Assert.That(await leaf.ReadAsync(leaf.Key), Is.EqualTo(8));
        await leaf.PadAsync();
        Assert.That(await ReadAfterAsync(leaf, how, leaf.Key), Is.EqualTo(8));
    }

    [Test]
    public async Task A_range_delete_says_nothing_of_a_newer_plain_value()
    {
        var leaf = CounterLeaf(LatticeMergeMode.LwwRegister, undeclared: true);
        await leaf.OpenAsync();
        await leaf.WriteAsync(leaf.Key, 2);
        var stamp = await StampAsync(leaf);
        await leaf.WriteAsync(leaf.Key, 4);

        Assert.That(await RangeDeleteAsync(leaf, stamp), Is.Null);
        Assert.That(await leaf.ReadAsync(leaf.Key), Is.EqualTo(4));
    }

    /// <summary>The range delete comes a second time, as it does after the key has moved, and what came after it stays.</summary>
    [Test]
    public async Task A_range_delete_says_nothing_of_a_counter_that_began_anew_after_it(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool undeclared,
        [Values] bool isBeingLogged, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var leaf = CounterLeaf(mode, undeclared);
        await leaf.OpenAsync();
        await leaf.WriteAsync(leaf.Key, 2);
        var stamp = await StampAsync(leaf);
        Assert.That(await RangeDeleteAsync(leaf, stamp), Is.Null);
        await leaf.WriteAsync(leaf.Key, 4);
        if (isBeingLogged)
        {
            var hold = leaf.Leaf.Writer!.HoldAppends = new TaskCompletionSource();
            var increase = leaf.WriteAsync(leaf.Key, 8);
            leaf.Leaf.Writer.HoldAppends = null;
            Assert.That(await RangeDeleteAsync(leaf, stamp), Is.Null);
            hold.SetResult();
            await increase;
        }

        await leaf.PadAsync();
        var expected = isBeingLogged ? 12 : 4;
        Assert.That(await ReadAfterAsync(leaf, how, leaf.Key), Is.EqualTo(expected));
        Assert.That(await RangeDeleteAsync(leaf, stamp), Is.Null);
        Assert.That(await leaf.ReadAsync(leaf.Key), Is.EqualTo(expected));
    }

    /// <summary>
    /// Two shards are merged. The range delete visits the surviving shard first, and then the counter arrives there with
    /// an increase that is newer than the delete, and with what was in it before. If the delete has removed a copy there,
    /// the shard refuses the next one, and the merge gives the row back before the map changes.
    /// </summary>
    [Test]
    public async Task A_range_delete_reports_a_copy_that_came_after_it_and_holds_what_was_there_before(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool undeclared, [Values] bool hadACopy)
    {
        var (old, survivor) = (CounterLeaf(mode, undeclared), CounterLeaf(mode, undeclared));
        await old.OpenAsync();
        await survivor.OpenAsync();
        await old.WriteAsync(old.Key, 2);
        if (hadACopy)
            await SendAsync(old, survivor);
        var stamp = HybridLogicalClock.Merge(await StampAsync(old), await StampAsync(survivor));
        Assert.That(await RangeDeleteAsync(survivor, stamp), Is.Null);
        await old.WriteAsync(old.Key, 4);
        var copy = (await old.Leaf.Grain.GetRawEntryAsync(old.Key))!.Value;
        Assert.That(copy.Timestamp, Is.GreaterThan(stamp), "precondition: the increase is newer than the delete");
        await SendAsync(copy, survivor);
        if (hadACopy)
        {
            Assert.That(await survivor.ReadAsync(survivor.Key), Is.Null, "precondition: the copy is refused");
            using var join = LatticeCrdtJoinMergeContext.BeginScope();
            await CopyBatch.SendAsync([copy], 10, rows => survivor.Leaf.Grain.MergeManyAsync(rows));
        }
        else
        {
            await SendAsync(copy, survivor);
        }

        Assert.That(await survivor.ReadAsync(survivor.Key), Is.EqualTo(6));
        Assert.That(await RangeDeleteAsync(survivor, stamp), Is.EqualTo(new[] { survivor.Key }));
        await survivor.WriteAsync(survivor.Key, 8);
        Assert.That(await RangeDeleteAsync(survivor, stamp), Is.EqualTo(new[] { survivor.Key }), "an increase does not make it new");

        await survivor.Leaf.Grain.DeleteAsync(survivor.Key);
        await survivor.WriteAsync(survivor.Key, 16);
        Assert.That(await RangeDeleteAsync(survivor, stamp), Is.Null, "its delete has removed the copy");
    }

    /// <summary>The range delete came to the old shard first, so the copy holds only what came after it.</summary>
    [Test]
    public async Task A_range_delete_says_nothing_of_a_copy_that_began_anew_after_it([Values] bool visitedHereToo)
    {
        var (old, next) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared: true), CounterLeaf(LatticeMergeMode.GCounter, undeclared: true));
        await old.OpenAsync();
        await next.OpenAsync();
        await old.WriteAsync(old.Key, 2);
        var stamp = HybridLogicalClock.Merge(await StampAsync(old), await StampAsync(next));
        Assert.That(await RangeDeleteAsync(old, stamp), Is.Null);
        if (visitedHereToo)
            Assert.That(await RangeDeleteAsync(next, stamp), Is.Null);
        await old.WriteAsync(old.Key, 4);

        await SendAsync(old, next);

        Assert.That(await RangeDeleteAsync(next, stamp), Is.Null);
        Assert.That(await next.ReadAsync(next.Key), Is.EqualTo(4));
    }
}
