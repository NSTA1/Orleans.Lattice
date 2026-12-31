using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A tree is declared for counters, and a silo of v10.6.0 has taken a batch that writes a plain value to a key that does not exist yet. A move passes the prepare on, once or with every
    /// sweep. The counter is increased here, the batch is decided, and the leaf opens before it hears of the end. That end still brings the value. If an older amount came with a copy, nobody
    /// can tell the two apart, and the value counts as settled.
    /// </summary>
    [Test]
    public Task A_passed_on_plain_value_is_added_by_an_end_that_comes_after_an_opening(
        [Values(1, 3)] int timesPassedOn, [Values] bool snapshot, [Values] bool hasOlderAmount, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        for (var i = 0; i < timesPassedOn; i++)
        {
            using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
            using var stamps = LatticeOriginalPrepareStampContext.With(new() { [it.Key] = at });
            await PrepareAsync(it.Leaf.Grain, batch, GCounterState(("v", 4)), it.Key);
        }

        if (hasOlderAmount)
            await CopyBatch.SendAsync([new LwwEntry(it.Key, LwwValue<byte[]>.Create(GCounterState(("r8", 8)), Later(at, -5)), LatticeMergeMode.GCounter) { DeletedUpTo = default(HybridLogicalClock), OpenChanges = [] }], 1,
                rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        await it.WriteAsync(it.Key, 32);
        if (snapshot)
            await StoreSnapshotAsync(it);
        it.Decide(batch);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        await EndAsync(it, batch, (GCounterState(("v", 4)), []), saysChange: false, stamp: at);

        var expected = hasOlderAmount ? 40 : 36;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        await it.PadAsync();
        for (var opening = 1; opening <= 3; opening++)
            Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected), $"{how}, opening {opening}");
    });

    /// <summary>
    /// The same batch has ended, its value was read, and the counter was increased then. The increase says what it was made on. An opening reads it before the batch's end, and
    /// puts the value under it: the value is no older amount that was deleted there.
    /// </summary>
    [Test]
    public Task A_passed_on_plain_value_stays_under_an_increase_that_was_made_on_it(
        [Values(1, 3)] int timesPassedOn, [Values] bool snapshotBeforeTheEnd, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        for (var i = 0; i < timesPassedOn; i++)
        {
            using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
            using var stamps = LatticeOriginalPrepareStampContext.With(new() { [it.Key] = at });
            await PrepareAsync(it.Leaf.Grain, batch, GCounterState(("v", 4)), it.Key);
        }

        if (snapshotBeforeTheEnd)
            await StoreSnapshotAsync(it);
        it.Decide(batch);
        await EndAsync(it, batch, (GCounterState(("v", 4)), []), saysChange: false, stamp: at);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(4), "the batch has ended");
        await it.WriteAsync(it.Key, 32);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(36), "the open leaf");
        await it.PadAsync();
        for (var opening = 1; opening <= 3; opening++)
            Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(36), $"{how}, opening {opening}");
    });

    /// <summary>
    /// The batch's value (4) is the row here, and the last page of a move brings an older amount (8) that it had not replaced where the slot was. The two are joined, and then the counter is increased by 32. The increase
    /// names the value as what it was made on. The page's record has to name it too: an opening would find the joined row older than that, and drop all but the 32.
    /// </summary>
    [Test]
    public Task An_amount_that_a_page_adds_to_a_batchs_value_stays_under_a_later_increase([ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        await StageWholeCounterAsync(it, batch, 4);
        await it.CommitAsync(batch);
        await CopyBatch.SendAsync([new LwwEntry(it.Key, LwwValue<byte[]>.Create(GCounterState(("r8", 8)), Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60)), LatticeMergeMode.GCounter) { DeletedUpTo = default(HybridLogicalClock), OpenChanges = [] }], 1,
            rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(12), "precondition: the page is joined with the value");
        await it.WriteAsync(it.Key, 32);

        await HoldsAsync(it, 44, how);
        Assert.That(await FoldFromStartAsync(it), Is.EqualTo(44), "in a backup of the whole log");
    });
}
