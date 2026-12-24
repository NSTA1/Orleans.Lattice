using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A leaf divides between a batch's prepare and its commit. At the commit it hands the prepared value
/// on to the leaf that has the key now, with the stamp of the prepare. Whether a range delete removed
/// that value or came before it, an opening gives what the leaf had (issue #7006).
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static async Task<Guid> HandOnAsync(DeletedBatchLeaf it, int amount, HybridLogicalClock prepared)
    {
        var batch = Guid.NewGuid();
        using (LatticeOriginalPrepareStampContext.With(new() { [it.Key] = prepared }))
            await it.PrepareAsync(batch, amount);
        await it.CommitAsync(batch);
        return batch;
    }

    [Test]
    public async Task What_a_batch_hands_on_after_a_division_is_deleted_only_by_a_delete_that_came_later(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode,
        [Values("handed on, deleted", "deleted, handed on", "handed on twice, deleted", "handed on, deleted, handed on")] string story,
        [ValueSource(nameof(WaysToReadTheLog))] string how, [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast)
    {
        if (mode == LatticeMergeMode.LwwRegister && story == "deleted, handed on" && how != "opens from the log")
            Assert.Ignore("the delete is read again over the value that came after it, known as #7043");
        var it = new DeletedBatchLeaf(mode, range: true, rangeIn, readLast);
        await it.OpenAsync();
        var first = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var second = HybridLogicalClock.Tick(first);
        int? expected = null;
        switch (story)
        {
            case "deleted, handed on":
                await it.DeleteAsync();
                await HandOnAsync(it, 3, first);
                expected = 3;
                break;
            case "handed on, deleted, handed on":
                await HandOnAsync(it, 3, first);
                await it.DeleteAsync();
                await HandOnAsync(it, 5, HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()));
                expected = 5;
                break;
            default:
                await HandOnAsync(it, 3, first);
                if (story.Contains("twice"))
                    await HandOnAsync(it, 5, second);
                await it.DeleteAsync();
                break;
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "precondition: the open leaf");
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected));
    }

    /// <summary>A leaf that opened from a snapshot has not read the prepare, and its deletes still record that they found it.</summary>
    [Test]
    public async Task A_delete_after_an_opening_from_a_snapshot_records_what_a_batch_had_handed_on_before(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode, [Values(0, 1)] int rangeIn)
    {
        var it = new DeletedBatchLeaf(mode, range: true, rangeIn, 1);
        await it.OpenAsync();
        await HandOnAsync(it, 3, HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()));
        await StoreSnapshotAsync(it);
        it.Leaf.Stored!.SnapshotOffsetsByPartition = [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset)];
        it.Leaf.Stored.SnapshotOffset = it.Leaf.Stored.SnapshotOffsetsByPartition[0];
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(3), "precondition: held by the snapshot");

        await it.DeleteAsync();

        var prepare = it.Leaf.Wal[1].NewestOffset;
        var delete = (await LogOfAsync(it, rangeIn)).Last(static record => record.Kind == MutationKind.DeleteRange);
        var found = delete.DeleteScope!.CarriedPreparesUpTo;
        Assert.That(found, Is.Not.Null);
        Assert.That(found![1], Is.GreaterThan(0).And.LessThanOrEqualTo(prepare));
    }

    /// <summary>
    /// Batch and range delete overlap, so either result is right. What the open leaf shows has to be what
    /// it shows after an opening: once the delete arrives after the value although its stamp was given
    /// out before, and once a second batch is still open when the delete removes the first one's value.
    /// </summary>
    [Test]
    public async Task What_a_batch_hands_on_while_a_range_delete_runs_reads_the_same_after_an_opening(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode, [Values] bool secondBatchOpen,
        [ValueSource(nameof(WaysToReadTheLog))] string how, [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast)
    {
        var it = new DeletedBatchLeaf(mode, range: true, rangeIn, readLast);
        await it.OpenAsync();
        var first = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var second = HybridLogicalClock.Tick(first);
        if (secondBatchOpen)
        {
            await HandOnAsync(it, 3, first);
            var open = Guid.NewGuid();
            using (LatticeOriginalPrepareStampContext.With(new() { [it.Key] = second }))
                await it.PrepareAsync(open, 5);
            await it.DeleteAsync();
            await it.CommitAsync(open);
        }
        else
        {
            var stamp = HybridLogicalClock.Tick(second);
            await it.WriteAsync(DeferredWorkKey(1, 41), 1);
            Assert.That(await it.Leaf.Grain.GetClockAsync(), Is.GreaterThan(stamp), "precondition: the leaf's clock is past the delete's stamp");
            await HandOnAsync(it, 3, first);
            using (LatticeHlcOverrideContext.With(stamp))
                await it.DeleteAsync();
        }

        var shown = await it.ReadAsync(it.Key);
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(shown));
    }

    /// <summary>
    /// The leaf that took the value in divides again. The third leaf gets the row, reads the log from
    /// before the batch, and must neither add the change a second time nor bring back what it deleted.
    /// </summary>
    [Test]
    public async Task What_a_batch_handed_on_counts_once_on_the_leaf_of_another_division(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode, [Values(null, true, false)] bool? deletedInRange,
        [ValueSource(nameof(WaysToReadTheLog))] string how, [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast)
    {
        var second = new DeletedBatchLeaf(mode, range: true, rangeIn, readLast);
        await second.OpenAsync();
        var batch = await HandOnAsync(second, 3, HybridLogicalClock.Tick(await second.Leaf.Grain.GetClockAsync()));
        var deleted = deletedInRange is not null;
        var third = new DeletedBatchLeaf(mode, range: deletedInRange != false, rangeIn, readLast);
        await third.OpenAsync();
        foreach (var record in (await LogOfAsync(second, 1)).Where(record => record.Key == second.Key))
            Log(third.Leaf, 1, record);
        third.LogCommit(batch);
        await third.Leaf.Grain.MergeEntriesAsync(new() { [third.Key] = second.Leaf.Grain.EntriesForTest[second.Key] });
        if (deleted)
            await third.DeleteAsync();
        int? expected = deleted ? null : 3;
        Assert.That(await third.ReadAsync(third.Key), Is.EqualTo(expected), "precondition: the open leaf");
        await third.PadAsync();

        Assert.That(await ReadAfterAsync(third, how, third.Key), Is.EqualTo(expected));
    }

    /// <summary>A batch of another cluster keeps the source's stamp, without any split or division.</summary>
    [Test]
    public async Task What_a_batch_of_another_cluster_brought_is_deleted_only_by_a_range_delete_that_came_later(
        [Values] bool deletedLater, [ValueSource(nameof(WaysToReadTheLog))] string how, [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast)
    {
        if (!deletedLater && how != "opens from the log")
            Assert.Ignore("the delete is read again over the value that came after it, known as #7057");
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, rangeIn, readLast);
        await it.OpenAsync();
        var stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        if (!deletedLater)
            await it.DeleteAsync();
        var batch = Guid.NewGuid();
        await PrepareReplicatedAsync(it, batch, stamp, passedOn: false);
        await it.CommitAsync(batch);
        if (deletedLater)
            await it.DeleteAsync();
        int? expected = deletedLater ? null : 3;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "precondition: the open leaf");
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected));
    }
}
