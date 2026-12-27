using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A batch's sender gives a prepare up that lands all the same, and prepares again after the key was deleted. The second
/// change is a new one: the delete removed only the first (issue #7044 took it for the first after an opening).
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const string LandsElsewhere = "lands late on another leaf";

    /// <summary>The prepare of a batch, or of one of another cluster that brings the stamp <paramref name="foreign"/>.</summary>
    private static async Task PrepareAtAsync(DeletedBatchLeaf it, Guid batch, int amount, HybridLogicalClock? foreign)
    {
        using var origin = foreign is null ? null : LatticeOriginContext.With("peer");
        using var stamp = LatticeHlcOverrideContext.With(foreign);
        await it.PrepareAsync(batch, amount);
    }

    private static HybridLogicalClock? ClockOf(string cluster) => cluster switch
    {
        "own" => null,
        "peer, behind" => new() { WallClockTicks = DateTimeOffset.UtcNow.AddHours(-1).UtcTicks },
        _ => new() { WallClockTicks = DateTimeOffset.UtcNow.AddHours(1).UtcTicks },
    };

    /// <summary>The record that <paramref name="from"/> logged last in the key's partition, logged once more here by another leaf.</summary>
    private static void LogCopyOfPrepare(DeletedBatchLeaf it, DeletedBatchLeaf from, Guid batch)
    {
        var record = from.Leaf.Wal[1].Records.Last(prepare => prepare.IsPrepared && prepare.TransactionId == batch);
        it.Leaf.Wal[1].GrowTo(it.Leaf.Wal[1].NewestOffset + 1, _ => record);
    }

    [Test]
    public async Task A_change_that_is_prepared_again_after_a_delete_counts_after_an_opening(
        [Values("is taken in", LandsElsewhere)] string first, [Values("prepared again", "prepared again, deleted", "prepared again before the delete")] string then,
        [Values("own", "peer, behind", "peer, ahead")] string cluster, [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode,
        [Values] bool range, [Values(0, 1)] int readLast, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = new DeletedBatchLeaf(mode, range, rangeIn: 0, readLast);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (batch, clock) = (Guid.NewGuid(), ClockOf(cluster));
        await FirstPrepareAsync(it, mode, batch, clock, first);
        if (then == "prepared again before the delete")
            await PrepareAtAsync(it, batch, 2, clock);
        await it.DeleteAsync();
        if (then != "prepared again before the delete")
            await PrepareAtAsync(it, batch, 2, clock);
        if (then == "prepared again, deleted")
            await it.DeleteAsync();
        await it.CommitAsync(batch);
        var running = await it.ReadAsync(it.Key);
        await it.PadAsync();

        var read = await ReadAfterAsync(it, how, it.Key);

        if (then == "prepared again")
            Assert.That((running, read), Is.EqualTo(((int?)2, (int?)2)));
        else
            Assert.That(read, Is.EqualTo(running), "as on the open leaf");
    }

    private static async Task FirstPrepareAsync(DeletedBatchLeaf it, LatticeMergeMode mode, Guid batch, HybridLogicalClock? clock, string first)
    {
        if (first != LandsElsewhere)
        {
            await PrepareAtAsync(it, batch, 2, clock);
            return;
        }

        var other = new DeletedBatchLeaf(mode, range: true, 0, 0);
        await other.OpenAsync();
        await PrepareAtAsync(other, batch, 2, clock);
        LogCopyOfPrepare(it, other, batch);
    }

    /// <summary>A silo of v10.6.0 logged the prepares. They do not name the delete.</summary>
    [Test]
    public async Task A_change_that_v10_6_0_prepared_again_after_a_delete_counts_after_an_opening(
        [Values("is taken in", LandsElsewhere)] string first, [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode,
        [Values] bool range, [Values(0, 1)] int readLast)
    {
        var it = new DeletedBatchLeaf(mode, range, rangeIn: 0, readLast);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var batch = Guid.NewGuid();
        await FirstPrepareAsync(it, mode, batch, null, first);
        await it.DeleteAsync();
        await it.PrepareAsync(batch, 2);
        await it.CommitAsync(batch);
        await it.PadAsync();
        it.Leaf.Wal[1].Rewrite(static record => record.IsPrepared ? record with { BuildsOnDelete = null } : record);

        Assert.That(await ReadAfterAsync(it, "opens from the log", it.Key), Is.EqualTo(2));
    }

    /// <summary>
    /// The leaf has opened after the delete, and its snapshot names the first change, which it does not claim: an older batch
    /// is open. The second change stands behind the snapshot, or in it.
    /// </summary>
    [Test]
    public async Task A_change_that_is_prepared_again_after_a_delete_counts_after_an_opening_from_a_snapshot_between(
        [Values("before the second prepare", "before and after it", "before it and after the commit")] string snapshot, [Values("own", "peer, behind", "peer, ahead")] string cluster,
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool range, [Values(0, 1)] int readLast, [Values] bool deletedAgain)
    {
        var it = new DeletedBatchLeaf(mode, range, rangeIn: 0, readLast) { Cap = 0 };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        await it.PrepareAsync(Guid.NewGuid(), 1, DeferredWorkKey(1, 40));
        var (batch, clock) = (Guid.NewGuid(), ClockOf(cluster));
        await FirstPrepareAsync(it, mode, batch, clock, LandsElsewhere);
        await it.DeleteAsync();
        await OpenAgainAsync();
        await StoreSnapshotAsync(it);
        if (!range && cluster == "own")
            Assert.That(it.Leaf.Stored!.SettledChangesOfDeletedKeys, Contains.Key(it.Key), "precondition: the snapshot names it");
        await PrepareAtAsync(it, batch, 2, clock);
        if (snapshot == "before and after it")
            await StoreSnapshotAsync(it);
        await it.CommitAsync(batch);
        if (deletedAgain)
            await it.DeleteAsync();
        if (snapshot == "before it and after the commit")
            await StoreSnapshotAsync(it);
        int? right = deletedAgain ? null : 2;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(right), "the open leaf");

        for (var opening = 0; opening < 2; opening++)
        {
            await OpenAgainAsync();
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(right), $"opening {opening}");
            await StoreSnapshotAsync(it);
        }

        async Task OpenAgainAsync()
        {
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }
    }

    /// <summary>
    /// A leaf of an older build that a batch was handed on by logged the prepare once more, with its old stamp and behind the
    /// delete (#7162). That is not a second change.
    /// </summary>
    [Test]
    public async Task A_copy_of_a_deleted_change_behind_the_delete_stays_out(
        [Values("ended before the delete", LandsElsewhere)] string first, [Values] bool withAnEnd,
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool range, [Values(0, 1)] int readLast, [Values] bool fromASnapshot)
    {
        var it = new DeletedBatchLeaf(mode, range, rangeIn: 0, readLast) { Cap = 0 };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        await it.PrepareAsync(Guid.NewGuid(), 1, DeferredWorkKey(1, 40));
        var batch = Guid.NewGuid();
        await FirstPrepareAsync(it, mode, batch, null, first);
        if (first != LandsElsewhere)
            await it.CommitAsync(batch);
        await it.DeleteAsync();
        if (fromASnapshot)
        {
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
            await StoreSnapshotAsync(it);
        }

        LogCopyOfPrepare(it, it, batch);
        if (withAnEnd || first == LandsElsewhere)
            it.LogCommit(batch);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.Null);
    }

    /// <summary>A prepare that its sender gave up lands after the batch has ended and the key was deleted.</summary>
    [Test]
    public async Task A_prepare_that_lands_after_the_end_and_a_delete_leaves_the_key_as_the_open_leaf_has_it(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool range, [Values(0, 1)] int readLast,
        [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = new DeletedBatchLeaf(mode, range, rangeIn: 0, readLast);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var batch = Guid.NewGuid();
        await it.PrepareAsync(batch, 2);
        await it.CommitAsync(batch);
        await it.DeleteAsync();
        await it.PrepareAsync(batch, 2);
        Assert.That(await it.ReadAsync(it.Key), Is.Null, "the open leaf");
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.Null);
    }
}
