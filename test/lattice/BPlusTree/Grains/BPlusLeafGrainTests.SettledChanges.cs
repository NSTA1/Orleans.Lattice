using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A leaf opens from a snapshot that claims a delete, and not yet the prepare of a batch that the delete came after
/// (issue #7044). It reads the prepare again, and the batch has long committed.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static async Task<DeletedBatchLeaf> LeafThatFollowsItsWritesAsync(LatticeMergeMode mode, int rangeIn, int readLast)
    {
        var rig = new LiveAdvanceRig(partitions: 2);
        await InitialiseOwnMarkerAsync(rig);
        var it = new DeletedBatchLeaf(mode, range: true, rangeIn, readLast) { FollowedBy = rig };
        await it.OpenAsync();
        await it.WriteAsync(DeferredWorkKey(0, 30), 1);
        return it;
    }

    /// <summary>Another author's record, which holds the leaf's position in this partition until the leaf has read it.</summary>
    private static void WriteUnstampedByAnother(DeletedBatchLeaf it, int partition)
    {
        var wal = it.Leaf.Wal[partition];
        wal.GrowTo(wal.NewestOffset + 1, _ => BuildTerminal(Guid.NewGuid(), committed: false));
        ((FencedDeferredWorkWriter)it.Leaf.Writer!).UnstampedByOthers[partition] = wal.NewestOffset;
    }

    /// <summary>
    /// No batch is open. The leaf's position passes the delete in one partition of the log, and is held in the other.
    /// </summary>
    [Test]
    public async Task A_deleted_change_of_a_batch_stays_deleted_when_only_the_deletes_partition_was_passed(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values(0, 1)] int readLast, [Values] bool openedBefore,
        [Values("after the delete", "before the delete", "before and after")] string snapshot, [Values("nothing", "a change", "a batch")] string after)
    {
        var it = await LeafThatFollowsItsWritesAsync(mode, 0, readLast);
        await it.WriteAsync(it.Key, 2);
        if (openedBefore)
        {
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
            await it.WriteAsync(DeferredWorkKey(0, 30), 1);
        }

        WriteUnstampedByAnother(it, 1);
        var held = it.Leaf.Wal[1].NewestOffset;
        await CommitAsync(3);
        if (snapshot != "after the delete")
            await SnapshotAsync();
        await it.DeleteAsync();
        if (snapshot != "before the delete")
            await SnapshotAsync();
        if (after == "a change")
            await it.WriteAsync(it.Key, 5);
        if (after == "a batch")
            await CommitAsync(5);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(after == "nothing" ? null : (int?)5));

        async Task CommitAsync(int amount)
        {
            var batch = Guid.NewGuid();
            await it.PrepareAsync(batch, amount);
            await it.CommitAsync(batch);
        }

        async Task SnapshotAsync()
        {
            // The position passes the commit with a write of the leaf's own above it.
            await it.WriteAsync(DeferredWorkKey(0, 31), 1);
            await it.Leaf.Grain.TryAdvanceLiveCheckpointAsync();
            await it.Leaf.Grain.CaptureSnapshotAsync();
            var claims = it.Leaf.Stored!.SnapshotOffsetsByPartition!;
            Assert.That((claims[0], claims[1] < held), Is.EqualTo((it.Leaf.Wal[0].NewestOffset, true)), "precondition: one partition is passed, the other is held");
        }
    }

    /// <summary>
    /// docs/lattice/ttl.md: "A durable (no-TTL) CRDT write leaves any existing expiry unchanged." A batch's change is added to a counter that will expire, and the
    /// leaf reads both again. It has to, unless a delete has removed the batch's since.
    /// </summary>
    [Test]
    public Task A_batchs_change_that_no_delete_has_removed_since_leaves_the_expiry_as_it_is(
        [Values(LatticeMergeMode.GCounter)] LatticeMergeMode mode, [Values("never", "before the batch", "after a first batch")] string deleted,
        [Values(0, 1)] int rangeIn, [ValueSource(nameof(WaysToReadTheLog))] string how, [Values(0, 1)] int readLast) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(mode, range: true, rangeIn, readLast);
        await it.OpenAsync();
        if (deleted == "after a first batch")
            await CommitAsync(3);
        else
            await it.WriteAsync(it.Key, 2);
        if (deleted != "never")
            await it.DeleteAsync();
        await it.Leaf.Grain.ApplyCrdtDeltaAsync(it.Key, mode, GCounterDeltaBytes("r8", 8), LaterExpiry);
        await CommitAsync(5);
        var expected = deleted == "never" ? 15 : 13;
        Assert.That((await it.ReadAsync(it.Key), it.Leaf.Grain.EntriesForTest[it.Key].ExpiresAtTicks), Is.EqualTo((expected, LaterExpiry)), "the open leaf");
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected), "after it has read its log");
        Assert.That(it.Leaf.Grain.EntriesForTest[it.Key].ExpiresAtTicks, Is.EqualTo(LaterExpiry), "after it has read its log");

        async Task CommitAsync(int amount)
        {
            var batch = Guid.NewGuid();
            await it.PrepareAsync(batch, amount);
            await it.CommitAsync(batch);
        }
    });

    /// <summary>Many batches come after it before the leaf's position can pass any of them.</summary>
    [Test]
    public async Task A_deleted_change_of_a_batch_stays_deleted_after_a_thousand_more([Values(LatticeMergeMode.GCounter)] LatticeMergeMode mode)
    {
        var it = await LeafThatFollowsItsWritesAsync(mode, 0, 1);
        WriteUnstampedByAnother(it, 1);
        var batch = Guid.NewGuid();
        await it.PrepareAsync(batch, 3);
        await it.CommitAsync(batch);
        await it.DeleteAsync();
        await it.GoOnAsync(1_100);
        await it.WriteAsync(DeferredWorkKey(0, 31), 1);
        await it.Leaf.Grain.TryAdvanceLiveCheckpointAsync();
        await it.Leaf.Grain.CaptureSnapshotAsync();
        Assert.That(it.Leaf.Stored!.SnapshotOffsetsByPartition![1], Is.LessThan(3), "precondition: the prepare is not claimed");
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.Null);
    }

    /// <summary>The leaf keeps no list of what it has read and not applied, and an older batch is still open.</summary>
    [Test]
    public async Task A_deleted_change_of_a_batch_stays_deleted_without_a_list_of_unapplied_records(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values(0, 1)] int readLast, [Values] bool readOn, [Values(1, 2, 3)] int openings)
    {
        var it = new DeletedBatchLeaf(mode, range: true, 0, readLast) { Cap = 0 };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        await it.PrepareAsync(Guid.NewGuid(), 1, DeferredWorkKey(1, 40));
        var batch = Guid.NewGuid();
        await it.PrepareAsync(batch, 3);
        await it.CommitAsync(batch);
        await it.DeleteAsync();

        for (var opening = 1; opening <= openings; opening++)
        {
            if (readOn)
                await it.Leaf.Grain.DriveStarvedCheckpointAsync();
            Assert.That(await it.ReadAsync(it.Key), Is.Null, $"before opening {opening}");
            await StoreSnapshotAsync(it);
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
            Assert.That(await it.ReadAsync(it.Key), Is.Null, $"opening {opening}");
        }
    }

    /// <summary>
    /// The leaf divides. With an older batch open on another moved key, and no list of what was read and not applied, the
    /// new leaf reads that part of the log again from its start.
    /// </summary>
    [Test]
    public async Task A_deleted_change_of_a_batch_stays_deleted_in_a_new_leaf(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool openBatch, [Values] bool keepsAList, [Values] bool oldLeafOpenedAgain, [Values] bool writtenAfter, [Values(1, 2)] int openings)
    {
        var pair = new DividingPair(mode: mode, cap: keepsAList ? LatticeOptions.DefaultMaxDurableUnresolvedReplayWork : 0);
        var batch = Guid.NewGuid();
        foreach (var registry in new[] { pair.Donor.Registry, pair.Born.Registry })
        {
            registry.GetStatusAsync(batch).Returns(Task.FromResult(TxStatus.Committed));
            registry.GetStatusForSettlementAsync(batch).Returns(Task.FromResult(TxStatus.Committed));
        }

        var neighbour = Enumerable.Range(0, 99).Select(i => $"{WholeRowKey}{i}")
            .First(k => WalPartitionHash.Compute(k, DeferredWorkPartitions) == WalPartitionHash.Compute(WholeRowKey, DeferredWorkPartitions));
        pair.Donor.EditRow(row => row.ShardIndex = 0);
        await pair.Donor.ActivateAsync();
        await pair.Born.ActivateAsync();
        for (var i = 0; i < 6; i++)
            await pair.Donor.Grain.SetAsync($"m{i:D2}", DeferredWorkValue("neighbour"));
        await pair.Donor.Grain.ApplyCrdtDeltaAsync(WholeRowKey, mode, Change(2));
        using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
        using (LatticeDeltaContext.With(Change(3)))
        {
            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
            if (openBatch)
                await PrepareAsync(pair.Donor.Grain, Guid.NewGuid(), "staged"u8.ToArray(), neighbour);
            await PrepareAsync(pair.Donor.Grain, batch, "staged"u8.ToArray(), WholeRowKey);
        }

        pair.Donor.Wal[0].GrowTo(Math.Max(1, pair.Donor.Wal[0].NewestOffset + 1), _ => BuildTerminal(batch, committed: true));
        await pair.Donor.Grain.ApplyTxTerminalAsync(batch, committed: true);
        await pair.Donor.Grain.DeleteRangeAsync(OtherPartitionStart(), WholeRowKey + "\0");
        if (writtenAfter)
            await pair.Donor.Grain.ApplyCrdtDeltaAsync(WholeRowKey, mode, Change(5));
        if (oldLeafOpenedAgain)
            await pair.Donor.RestartAsync(cleanly: false);
        await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(WholeRowKey, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: the counter has moved");

        for (var opening = 0; opening < openings; opening++)
        {
            pair.Born.OnSave = null;
            await pair.Born.Grain.CaptureSnapshotAsync();
            pair.Born.Crash();
            await pair.Born.ActivateAsync();
        }

        var value = await pair.Born.Grain.GetAsync(WholeRowKey);
        Assert.That(value is null ? (int?)null : new DeletedBatchLeaf(mode, range: true, 0, 0).Decode(value), Is.EqualTo(writtenAfter ? 5 : (int?)null));

        byte[] Change(int amount) => mode == LatticeMergeMode.GCounter ? GCounterDeltaBytes($"r{amount}", amount) : SingleAddOrSetDelta($"{amount}");
    }
}
