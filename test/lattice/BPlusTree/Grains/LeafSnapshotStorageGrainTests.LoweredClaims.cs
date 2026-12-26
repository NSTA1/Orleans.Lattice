using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>A claim beyond the end of the log goes down, the one exception to the rule that coverage never falls (issue #7037).</summary>
public sealed partial class LeafSnapshotStorageGrainTests
{
    [Test]
    public async Task A_lowered_snapshot_keeps_its_rows_and_takes_the_next_true_claim()
    {
        var store = CreateCleanupStore();
        await store.Grain.SaveAsync(BlobClaiming([300, 300]), CancellationToken.None);

        await store.Grain.LowerClaimsAsync([-1, -1], CancellationToken.None);

        var lowered = await store.Grain.LoadAsync(CancellationToken.None);
        Assert.That(lowered, Is.Not.Null, "its rows can be in no log");
        Assert.Multiple(() =>
        {
            Assert.That(lowered!.SnapshotOffsetsByPartition, Is.EqualTo(new long[] { -1, -1 }));
            Assert.That(lowered.ScalarOffsetOrSentinel(), Is.EqualTo(-1));
            Assert.That(lowered.GetRowCount(), Is.EqualTo(1));
        });

        Assert.That(await store.Grain.SaveAsync(BlobClaiming([5, 7]), CancellationToken.None), Is.EqualTo(LeafSnapshotSaveOutcome.Kept));
        var next = await store.Grain.LoadAsync(CancellationToken.None);
        Assert.That(next!.SnapshotOffsetsByPartition, Is.EqualTo(new long[] { 5, 7 }));
        Assert.That(next.ClaimsWereLowered, Is.False);
    }

    /// <summary>The next capture claims less in one partition, so the store joins the two.</summary>
    [Test]
    public async Task The_mark_of_a_lowered_snapshot_does_not_outlive_a_join()
    {
        var store = CreateCleanupStore();
        await store.Grain.SaveAsync(BlobClaiming([300, 9]), CancellationToken.None);
        await store.Grain.LowerClaimsAsync([-1, 9], CancellationToken.None);
        Assert.That(store.State.State.ClaimsWereLowered, Is.True, "precondition: the snapshot is marked");

        await store.Grain.SaveAsync(BlobClaiming([5, 7]), CancellationToken.None);

        Assert.That(store.State.State.SnapshotOffsetsByPartition, Is.EqualTo(new long[] { 5, 9 }), "precondition: the two were joined");
        Assert.That(store.State.State.ClaimsWereLowered, Is.False);
    }

    /// <summary>
    /// Builds before issue #2725 stored snapshots without a claim, and left them behind when their leaf was cleared. A repeated
    /// bulk append uses the ids of its leaves again.
    /// </summary>
    [Test]
    public async Task A_leaf_that_gets_the_id_of_a_cleared_one_sees_none_of_its_rows([Values] bool wasLowered)
    {
        var store = CreateCleanupStore();
        if (wasLowered)
        {
            await store.Grain.SaveAsync(BlobClaiming([300, 300]), CancellationToken.None);
            await store.Grain.LowerClaimsAsync([-1, -1], CancellationToken.None);
            await store.Grain.ClearAsync(CancellationToken.None);
            Assert.That(store.State.State.ClaimsWereLowered, Is.False);
        }
        else
        {
            store.State.State = BlobClaiming([-1, -1]);
            store.State.RecordExistsValue = true;
        }

        Assert.That(await store.Grain.LoadAsync(CancellationToken.None), Is.Null);

        await store.Grain.SaveAsync(BlobClaiming([2, 2], "new"), CancellationToken.None);
        var keys = new List<string>();
        foreach (var row in (await store.Grain.LoadAsync(CancellationToken.None))!.EnumerateRows())
            keys.Add(row.Key);
        Assert.That(keys, Is.EqualTo(new[] { "new" }));
    }

    [Test]
    public async Task Only_claims_above_their_ceiling_go_down_and_nothing_is_written_without_one()
    {
        var store = CreateCleanupStore();
        await store.Grain.SaveAsync(BlobClaiming([300, 7]), CancellationToken.None);
        var writes = 0;
        store.State.OnWriteState = _ => writes++;

        await store.Grain.LowerClaimsAsync([300, long.MaxValue], CancellationToken.None);
        Assert.That(writes, Is.Zero);

        await store.Grain.LowerClaimsAsync([4], CancellationToken.None);
        Assert.That(writes, Is.EqualTo(1));
        Assert.That((await store.Grain.LoadAsync(CancellationToken.None))!.SnapshotOffsetsByPartition, Is.EqualTo(new long[] { 4, 7 }));
    }

    private static LeafSnapshotBlob BlobClaiming(long[] offsets, string key = "k") => new()
    {
        SnapshotOffset = offsets[0],
        SnapshotOffsetsByPartition = offsets,
        EncodedRows = LeafSnapshotCodec.Encode([new LeafSnapshotRow(key, LwwValue<byte[]>.Create([1], new HybridLogicalClock { WallClockTicks = 1 }))]),
    };
}
