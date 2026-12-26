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
        Assert.That((await store.Grain.LoadAsync(CancellationToken.None))!.SnapshotOffsetsByPartition, Is.EqualTo(new long[] { 5, 7 }));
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

    private static LeafSnapshotBlob BlobClaiming(long[] offsets) => new()
    {
        SnapshotOffset = offsets[0],
        SnapshotOffsetsByPartition = offsets,
        EncodedRows = LeafSnapshotCodec.Encode([new LeafSnapshotRow("k", LwwValue<byte[]>.Create([1], new HybridLogicalClock { WallClockTicks = 1 }))]),
    };
}
