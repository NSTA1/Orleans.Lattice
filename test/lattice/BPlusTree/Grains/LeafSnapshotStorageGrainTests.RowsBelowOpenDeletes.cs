using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>Which rows a stored snapshot says are older than an open batch's delete (issue #7162).</summary>
public sealed partial class LeafSnapshotStorageGrainTests
{
    /// <summary>A capture that claims less in one partition is joined with the stored snapshot. The note goes with the row that is kept.</summary>
    [TestCase(3, true, 5, false, ExpectedResult = false, Description = "the newer row has something later in it")]
    [TestCase(3, false, 5, true, ExpectedResult = true)]
    [TestCase(5, true, 3, false, ExpectedResult = true)]
    [TestCase(5, false, 3, true, ExpectedResult = false)]
    [TestCase(5, true, 5, false, ExpectedResult = true, Description = "the same row, and the batch has ended since")]
    [TestCase(5, false, 5, true, ExpectedResult = true)]
    [TestCase(5, true, 5, true, ExpectedResult = true)]
    [TestCase(5, false, 5, false, ExpectedResult = false)]
    public async Task<bool> SaveAsync_keeps_the_note_of_the_row_it_keeps_of_two_joined_snapshots(int stored, bool storedIsNoted, int incoming, bool incomingIsNoted)
    {
        var store = CreateCleanupStore();
        await store.Grain.SaveAsync(Blob([5, 9], stored, storedIsNoted), CancellationToken.None);

        await store.Grain.SaveAsync(Blob([7, 3], incoming, incomingIsNoted), CancellationToken.None);

        var joined = await store.Grain.LoadAsync(CancellationToken.None);
        Assert.That(joined!.SnapshotOffsetsByPartition, Is.EqualTo(new long[] { 7, 9 }), "precondition: the two were joined");
        return joined.RowsBelowOpenDeletes?.ContainsKey("k") == true;

        static HybridLogicalClock At(int ticks) => new() { WallClockTicks = ticks };
        static LeafSnapshotBlob Blob(long[] offsets, int row, bool isNoted) => new()
        {
            SnapshotOffset = offsets[0],
            SnapshotOffsetsByPartition = offsets,
            EncodedRows = LeafSnapshotCodec.Encode([new LeafSnapshotRow("k", LwwValue<byte[]>.Create([1], At(row)))]),
            RowsBelowOpenDeletes = isNoted ? new() { ["k"] = new(At(2), At(1)) } : null,
        };
    }
}
