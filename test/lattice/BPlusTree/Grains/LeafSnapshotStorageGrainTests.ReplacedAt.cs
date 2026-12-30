using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>The true stamp of a delete that a leaf had to put above its row, in stored snapshots (issue #7131).</summary>
public sealed partial class LeafSnapshotStorageGrainTests
{
    /// <summary>
    /// Two snapshots are joined, and the key was deleted once more between them. The older one's entry must not be taken for the newer delete: it names the
    /// stamp it belongs to.
    /// </summary>
    [TestCase(true, false, 3)]
    [TestCase(false, true, 5)]
    [TestCase(true, true, 5)]
    [TestCase(false, false, null)]
    public async Task SaveAsync_keeps_each_true_stamp_with_the_noted_one_of_two_joined_snapshots(bool isOlderNoted, bool isNewerNoted, int? kept)
    {
        var store = CreateCleanupStore();
        await store.Grain.SaveAsync(Blob([5, 9], 3, isOlderNoted), CancellationToken.None);

        await store.Grain.SaveAsync(Blob([7, 3], 5, isNewerNoted), CancellationToken.None);

        var joined = await store.Grain.LoadAsync(CancellationToken.None);
        Assert.That(joined!.SnapshotOffsetsByPartition, Is.EqualTo(new long[] { 7, 9 }), "precondition: the two were joined");
        Assert.That(joined.ReplacedAt?["k"], Is.EqualTo(kept is { } noted ? new[] { At(noted), At(noted - 1) } : null));

        static HybridLogicalClock At(int ticks) => new() { WallClockTicks = ticks };
        static LeafSnapshotBlob Blob(long[] offsets, int deletedAt, bool isNoted) => new()
        {
            SnapshotOffset = offsets[0],
            SnapshotOffsetsByPartition = offsets,
            EncodedRows = LeafSnapshotCodec.Encode([new LeafSnapshotRow("k", LwwValue<byte[]>.Tombstone(At(deletedAt)))]),
            ReplacedAt = isNoted ? new() { ["k"] = [At(deletedAt), At(deletedAt - 1)] } : null,
        };
    }
}
