using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>The clock a stored snapshot names (issue #7060).</summary>
public sealed partial class LeafSnapshotStorageGrainTests
{
    /// <summary>A capture that claims less in one partition is joined with the stored snapshot, and so are their rows.</summary>
    [Test]
    public async Task SaveAsync_names_the_newer_clock_of_two_joined_snapshots_or_none(
        [Values(10, 30, null)] int? stored, [Values(20, null)] int? incoming)
    {
        var store = CreateCleanupStore();
        await store.Grain.SaveAsync(Blob([5, 9], stored), CancellationToken.None);

        await store.Grain.SaveAsync(Blob([7, 3], incoming), CancellationToken.None);

        var joined = await store.Grain.LoadAsync(CancellationToken.None);
        Assert.That(joined!.SnapshotOffsetsByPartition, Is.EqualTo(new long[] { 7, 9 }), "precondition: the two were joined");
        Assert.That(joined.LeafClock, Is.EqualTo(stored is { } a && incoming is { } b ? At(Math.Max(a, b)) : (HybridLogicalClock?)null));

        static HybridLogicalClock At(int ticks) => new() { WallClockTicks = ticks };
        static LeafSnapshotBlob Blob(long[] offsets, int? clock) => new()
        {
            SnapshotOffset = offsets[0],
            SnapshotOffsetsByPartition = offsets,
            EncodedRows = LeafSnapshotCodec.Encode([new LeafSnapshotRow("k", LwwValue<byte[]>.Create([1], At(1)))]),
            LeafClock = clock is { } ticks ? At(ticks) : null,
        };
    }
}