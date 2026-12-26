using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Two snapshots of one leaf that each cover a log partition further than the other are merged. Of a counter that
/// differs, the newer one need not hold more (issue #7081): a leaf that opened again can give a fuller counter an
/// older stamp. The merged snapshot would claim what the chosen one lacks.
/// </summary>
public sealed partial class LeafSnapshotStorageGrainTests
{
    private static LeafSnapshotRow CounterRow(string key, byte[] value, long wallClockTicks) =>
        CompactionLiveRow(key, value, wallClockTicks) with { MergeMode = LatticeMergeMode.GCounter };

    [Test]
    public async Task SaveAsync_declines_a_regressing_capture_in_which_a_counter_differs([Values(100L, 200L, 300L)] long offeredAt)
    {
        var (grain, state) = CreateGrain();
        var stored = CompactionBlob(100L, 50L, CounterRow("k", [1], 200L));
        await grain.SaveAsync(stored, CancellationToken.None);

        var outcome = await grain.SaveAsync(CompactionBlob(200L, 40L, CounterRow("k", [1, 2], offeredAt)), CancellationToken.None);

        Assert.That(outcome, Is.EqualTo(LeafSnapshotSaveOutcome.Declined));
        Assert.That(state.State, Is.SameAs(stored), "the log is read again from where this one ends");
    }

    [Test]
    public async Task SaveAsync_still_merges_a_regressing_capture_in_which_the_counters_are_the_same()
    {
        var (grain, state) = CreateGrain();
        await grain.SaveAsync(CompactionBlob(100L, 50L, CounterRow("k", [1], 200L), CompactionLiveRow("plain", [1], 200L)), CancellationToken.None);

        var outcome = await grain.SaveAsync(CompactionBlob(200L, 40L, CounterRow("k", [1], 300L), CompactionLiveRow("plain", [2], 300L)), CancellationToken.None);

        Assert.That(outcome, Is.EqualTo(LeafSnapshotSaveOutcome.Kept));
        Assert.That(state.State.SnapshotOffsetsByPartition, Is.EqualTo(new long[] { 200L, 50L }));
    }

    /// <summary>Were it a new time, the leaf would take every change logged until now for one it may have deleted.</summary>
    [Test]
    public async Task Merged_capture_knows_the_deletes_from_the_newer_of_the_two_stamps_on([Values] bool storedIsNewer)
    {
        var (grain, state) = CreateGrain();
        HybridLogicalClock older = new() { WallClockTicks = 300 }, newer = new() { WallClockTicks = 300, Counter = 2 };
        var (stored, offered) = (CompactionBlob(100L, 50L, CompactionLiveRow("k", [1], 200L)), CompactionBlob(200L, 40L, CompactionLiveRow("k", [1], 200L)));
        (stored.DeletesUnknownUpTo, offered.DeletesUnknownUpTo) = storedIsNewer ? (newer, older) : (older, newer);
        await grain.SaveAsync(stored, CancellationToken.None);

        await grain.SaveAsync(offered, CancellationToken.None);

        Assert.That(state.State.DeletesUnknownUpTo, Is.EqualTo(newer));
    }
}
