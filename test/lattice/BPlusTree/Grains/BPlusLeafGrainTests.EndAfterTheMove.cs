using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A batch changes a counter and is decided, but its end is still on the way. The key is written or deleted, which removes the change, and then moves to a
/// new shard (this leaf). The end comes after that. The new shard knows of every batch that was open on the key when it came, and this is none of them.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task An_end_that_comes_after_the_move_adds_nothing_to_what_was_written_after_the_batch(
        [Values] bool isDeleted, [Values] bool wasOpen, [Values] bool isChangedHereFirst, [Values] bool comesTwice, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var at = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var batch = Guid.NewGuid();
        if (wasOpen)
        {
            using var stamps = LatticeOriginalPrepareStampContext.With(new() { [it.Key] = at });
            await it.Leaf.Grain.MarkSagaShadowAsync(batch, [it.Key]);
        }

        var row = isDeleted ? LwwValue<byte[]>.Tombstone(Later(at, 1)) : LwwValue<byte[]>.Create(await PlainAsync(LatticeMergeMode.GCounter, 8), Later(at, 1));
        await CopyFromOldShardAsync(it, row, isDeleted ? null : row.Timestamp);
        if (isChangedHereFirst)
            await it.WriteAsync(it.Key, 4);
        for (var end = 0; end < (comesTwice ? 2 : 1); end++)
            await EndAsync(it, batch, (GCounterState(("b", 3)), GCounterDeltaBytes("b", 3)), stamp: at);

        var sum = (isDeleted ? 0 : 8) + (isChangedHereFirst ? 4 : 0) + (wasOpen ? 3 : 0);
        int? expected = sum == 0 ? null : sum;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected));
    }

    /// <summary>A leaf that divided hands the end on for a batch that was open there. That counts, also if this leaf lacks the name, as after a division by v10.6.0.</summary>
    [Test]
    public async Task An_end_that_a_leaf_of_this_shard_hands_on_counts(
        [Values] bool isDeleted, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var at = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var batch = Guid.NewGuid();
        var row = isDeleted ? LwwValue<byte[]>.Tombstone(Later(at, 1)) : LwwValue<byte[]>.Create(await PlainAsync(LatticeMergeMode.GCounter, 8), Later(at, 1));
        await CopyFromOldShardAsync(it, row, isDeleted ? null : row.Timestamp);
        await WalForwardChain.ForwardAsync(Guid.NewGuid(), Guid.NewGuid(), () => EndAsync(it, batch, (GCounterState(("b", 3)), GCounterDeltaBytes("b", 3)), stamp: at));

        var expected = isDeleted ? 3 : 11;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected));
    }

    /// <summary>
    /// A peer's batch changes a counter, a batch of this cluster replaces that by a plain value, and a plain write replaces the value. An opening reads the
    /// end of the first batch after the write, so the write says that the batch had ended, although the row was no counter any more.
    /// </summary>
    [Test]
    public async Task A_write_over_a_batchs_value_says_that_what_the_value_had_replaced_is_over(
        [Values] bool isWrittenTwice, [Values(0, 1)] int readLast, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        var (peers, own) = (Guid.NewGuid(), Guid.NewGuid());
        await PassOnChangeOfPeerAsync(it, peers, HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), 2, isRoutedHere: true);
        await EndOfPeersBatchAsync(it, peers);
        using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
        {
            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
            await PrepareAsync(it.Leaf.Grain, own, await PlainAsync(LatticeMergeMode.GCounter, 8), it.Key);
        }

        await it.CommitAsync(own);
        for (var write = 0; write < (isWrittenTwice ? 2 : 1); write++)
            await it.Leaf.Grain.SetAsync(it.Key, await PlainAsync(LatticeMergeMode.GCounter, 16));

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(16), "the open leaf");
        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(16));
    }
}
