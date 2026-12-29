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
}
