using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A batch is open that deletes a counter or writes it as a plain value, and an older copy of the counter comes, as from a shard that splits. The row then holds both, and all
    /// of it is older than the batch's prepare. So it goes when the batch ends, whether the copy says what it stands on or comes from a silo of v10.6.0 (issue #7131).
    /// </summary>
    [Test]
    public async Task An_older_copy_does_not_lift_a_row_above_a_batch_that_is_open(
        [Values("a delete", "a plain value")] string with, [Values] bool saysWhatItStandsOn, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var began = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        await WriteByBatchAsync(it, LatticeMergeMode.GCounter, 2);
        var replaces = await ReplaceAsync(it, with);

        var copy = new LwwEntry(it.Key, LwwValue<byte[]>.Create(GCounterState(("copied", 128)), began), LatticeMergeMode.GCounter) { DeletedUpTo = saysWhatItStandsOn ? default(HybridLogicalClock) : null };
        await CopyBatch.SendAsync(copy, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(130), "while the batch is open");
        await it.CommitAsync(replaces);
        await it.PadAsync();

        int? want = with == "a delete" ? null : PlainAmount;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(want), "once it has ended");
        Assert.That(await FoldFromStartAsync(it), Is.EqualTo(want), "in a backup");
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(want));
    }
}
