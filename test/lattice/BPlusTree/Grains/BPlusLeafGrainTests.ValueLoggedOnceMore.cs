using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A batch writes a plain value to a key that does not exist yet, in a tree declared for counters. Only a silo of v10.6.0 takes such a batch. Its shard moves while it is open, and the
    /// new leaf finds the prepare in the log before its own birth. When the batch ends, the leaf logs the value once more, as a later opening may start behind the prepare. One that reads
    /// both must not take the second record for a change that was made on the value, or both are gone.
    /// </summary>
    [Test]
    public Task A_batchs_plain_value_in_a_counter_tree_is_there_after_an_opening_although_it_was_logged_once_more(
        [Values("snapshot, opening", "snapshot", "none")] string beforeTheEnd, [Values] bool isChangedAfter, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        var prepare = BuildPreparedSet(batch, it.Key, GCounterState(("v", 4))) with { Timestamp = at, PrepareStampOriginal = true };
        Log(it.Leaf, 1, prepare with { ShardIndex = 1 });
        it.Leaf.EditRow(row => row.LogEndsAtBirth = [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset)]);
        // The move passes it on as well.
        Log(it.Leaf, 1, prepare with { ShardIndex = 0, IsMigrated = true });
        Open();
        await it.Leaf.ActivateAsync();
        await it.Leaf.Grain.MarkSagaShadowAsync(batch, [it.Key]);
        if (beforeTheEnd.StartsWith("snapshot", StringComparison.Ordinal))
            await StoreSnapshotAsync(it);
        if (beforeTheEnd.EndsWith("opening", StringComparison.Ordinal))
        {
            Open();
            await it.Leaf.ActivateAsync();
        }

        var logged = it.Leaf.Wal[1].NewestOffset;
        await it.CommitAsync(batch);
        if (beforeTheEnd != "none")
            Assert.That(it.Leaf.Wal[1].NewestOffset, Is.GreaterThan(logged), "precondition: the value was logged once more");
        if (isChangedAfter)
            await it.WriteAsync(it.Key, 32);

        var expected = isChangedAfter ? 36 : 4;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        await it.PadAsync();
        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(expected), "a backup of the whole log");
        for (var opening = 1; opening <= 3; opening++)
            Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected), $"{how}, opening {opening}");

        void Open()
        {
            it.Leaf.Crash();
            it.Leaf.Map = ShardMap.CreateDefault(1, 1);
        }
    });
}
