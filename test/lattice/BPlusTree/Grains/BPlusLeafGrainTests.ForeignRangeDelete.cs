using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The leaf of a shard that a split is filling opens again and finds a range delete of the old shard
/// in the log they share. It removes the row that was copied here, and a later copy of the key must
/// still be taken by its stamp (issue #7032).
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static LwwValue<byte[]> CopiedRow(byte[] value, long stamp) =>
        LwwValue<byte[]>.Create(value, new HybridLogicalClock { WallClockTicks = stamp });

    /// <summary>A leaf of shard 1 with a copied row stamped 100 in its stored snapshot.</summary>
    private static async Task<DeferredWorkLeaf> FilledBySplitAsync(string key, byte[] value, LatticeMergeMode? mode = null)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, MergeMode = mode };
        leaf.EditRow(row => row.ShardIndex = 1);
        leaf.Registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(TxStatus.InFlight);
        await leaf.ActivateAsync();
        await leaf.Grain.MergeManyAsync(new() { [key] = CopiedRow(value, 100) }, isCrossShardMigration: true);
        await leaf.Grain.CaptureSnapshotAsync();
        return leaf;
    }

    private static void Log(DeferredWorkLeaf leaf, int partition, LatticeMutation record) =>
        leaf.Wal[partition].GrowTo(Math.Max(1, leaf.Wal[partition].NewestOffset + 1), _ => record);

    [Test]
    public async Task Copy_that_follows_a_replayed_range_delete_is_taken_by_its_stamp_if_another_shard_deleted(
        [Values] bool ownDelete, [Values(150, 300)] long copyStamp, [Values(0, 1)] int partition, [Values] bool readLast, [Values] bool predicated)
    {
        var key = DeferredWorkKey(1);
        var leaf = await FilledBySplitAsync(key, DeferredWorkValue("first"));
        Log(leaf, partition, BuildDeleteRange(key, key + "\0", hlcPhysical: 200, treeId: MaterialiserTreeId) with
        {
            ShardIndex = ownDelete ? 1 : 0,
            MatchedKeys = predicated ? [key] : null,
        });
        // The partition with more to read is read last, and applies its range deletes at once.
        var longer = readLast ? partition : 1 - partition;
        for (var i = 0; i < 10; i++)
            Log(leaf, longer, BuildCommittedSet(DeferredWorkKey(longer, 9), DeferredWorkValue("filler"), hlcPhysical: 190) with { ShardIndex = 1 });
        leaf.Crash();
        await leaf.ActivateAsync();
        Assert.That((await leaf.Grain.GetRawEntryAsync(key))?.IsTombstone, Is.True, "precondition: the opening applied the delete");

        await leaf.Grain.MergeManyAsync(new() { [key] = CopiedRow(DeferredWorkValue("second"), copyStamp) }, isCrossShardMigration: true);

        var expected = !ownDelete && copyStamp > 200 ? DeferredWorkValue("second") : null;
        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(expected));
        await leaf.RestartAsync(cleanly: true);
        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(expected), "after another opening");
    }

    [Test]
    public async Task Row_the_shard_wrote_itself_stays_its_own_under_another_shards_range_delete()
    {
        var key = DeferredWorkKey(1);
        var leaf = await FilledBySplitAsync(DeferredWorkKey(1, 1), DeferredWorkValue("copied"));
        Log(leaf, 1, BuildCommittedSet(key, DeferredWorkValue("own"), hlcPhysical: 100) with { ShardIndex = 1 });
        Log(leaf, 0, BuildDeleteRange(key, key + "\0", hlcPhysical: 200, treeId: MaterialiserTreeId));
        leaf.Crash();
        await leaf.ActivateAsync();
        Assert.That((await leaf.Grain.GetRawEntryAsync(key))?.IsTombstone, Is.True, "precondition: the opening applied the delete");

        await leaf.Grain.MergeManyAsync(new() { [key] = CopiedRow(DeferredWorkValue("copy"), 300) }, isCrossShardMigration: true);

        Assert.That(await leaf.Grain.GetAsync(key), Is.Null);
    }

    /// <summary>A batch prepared below the delete's stamp stays deleted, whichever of the two is applied first.</summary>
    [Test]
    public async Task Batch_older_than_another_shards_range_delete_does_not_come_back(
        [Values(0, 1)] int partition, [Values] bool readLast, [Values] bool originalStamp)
    {
        var (key, saga) = (DeferredWorkKey(1), Guid.NewGuid());
        var leaf = await FilledBySplitAsync(key, DeferredWorkValue("first"));
        Log(leaf, 1, BuildPreparedSet(saga, key, DeferredWorkValue("batch"), hlcPhysical: 150) with { ShardIndex = 1, PrepareStampOriginal = originalStamp });
        Log(leaf, 0, BuildTerminal(saga, committed: true) with { ShardIndex = 1 });
        Log(leaf, partition, BuildDeleteRange(key, key + "\0", hlcPhysical: 200, treeId: MaterialiserTreeId));
        var longer = readLast ? partition : 1 - partition;
        for (var i = 0; i < 10; i++)
            Log(leaf, longer, BuildCommittedSet(DeferredWorkKey(longer, 9), DeferredWorkValue("filler"), hlcPhysical: 190) with { ShardIndex = 1 });
        leaf.Crash();
        await leaf.ActivateAsync();

        Assert.That(await leaf.Grain.GetAsync(key), Is.Null);
        await leaf.RestartAsync(cleanly: true);
        Assert.That(await leaf.Grain.GetAsync(key), Is.Null, "after another opening");
    }

    [Test]
    public async Task Counter_copied_again_after_another_shards_range_delete_has_only_the_new_amount([Values(0, 1)] int partition)
    {
        var key = DeferredWorkKey(1);
        var leaf = await FilledBySplitAsync(key, GCounterState(("A", 3)), LatticeMergeMode.GCounter);
        Log(leaf, partition, BuildDeleteRange(key, key + "\0", hlcPhysical: 200, treeId: MaterialiserTreeId));
        leaf.Crash();
        await leaf.ActivateAsync();
        Assert.That((await leaf.Grain.GetRawEntryAsync(key))?.IsTombstone, Is.True, "precondition: the opening applied the delete");

        await leaf.Grain.MergeManyAsync(new() { [key] = CopiedRow(GCounterState(("B", 5)), 300) }, isCrossShardMigration: true);

        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(GCounterState(("B", 5))));
    }
}
