using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The leaf of a shard that a split is filling opens again and finds a range delete of the old shard
/// in the log they share. The row that was copied here is this shard's, so it stays until the old
/// shard sends its tombstone (issue #7052), and a later copy of the key is taken by its stamp (issue #7032).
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
        Assert.That((await leaf.Grain.GetRawEntryAsync(key))?.IsTombstone, Is.EqualTo(ownDelete), "only this shard's delete is applied");
        if (!ownDelete)
            await leaf.Grain.MergeManyAsync(new() { [key] = LwwValue<byte[]>.Tombstone(new() { WallClockTicks = 200 }) }, isCrossShardMigration: true);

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

        await leaf.Grain.MergeManyAsync(new() { [key] = CopiedRow(DeferredWorkValue("copy"), 300) }, isCrossShardMigration: true);

        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue("own")));
    }

    /// <summary>A batch this shard logged stays under another shard's delete, until that shard sends its tombstone.</summary>
    [Test]
    public async Task Batch_older_than_another_shards_range_delete_stays_until_that_shard_sends_its_tombstone(
        [Values(0, 1)] int partition, [Values] bool readLast)
    {
        var (key, saga) = (DeferredWorkKey(1), Guid.NewGuid());
        var leaf = await FilledBySplitAsync(key, DeferredWorkValue("first"));
        Log(leaf, 1, BuildPreparedSet(saga, key, DeferredWorkValue("batch"), hlcPhysical: 150) with { ShardIndex = 1, PrepareStampOriginal = true, IsMigrated = true });
        Log(leaf, 0, BuildTerminal(saga, committed: true) with { ShardIndex = 1 });
        Log(leaf, partition, BuildDeleteRange(key, key + "\0", hlcPhysical: 200, treeId: MaterialiserTreeId));
        var longer = readLast ? partition : 1 - partition;
        for (var i = 0; i < 10; i++)
            Log(leaf, longer, BuildCommittedSet(DeferredWorkKey(longer, 9), DeferredWorkValue("filler"), hlcPhysical: 190) with { ShardIndex = 1 });
        leaf.Crash();
        await leaf.ActivateAsync();

        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue("batch")));
        await leaf.Grain.MergeManyAsync(new() { [key] = LwwValue<byte[]>.Tombstone(new() { WallClockTicks = 200 }) }, isCrossShardMigration: true);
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

    /// <summary>
    /// A split makes both shards log the same prepare, and the old shard's leaf reads both records.
    /// The other one says that the prepare was copied, which it was not here, so a delete that came
    /// after it still removes what it brought (issue #7006).
    /// </summary>
    [Test]
    public async Task What_a_delete_removed_stays_removed_when_the_log_also_holds_the_prepare_another_shard_got(
        [Values("own, other, delete", "own, delete, other", "other, own, delete")] string order,
        [Values("range", "predicated range", "one key")] string kind,
        [Values(0, 1)] int partition, [Values] bool readLast, [Values] bool firstIsInTheSnapshot, [Values] bool writtenAfter)
    {
        var (key, saga) = (DeferredWorkKey(1), Guid.NewGuid());
        var leaf = new DeferredWorkLeaf { WritesLog = true, RoutedTo = 0 };
        leaf.EditRow(row => row.ShardIndex = 0);
        leaf.Registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(TxStatus.InFlight);
        await leaf.ActivateAsync();
        var own = BuildPreparedSet(saga, key, DeferredWorkValue("batch"), hlcPhysical: 150) with { ShardIndex = 0, PrepareStampOriginal = true };
        foreach (var record in order.Split(", "))
        {
            switch (record)
            {
                case "own":
                    Log(leaf, 1, own);
                    break;
                case "other":
                    Log(leaf, 1, own with { ShardIndex = 1, IsMigrated = true });
                    break;
                case "delete" when kind == "one key":
                    Log(leaf, 1, BuildCommittedSet(key, [], hlcPhysical: 200) with
                    {
                        Kind = MutationKind.Delete, Value = null, IsTombstone = true, ShardIndex = 0, DeleteScope = DeleteScope.NoneOpen,
                    });
                    break;
                case "delete":
                    Log(leaf, partition, BuildDeleteRange(key, key + "\0", hlcPhysical: 200, treeId: MaterialiserTreeId) with
                    {
                        ShardIndex = 0,
                        DeleteScope = DeleteScope.NoneOpen,
                        MatchedKeys = kind == "range" ? null : [key],
                    });
                    break;
            }

            if (firstIsInTheSnapshot && order.StartsWith(record))
            {
                await leaf.RestartAsync(cleanly: false);
                await leaf.Grain.CaptureSnapshotAsync();
                Assert.That(leaf.Stored, Is.Not.Null, "precondition: a snapshot holds the first record");
            }
        }

        if (writtenAfter)
            Log(leaf, 1, BuildCommittedSet(key, DeferredWorkValue("later"), hlcPhysical: 300) with { ShardIndex = 0 });
        Log(leaf, 0, BuildTerminal(saga, committed: true) with { ShardIndex = 0 });
        var longer = readLast ? partition : 1 - partition;
        for (var i = 0; i < 10; i++)
            Log(leaf, longer, BuildCommittedSet(DeferredWorkKey(longer, 9), DeferredWorkValue("filler"), hlcPhysical: 190) with { ShardIndex = 0 });
        leaf.Crash();
        await leaf.ActivateAsync();

        var expected = writtenAfter ? DeferredWorkValue("later") : null;
        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(expected));
        await leaf.RestartAsync(cleanly: true);
        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(expected), "after another opening");
    }

    /// <summary>
    /// The new shard's leaf reads both records as well. Its own says that the prepare was copied, so
    /// the row stays a copy, and the old shard's newer value is still taken (issue #7032).
    /// </summary>
    [Test]
    public async Task Value_of_a_copied_prepare_stays_a_copy_when_the_log_also_holds_the_old_shards_prepare(
        [Values] bool ownFirst, [Values] bool isTombstone)
    {
        var (key, saga) = (DeferredWorkKey(1), Guid.NewGuid());
        var leaf = await FilledBySplitAsync(key, DeferredWorkValue("first"));
        leaf.RoutedTo = 1;
        var old = BuildPreparedSet(saga, key, DeferredWorkValue("batch"), hlcPhysical: 150, isTombstone: isTombstone) with { ShardIndex = 0, PrepareStampOriginal = true };
        if (isTombstone)
            old = old with { Kind = MutationKind.Delete };
        var own = old with { ShardIndex = 1, IsMigrated = true };
        foreach (var record in ownFirst ? [own, old] : new[] { old, own })
            Log(leaf, 1, record);
        Log(leaf, 0, BuildTerminal(saga, committed: true) with { ShardIndex = 1 });
        leaf.Crash();
        await leaf.ActivateAsync();
        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(isTombstone ? null : DeferredWorkValue("batch")), "precondition: the batch was applied");

        await leaf.Grain.MergeManyAsync(new() { [key] = CopiedRow(DeferredWorkValue("second"), 300) }, isCrossShardMigration: true);

        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue("second")));
    }
}
