using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A batch over several shards has one end in the log of each, and a leaf reads all of them. Only the one of its own shard stands
/// where the leaf heard of it, among the ends of the other batches.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>Another shard's copy of the end. An odd shard's stands in the partition that the leaf's key is in, an even one's beside the leaf's own.</summary>
    private static void LogEndOfOtherShard(DeletedBatchLeaf it, Guid batch, int shard = 1)
    {
        var wal = it.Leaf.Wal[shard % 2];
        wal.GrowTo(Math.Max(1, wal.NewestOffset + 1), _ => BuildTerminal(batch, committed: true) with { Key = $"{shard}", ShardIndex = shard });
    }

    private static async Task StageWholeCounterAsync(DeletedBatchLeaf it, Guid batch, int amount)
    {
        var shape = CrdtShape.ForGCounter();
        var state = shape.CreateEmpty();
        shape.MergeDelta(state, shape.DeserializeDelta(GCounterDeltaBytes($"r{amount}", amount)));
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
        await PrepareAsync(it.Leaf.Grain, batch, shape.SerializeState(state), it.Key);
    }

    [Test]
    public async Task A_batch_over_two_shards_keeps_its_place_among_the_others_when_the_leaf_opens(
        [Values("a plain value", "a delete")] string second, [Values] bool firstIsOverBothToo, [Values] bool othersEndIsLoggedFirst, [Values(0, 70)] int batchesAfter, [Values(0, 1)] int readLast,
        [Values("opens from the log", "opens from a snapshot that claims less", "opens from a snapshot that claims its own shard's ends", "is rebuilt", "online snapshot", "is folded")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        var (adds, replaces, last) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid());
        await StageOnAsync(it.Leaf.Grain, adds, 2, it.Key);
        await EndAsync(adds, firstIsOverBothToo);
        if (second == "a delete")
            await StageDeleteAsync(it, replaces, it.Key);
        else
            await StageWholeCounterAsync(it, replaces, 4);
        await EndAsync(replaces, true);
        await StageOnAsync(it.Leaf.Grain, last, 8, it.Key);
        await EndAsync(last, false);
        await it.GoOnAsync(batchesAfter);
        await it.PadAsync();
        var expected = second == "a delete" ? 8 : 12;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");

        if (how == "is rebuilt")
        {
            await RebuildAsync(it);
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected));
            return;
        }

        if (how == "is folded")
        {
            Assert.That(await FoldFromStartAsync(it, lastPartitionFirst: true), Is.EqualTo(expected));
            return;
        }

        if (how.EndsWith("ends"))
        {
            await StoreSnapshotAsync(it);
            it.Leaf.Stored!.SnapshotOffsetsByPartition = [it.Leaf.Wal[0].NewestOffset, -1];
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected));
            return;
        }

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected));

        async Task EndAsync(Guid batch, bool isOverBoth)
        {
            if (isOverBoth && othersEndIsLoggedFirst)
                LogEndOfOtherShard(it, batch);
            await it.CommitAsync(batch);
            if (isOverBoth && !othersEndIsLoggedFirst)
                LogEndOfOtherShard(it, batch);
        }
    }

    /// <summary>
    /// The log of this shard's ends is trimmed past the first batch's, and the key's own is not yet. Then only the other shard's copy of that end is
    /// left, and says by its time alone whether the plain value came before it.
    /// </summary>
    [Test]
    public async Task A_change_goes_by_the_time_of_its_end_if_only_another_shards_copy_of_that_is_left(
        [Values("the value is prepared after the first end", "the value is prepared before the first end", "the change ends last", "the change is made on the value")] string story,
        [Values] bool replacesOverBothToo, [Values(0, 70)] int batchesAfter, [Values(0, 1)] int readLast, [Values("is rebuilt", "is folded")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        var (adds, replaces, last) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid());
        var trimmed = 0L;
        switch (story)
        {
            case "the value is prepared after the first end":
                await StageOnAsync(it.Leaf.Grain, adds, 2, it.Key);
                await EndAsync(adds, true);
                await StageWholeCounterAsync(it, replaces, 4);
                await EndAsync(replaces, replacesOverBothToo);
                break;
            case "the value is prepared before the first end":
                await StageOnAsync(it.Leaf.Grain, adds, 2, it.Key);
                await StageWholeCounterAsync(it, replaces, 4);
                await EndAsync(adds, true);
                await EndAsync(replaces, replacesOverBothToo);
                break;
            case "the change ends last":
                await StageOnAsync(it.Leaf.Grain, adds, 2, it.Key);
                await StageWholeCounterAsync(it, replaces, 4);
                await EndAsync(replaces, replacesOverBothToo);
                await EndAsync(adds, true);
                break;
            default:
                await StageWholeCounterAsync(it, replaces, 4);
                await EndAsync(replaces, replacesOverBothToo);
                await StageOnAsync(it.Leaf.Grain, adds, 2, it.Key);
                await EndAsync(adds, true);
                break;
        }

        await StageOnAsync(it.Leaf.Grain, last, 8, it.Key);
        await EndAsync(last, false);
        await it.GoOnAsync(batchesAfter);
        await it.PadAsync();
        var expected = story.StartsWith("the value") ? 12 : 14;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");

        // Only the first batch's end is gone, or all up to it.
        if (story.StartsWith("the value"))
            it.Leaf.Wal[0].TrimThrough(trimmed);
        else
            it.Leaf.Wal[0].Rewrite(record => record.TransactionId == adds ? BuildTerminal(Guid.NewGuid(), committed: false) : record);
        it.Leaf.Registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(Task.FromResult(TxStatus.InFlight));
        if (how == "is folded")
        {
            Assert.That(await FoldFromStartAsync(it), Is.EqualTo(expected));
            return;
        }

        await RebuildAsync(it);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected));

        async Task EndAsync(Guid batch, bool isOverBoth)
        {
            var at = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
            it.Decide(batch);
            it.Leaf.Wal[0].GrowTo(Math.Max(1, it.Leaf.Wal[0].NewestOffset + 1), _ => BuildTerminal(batch, committed: true) with { Timestamp = at });
            if (batch == adds)
                trimmed = it.Leaf.Wal[0].NewestOffset;
            if (isOverBoth)
                it.Leaf.Wal[1].GrowTo(Math.Max(1, it.Leaf.Wal[1].NewestOffset + 1), _ => BuildTerminal(batch, committed: true) with { Key = "1", ShardIndex = 1, Timestamp = at });
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
        }
    }

    /// <summary>
    /// Shards that share a partition put their ends of a batch next to each other. An opening that is cut off again and again keeps what it
    /// holds back in the leaf's row, which has little room, so the copies must not stay there once the own end has been read.
    /// </summary>
    [Test]
    public async Task An_opening_does_not_hold_the_ends_back_that_other_shards_log_beside_its_own([Values(0, 1)] int readLast, [Values(0, 25)] int cutAfter)
    {
        const int Batches = 300, Room = 100;
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true, Cap = Room };
        await it.OpenAsync();
        for (var i = 0; i < Batches; i++)
        {
            var batch = Guid.NewGuid();
            await StageOnAsync(it.Leaf.Grain, batch, 1, it.Key);
            LogEndOfOtherShard(it, batch, 2);
            LogEndOfOtherShard(it, batch, 4);
            await it.CommitAsync(batch);
            LogEndOfOtherShard(it, batch, 6);
        }

        if (readLast == 1)
            await it.GoOnAsync(5 * Batches);
        it.Leaf.Crash();
        var (reads, most, attempts) = (0, 0, 0);
        foreach (var wal in it.Leaf.Wal)
        {
            wal.MaxRecordsPerSlice = 10;
            wal.OnRead = () =>
            {
                most = Math.Max(most, it.Leaf.State.State.UnresolvedReplayWork?.Count(static work => work.Mutation is { Kind: MutationKind.TxCommit, ShardIndex: not 0 }) ?? 0);
                return cutAfter > 0 && ++reads % cutAfter == 0 ? throw new OperationCanceledException("cut short") : Task.CompletedTask;
            };
        }

        for (var isOpen = false; !isOpen; attempts++)
        {
            Assert.That(attempts, Is.LessThan(50), "the opening gets no further");
            try
            {
                await it.Leaf.ActivateAsync();
                isOpen = true;
            }
            catch (OperationCanceledException)
            {
                it.Leaf.Crash();
            }
        }

        Assert.Multiple(async () =>
        {
            Assert.That(most, Is.LessThanOrEqualTo(3), "ends of other shards held back at a time");
            Assert.That(attempts, Is.LessThanOrEqualTo(readLast == 0 ? 10 : 25));
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(1));
        });
    }

    /// <summary>
    /// The coordinator stops once the batch is decided, or once it has logged the other shard's end. The leaf opens and takes the change in,
    /// something replaces it, and then this shard's end is logged.
    /// </summary>
    [Test]
    public async Task A_change_that_was_taken_in_before_this_shards_end_was_logged_is_not_added_again_when_that_comes(
        [Values("a batch's value", "a write", "a delete", "a batch's delete")] string replaced, [Values("another shard's end", "the registry")] string by, [Values(0, 1)] int readLast, [Values] bool registryForgets, [Values("opens from the log", "is rebuilt", "online snapshot")] string how)
    {
        if (replaced == "a batch's value" && how != "online snapshot")
            Assert.Ignore("issue #7191");
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        var (late, replaces) = (Guid.NewGuid(), Guid.NewGuid());
        await StageOnAsync(it.Leaf.Grain, late, 2, it.Key);
        it.Decide(late);
        if (by.EndsWith("end"))
            LogEndOfOtherShard(it, late);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(2), "precondition: the opening takes it in");

        switch (replaced)
        {
            case "a batch's value":
                await StageWholeCounterAsync(it, replaces, 4);
                await it.CommitAsync(replaces);
                break;
            case "a batch's delete":
                await StageDeleteAsync(it, replaces, it.Key);
                await it.CommitAsync(replaces);
                break;
            case "a write":
                var shape = CrdtShape.ForGCounter();
                var state = shape.CreateEmpty();
                shape.MergeDelta(state, shape.DeserializeDelta(GCounterDeltaBytes("r4", 4)));
                await it.Leaf.Grain.SetAsync(it.Key, shape.SerializeState(state));
                break;
            default:
                await it.Leaf.Grain.DeleteAsync(it.Key);
                break;
        }

        int? expected = replaced.EndsWith("delete") ? null : 4;
        LeafBaselineFreeze? frozen = null;
        if (how == "online snapshot")
        {
            it.Leaf.Map = ShardMap.CreateDefault(1, 1);
            it.Leaf.Factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(Arg.Any<string>()).Returns(_ => Task.FromResult<ShardMap?>(it.Leaf.Map));
            frozen = await it.Leaf.Grain.FreezeProjectionAsync(CancellationToken.None);
        }

        await it.CommitAsync(late);
        await it.PadAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        if (registryForgets)
            it.Leaf.Registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(Task.FromResult(TxStatus.InFlight));
        if (frozen is not null)
        {
            var rows = await it.Leaf.Grain.FoldTailOntoFrozenAsync(frozen, [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset + 1)], CancellationToken.None);
            var row = rows.FirstOrDefault(row => row.Key == it.Key).Value;
            Assert.That(row is { IsTombstone: false, Value: { } value } ? it.Decode(value) : (int?)null, Is.EqualTo(expected));
            return;
        }

        if (how == "is rebuilt")
            await RebuildAsync(it);
        Assert.That(how == "is rebuilt" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected));
    }
}
