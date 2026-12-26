using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Serialization;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A leaf whose rows are ahead of the log it reads: it reads its own log again, or it opens from a
/// snapshot that claims less than its rows hold. It then meets changes of a counter that a delete
/// has removed since, and changes that landed late and count (issue #7036). The value stays the same.
/// </summary>
public sealed partial class BPlusLeafGrainTests
{
    private static async Task<List<LatticeMutation>> LogOfAsync(DeletedBatchLeaf it, int partition)
    {
        var wal = it.Leaf.Wal[partition];
        return [.. (await wal.Coordinator.ReadSliceAsync(-1, wal.NewestOffset, 10_000)).Select(static entry => entry.Mutation)];
    }

    /// <summary>The running leaf stores its rows; it has read almost nothing of its log.</summary>
    private static async Task StoreSnapshotAsync(DeletedBatchLeaf it)
    {
        var projection = (ILeafProjection)it.Leaf.Grain;
        await projection.SetCheckpointOffsetAsync(Math.Max(0, await projection.GetCheckpointOffsetAsync()), CancellationToken.None);
        await it.Leaf.Grain.CaptureSnapshotAsync();
        Assert.That(it.Leaf.Stored, Is.Not.Null, "precondition: a snapshot is stored");
    }

    /// <summary>
    /// Written, deleted, written. The first change is older than what a leaf remembers of its recent
    /// deletes, and the delete stands in either log partition.
    /// </summary>
    private static async Task<DeletedBatchLeaf> RewrittenAfterDeleteAsync(LatticeMergeMode mode, bool range, int rangeIn, bool twice)
    {
        var it = new DeletedBatchLeaf(mode, range, rangeIn, 1) { Undeclared = true };
        await it.OpenAsync();
        using (LatticeHlcOverrideContext.With(new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.AddMinutes(-10).Ticks }))
            await it.WriteAsync(it.Key, 2);
        if (twice)
        {
            await it.DeleteAsync();
            await it.WriteAsync(it.Key, 5);
        }

        await it.DeleteAsync();
        await it.WriteAsync(it.Key, 7);
        await it.WriteAsync(it.Key, 1);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(8), "precondition: the open leaf");
        return it;
    }

    [Test]
    public async Task A_deleted_change_a_running_leaf_reads_again_stays_deleted(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool range, [Values(0, 1)] int rangeIn,
        [Values] bool twice, [Values("changes", "delete first", "changes first")] string reads)
    {
        var it = await RewrittenAfterDeleteAsync(mode, range, rangeIn, twice);
        int[] partitions = reads switch { "changes" => [1], "delete first" => [0, 1], _ => [1, 0] };
        foreach (var partition in partitions)
        {
            foreach (var mutation in await LogOfAsync(it, partition))
            {
                ((ILeafProjection)it.Leaf.Grain).Apply(mutation);
                if (mutation.Key == it.Key)
                    Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(8));
            }
        }

        // Read again once more after it was deleted for good.
        await it.DeleteAsync();
        foreach (var mutation in await LogOfAsync(it, 1))
            ((ILeafProjection)it.Leaf.Grain).Apply(mutation);
        Assert.That(await it.ReadAsync(it.Key), Is.Null);
    }

    /// <summary>The snapshot holds every row and claims no record, or only the partition with the delete.</summary>
    [Test]
    public async Task A_deleted_change_stays_deleted_when_the_snapshot_claims_less_than_it_holds(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool range, [Values(0, 1)] int rangeIn,
        [Values] bool twice, [Values] bool claimsTheDelete, [Values(0, 1, 2)] int openingsFromAnOlderBuild, [Values] bool openedTwice)
    {
        var it = await RewrittenAfterDeleteAsync(mode, range, rangeIn, twice);
        await StoreSnapshotAsync(it);
        for (var opening = 0; opening < (openedTwice ? 2 : 1); opening++)
        {
            it.Leaf.Crash();
            var stored = it.Leaf.Stored!;
            stored.SnapshotOffsetsByPartition = [claimsTheDelete ? it.Leaf.Wal[0].NewestOffset : -1, -1];
            stored.SnapshotOffset = stored.SnapshotOffsetsByPartition[0];
            // Two of them: a silo of the older build has opened the leaf and stored its own.
            if (opening < openingsFromAnOlderBuild)
                (stored.DeletesUnderRows, stored.DeletesUnknownUpTo) = (null, null);
            await it.Leaf.ActivateAsync();
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(8), $"opening {opening}");
            await it.WriteAsync(it.Neighbour, 3 + opening);
            if (openedTwice && opening == 0)
                await StoreSnapshotAsync(it);
        }
    }

    /// <summary>
    /// A shard split copies a counter that was deleted and increased again on the old shard. The new
    /// shard's leaf reads the old shard's records of the key too, from before the copy.
    /// </summary>
    [Test]
    public async Task A_change_deleted_on_the_old_shard_stays_deleted_on_the_new_one(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool range, [Values(0, 1)] int rangeIn,
        [Values] bool increasedHereToo, [Values("again", "opening", "opening behind", "online snapshot")] string reads)
    {
        var old = await RewrittenAfterDeleteAsync(mode, range, rangeIn, twice: false);
        var it = new DeletedBatchLeaf(mode, range, rangeIn, 1) { Undeclared = true };
        await it.OpenAsync();
        for (var partition = 0; partition < 2; partition++)
        {
            foreach (var mutation in await LogOfAsync(old, partition))
                it.Leaf.Wal[partition].GrowTo(Math.Max(1, it.Leaf.Wal[partition].NewestOffset + 1), _ => mutation with { ShardIndex = 1 });
        }

        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = old.Leaf.Grain.EntriesForTest[it.Key] }, isCrossShardMigration: true);
        if (increasedHereToo)
            await it.WriteAsync(it.Key, 9);
        var expected = increasedHereToo ? 17 : 8;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "precondition: the open leaf");

        if (reads == "again")
        {
            foreach (var partition in new[] { 1, 0 })
            {
                foreach (var mutation in await LogOfAsync(it, partition))
                {
                    ((ILeafProjection)it.Leaf.Grain).Apply(mutation);
                    Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected));
                }
            }
        }
        else if (reads == "online snapshot")
        {
            it.Leaf.Map = ShardMap.CreateDefault(1, 1);
            it.Leaf.Factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(Arg.Any<string>()).Returns(_ => Task.FromResult<ShardMap?>(it.Leaf.Map));
            var frozen = await it.Leaf.Grain.FreezeProjectionAsync(CancellationToken.None);
            frozen.FrontierPerPartition = [-1, -1];
            var rows = await it.Leaf.Grain.FoldTailOntoFrozenAsync(frozen, [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset + 1)], CancellationToken.None);
            await it.Leaf.Grain.DeleteAsync(it.Key);
            await it.Leaf.Grain.MergeManyAsync(
                new() { [it.Key] = rows.Single(row => row.Key == it.Key).Value with { Timestamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()) } },
                isCrossShardMigration: false);
        }
        else
        {
            if (reads == "opening behind")
            {
                await StoreSnapshotAsync(it);
                it.Leaf.Stored!.SnapshotOffset = (it.Leaf.Stored.SnapshotOffsetsByPartition = [-1, -1])[0];
            }

            it.Leaf.Crash();
            it.Leaf.Map = ShardMap.CreateDefault(1, 1);
            await it.Leaf.ActivateAsync();
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected));
    }

    /// <summary>
    /// A copy pass of a shard split, or of a resize, reads a counter. Before it gets to the new shard, the counter is deleted on the old
    /// one and increased, and that increase is passed on first. The older copy then changes nothing,
    /// also when the leaf reads it again.
    /// </summary>
    [Test]
    public Task A_deleted_change_in_a_copy_that_a_newer_one_overtakes_stays_deleted(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode,
        [Values("arrives last", "logged first, lands last", "logged first, lands first", "logged last, lands last", "logged last, lands first")] string olderCopy, [Values] bool copiedOnceMore, [Values] bool resize,
        [ValueSource(nameof(WaysToReadItAgain))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var old = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await old.OpenAsync();
        await old.WriteAsync(old.Key, 2);
        var overtaken = old.Leaf.Grain.EntriesForTest[old.Key];
        await old.DeleteAsync();
        await old.WriteAsync(old.Key, 7);
        var it = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await it.OpenAsync();
        async Task CopyAsync(LwwValue<byte[]> row)
        {
            using (resize ? LatticeCrdtJoinMergeContext.BeginScope() : null)
                await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row }, isCrossShardMigration: !resize);
        }

        if (olderCopy == "arrives last")
        {
            await CopyAsync(old.Leaf.Grain.EntriesForTest[old.Key]);
            await CopyAsync(overtaken);
        }
        else
        {
            var newer = old.Leaf.Grain.EntriesForTest[old.Key];
            var olderFirst = olderCopy.StartsWith("logged first");
            var answerFirst = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
            var first = CopyAsync(olderFirst ? overtaken : newer);
            var answerSecond = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
            var second = CopyAsync(olderFirst ? newer : overtaken);
            it.Leaf.Writer!.HoldReplies = null;
            var firstLandsFirst = olderFirst == olderCopy.EndsWith("lands first");
            (firstLandsFirst ? answerFirst : answerSecond).SetResult();
            await (firstLandsFirst ? first : second);
            (firstLandsFirst ? answerSecond : answerFirst).SetResult();
            await Task.WhenAll(first, second);
        }

        if (copiedOnceMore)
            await CopyAsync(old.Leaf.Grain.EntriesForTest[old.Key]);
        await it.WriteAsync(it.Key, 9);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(16), "the open leaf");

        Assert.That(await ReadInThisWayAsync(it, how), Is.EqualTo(16), how);
    });

    /// <summary>
    /// A range delete visits the new shard once before the copy of a counter gets there, and once more
    /// after the map has changed, under the same stamp. What the copy brought in between stays deleted.
    /// What was added on the old shard after the delete had been there counts.
    /// </summary>
    [Test]
    public async Task A_change_copied_between_two_visits_of_a_range_delete_stays_deleted(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values(0, 1)] int rangeIn,
        [Values("deleted", "one visit, tombstone copied", "increased there", "increased there, copied again at the end")] string story,
        [Values] bool deleteIsAhead, [Values("again", "opening", "opening behind", "online snapshot")] string reads)
    {
        var old = new DeletedBatchLeaf(mode, range: true, rangeIn, 1) { Undeclared = true };
        await old.OpenAsync();
        await old.WriteAsync(old.Key, 2);
        var it = new DeletedBatchLeaf(mode, range: true, rangeIn, 1) { Undeclared = true };
        await it.OpenAsync();
        var stamp = HybridLogicalClock.Tick(HybridLogicalClock.Merge(await it.Leaf.Grain.GetClockAsync(), old.Leaf.Grain.EntriesForTest[old.Key].Timestamp));
        if (deleteIsAhead)
            stamp = stamp with { WallClockTicks = stamp.WallClockTicks + TimeSpan.FromSeconds(20).Ticks };
        async Task VisitAsync(DeletedBatchLeaf leaf)
        {
            using var issued = LatticeHlcOverrideContext.With(stamp);
            await leaf.DeleteAsync();
        }

        Task CopyAsync() => it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = old.Leaf.Grain.EntriesForTest[old.Key] }, isCrossShardMigration: true);
        await VisitAsync(it);
        await CopyAsync();
        if (story != "deleted")
            await VisitAsync(old);
        if (story.StartsWith("increased"))
            await old.WriteAsync(old.Key, 7);
        if (story != "deleted")
            await CopyAsync();
        if (!story.StartsWith("one visit"))
            await VisitAsync(it);
        if (story.EndsWith("at the end"))
            await CopyAsync();
        await it.WriteAsync(it.Key, 9);
        var expected = story.StartsWith("increased") ? 16 : 9;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");

        if (reads == "again")
        {
            foreach (var partition in new[] { 1, 0 })
            {
                foreach (var mutation in await LogOfAsync(it, partition))
                    ((ILeafProjection)it.Leaf.Grain).Apply(mutation);
            }
        }
        else if (reads == "online snapshot")
        {
            var frozen = await it.Leaf.Grain.FreezeProjectionAsync(CancellationToken.None);
            frozen.FrontierPerPartition = [-1, -1];
            var rows = await it.Leaf.Grain.FoldTailOntoFrozenAsync(frozen, [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset + 1)], CancellationToken.None);
            Assert.That(rows.Single(row => row.Key == it.Key).Value.Value, Is.EqualTo(await it.Leaf.Grain.GetAsync(it.Key)));
        }
        else
        {
            if (reads == "opening behind")
            {
                await StoreSnapshotAsync(it);
                it.Leaf.Stored!.SnapshotOffset = (it.Leaf.Stored.SnapshotOffsetsByPartition = [-1, -1])[0];
            }

            it.Leaf.Crash();
            it.Leaf.Map = ShardMap.CreateDefault(1, 1);
            await it.Leaf.ActivateAsync();
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), reads);
    }

    /// <summary>
    /// A shard split copies a counter, the old shard changes it, and the split copies it again. The new
    /// shard learns of a delete only if its tombstone was copied too, and that the key is a counter
    /// only when it is increased there. It then reads its first copy again. What was deleted stays
    /// deleted, and every other amount counts once.
    /// </summary>
    [Test]
    public Task A_counter_that_was_copied_twice_holds_what_the_last_copy_and_this_shard_gave_it(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode,
        [Values("deleted", "deleted, tombstone copied", "kept", "kept, increased here before the copy", "kept, increased here during the copy")] string story,
        [Values("", "stored", "stored and opened")] string snapshotBeforeTheIncrease, [Values("again", "opening", "opening behind", "online snapshot")] string reads) => OneTurnAtATimeAsync(async () =>
    {
        var old = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await old.OpenAsync();
        await old.WriteAsync(old.Key, 2);
        var it = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await it.OpenAsync();
        Task CopyAsync() => it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = old.Leaf.Grain.EntriesForTest[old.Key] }, isCrossShardMigration: true);
        await CopyAsync();
        if (story.StartsWith("deleted"))
            await old.DeleteAsync();
        if (story.EndsWith("tombstone copied"))
            await CopyAsync();
        await old.WriteAsync(old.Key, 7);
        if (story.EndsWith("before the copy"))
            await it.WriteAsync(it.Key, 5);
        if (story.EndsWith("during the copy"))
        {
            var answer = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
            var increase = it.WriteAsync(it.Key, 5);
            it.Leaf.Writer!.HoldReplies = null;
            await CopyAsync();
            answer.SetResult();
            await increase;
        }

        await CopyAsync();
        await CopyAsync();
        if (snapshotBeforeTheIncrease.StartsWith("stored"))
            await StoreSnapshotAsync(it);
        if (snapshotBeforeTheIncrease.EndsWith("opened"))
        {
            it.Leaf.Stored!.SnapshotOffset = (it.Leaf.Stored.SnapshotOffsetsByPartition = [-1, -1])[0];
            it.Leaf.Crash();
            it.Leaf.Map = ShardMap.CreateDefault(1, 1);
            await it.Leaf.ActivateAsync();
        }

        await it.WriteAsync(it.Key, 9);
        var expected = 7 + 9 + (story.StartsWith("kept") ? 2 : 0) + (story.Contains("increased here") ? 5 : 0);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");

        if (reads == "again")
        {
            foreach (var partition in new[] { 1, 0 })
            {
                foreach (var mutation in await LogOfAsync(it, partition))
                    ((ILeafProjection)it.Leaf.Grain).Apply(mutation);
            }
        }
        else if (reads == "online snapshot")
        {
            var frozen = await it.Leaf.Grain.FreezeProjectionAsync(CancellationToken.None);
            frozen.FrontierPerPartition = [-1, -1];
            var rows = await it.Leaf.Grain.FoldTailOntoFrozenAsync(frozen, [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset + 1)], CancellationToken.None);
            Assert.That(rows.Single(row => row.Key == it.Key).Value.Value, Is.EqualTo(await it.Leaf.Grain.GetAsync(it.Key)));
        }
        else
        {
            if (reads == "opening behind")
            {
                await StoreSnapshotAsync(it);
                it.Leaf.Stored!.SnapshotOffset = (it.Leaf.Stored.SnapshotOffsetsByPartition = [-1, -1])[0];
            }

            it.Leaf.Crash();
            it.Leaf.Map = ShardMap.CreateDefault(1, 1);
            await it.Leaf.ActivateAsync();
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), reads);
    });

    /// <summary>
    /// The last copy of a shard split or merge is being logged while this shard deletes the counter
    /// and increases it. The copy still holds what was deleted, and finds a changed row when it lands.
    /// </summary>
    [Test]
    public Task A_change_deleted_while_a_copy_of_it_is_being_logged_stays_deleted(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool range, [Values(0, 1)] int rangeIn,
        [Values("deleted", "increased, deleted", "increased", "increased before, increased")] string story,
        [Values("again", "opening", "opening behind", "online snapshot")] string reads) => OneTurnAtATimeAsync(async () =>
    {
        var old = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await old.OpenAsync();
        await old.WriteAsync(old.Key, 2);
        var it = new DeletedBatchLeaf(mode, range, rangeIn, 1) { Undeclared = true };
        await it.OpenAsync();
        Task CopyAsync() => it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = old.Leaf.Grain.EntriesForTest[old.Key] }, isCrossShardMigration: true);
        await CopyAsync();
        if (story.StartsWith("increased before"))
            await it.WriteAsync(it.Key, 3);
        var answer = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
        var copy = CopyAsync();
        it.Leaf.Writer!.HoldReplies = null;
        if (story.StartsWith("increased"))
            await it.WriteAsync(it.Key, 5);
        if (story.EndsWith("deleted"))
            await it.DeleteAsync();
        await it.WriteAsync(it.Key, 9);
        answer.SetResult();
        await copy;
        var expected = story.EndsWith("deleted") ? 9 : story.StartsWith("increased before") ? 19 : 16;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");

        if (reads == "again")
        {
            foreach (var partition in new[] { 1, 0 })
            {
                foreach (var mutation in await LogOfAsync(it, partition))
                    ((ILeafProjection)it.Leaf.Grain).Apply(mutation);
            }
        }
        else if (reads == "online snapshot")
        {
            var frozen = await it.Leaf.Grain.FreezeProjectionAsync(CancellationToken.None);
            frozen.FrontierPerPartition = [-1, -1];
            var rows = await it.Leaf.Grain.FoldTailOntoFrozenAsync(frozen, [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset + 1)], CancellationToken.None);
            Assert.That(rows.Single(row => row.Key == it.Key).Value.Value, Is.EqualTo(await it.Leaf.Grain.GetAsync(it.Key)));
        }
        else
        {
            if (reads == "opening behind")
            {
                await StoreSnapshotAsync(it);
                it.Leaf.Stored!.SnapshotOffset = (it.Leaf.Stored.SnapshotOffsetsByPartition = [-1, -1])[0];
            }

            it.Leaf.Crash();
            it.Leaf.Map = ShardMap.CreateDefault(1, 1);
            await it.Leaf.ActivateAsync();
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), reads);
    });
    /// <summary>
    /// The last copy of a shard split or merge is made after the map has changed. By then this shard
    /// has deleted the counter and increased it, and the copy still holds what was deleted (#7050).
    /// </summary>
    [Test]
    public Task A_change_deleted_before_the_last_copy_stays_deleted(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool range, [Values(0, 1)] int rangeIn,
        [Values("copied, deleted", "copied, increased, deleted", "copied")] string story, [Values] bool increaseEndsAfterTheCopy,
        [Values("again", "opening", "opening behind", "online snapshot")] string reads) => OneTurnAtATimeAsync(async () =>
    {
        var old = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await old.OpenAsync();
        await old.WriteAsync(old.Key, 2);
        var it = new DeletedBatchLeaf(mode, range, rangeIn, 1) { Undeclared = true };
        await it.OpenAsync();
        Task CopyAsync() => it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = old.Leaf.Grain.EntriesForTest[old.Key] }, isCrossShardMigration: true);
        await CopyAsync();
        if (story.Contains("increased"))
            await it.WriteAsync(it.Key, 5);
        if (story.EndsWith("deleted"))
            await it.DeleteAsync();
        var answer = it.Leaf.Writer!.HoldReplies = increaseEndsAfterTheCopy ? new TaskCompletionSource() : null;
        var increase = it.WriteAsync(it.Key, 9);
        it.Leaf.Writer!.HoldReplies = null;
        await CopyAsync();
        answer?.SetResult();
        await increase;
        await CopyAsync();
        var expected = story == "copied" ? 11 : 9;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");

        if (reads == "again")
        {
            foreach (var partition in new[] { 1, 0 })
            {
                foreach (var mutation in await LogOfAsync(it, partition))
                    ((ILeafProjection)it.Leaf.Grain).Apply(mutation);
            }
        }
        else if (reads == "online snapshot")
        {
            var frozen = await it.Leaf.Grain.FreezeProjectionAsync(CancellationToken.None);
            frozen.FrontierPerPartition = [-1, -1];
            var rows = await it.Leaf.Grain.FoldTailOntoFrozenAsync(frozen, [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset + 1)], CancellationToken.None);
            Assert.That(rows.Single(row => row.Key == it.Key).Value.Value, Is.EqualTo(await it.Leaf.Grain.GetAsync(it.Key)));
        }
        else
        {
            if (reads == "opening behind")
            {
                await StoreSnapshotAsync(it);
                it.Leaf.Stored!.SnapshotOffset = (it.Leaf.Stored.SnapshotOffsetsByPartition = [-1, -1])[0];
            }

            it.Leaf.Crash();
            it.Leaf.Map = ShardMap.CreateDefault(1, 1);
            await it.Leaf.ActivateAsync();
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), reads);
    });

    /// <summary>An online snapshot takes the rows as they are and reads the log from where the leaf had read it.</summary>
    [Test]
    public async Task A_deleted_change_stays_deleted_in_an_online_snapshot([Values(0, 1)] int rangeIn, [Values] bool twice)
    {
        var it = await RewrittenAfterDeleteAsync(LatticeMergeMode.GCounter, range: true, rangeIn, twice);
        var frozen = await it.Leaf.Grain.FreezeProjectionAsync(CancellationToken.None);
        frozen.FrontierPerPartition = [-1, -1];

        var rows = await it.Leaf.Grain.FoldTailOntoFrozenAsync(frozen, [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset + 1)], CancellationToken.None);

        var row = rows.Single(entry => entry.Key == it.Key).Value;
        Assert.That(((GCounter)CrdtShape.ForGCounter().DeserializeState(row.Value!)).Value, Is.EqualTo(8));
    }

    /// <summary>
    /// A leaf that a division has just created holds counters and does not know which had been deleted
    /// before, also in the snapshot it stores. The old leaf may be on an older silo.
    /// </summary>
    [Test]
    public async Task A_deleted_change_a_new_leaf_reads_stays_deleted([Values] bool afterAnOpening, [Values] bool deletedAgain)
    {
        var old = await RewrittenAfterDeleteAsync(LatticeMergeMode.GCounter, range: true, 0, twice: false);
        var log = await LogOfAsync(old, 1);
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 1) { Undeclared = true };
        await it.OpenAsync();
        await SplitTransferScope.RunAsync(() => it.Leaf.Grain.MergeEntriesAsync(new() { [it.Key] = old.Leaf.Grain.EntriesForTest[old.Key] }));
        if (deletedAgain)
        {
            await it.DeleteAsync();
            await it.WriteAsync(it.Key, 8);
        }

        if (afterAnOpening)
        {
            await StoreSnapshotAsync(it);
            Assert.That(it.Leaf.Stored?.DeletesUnknownUpTo, Is.GreaterThan(HybridLogicalClock.Zero), "precondition: the snapshot says so");
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }

        foreach (var mutation in log)
            ((ILeafProjection)it.Leaf.Grain).Apply(mutation);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(8));
    }

    /// <summary>
    /// Two changes overlap and the leaf divides: the new leaf gets the row with the newer one, and then
    /// the older one, which was being logged. It logs that again above every row it was sent.
    /// </summary>
    [Test]
    public async Task A_change_that_reaches_the_new_leaf_after_its_row_counts([Values] bool claimsNothing)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 1) { Undeclared = true };
        await it.OpenAsync();
        var older = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var sent = (await RowOfAnotherShardAsync(it, 7)) with { Timestamp = new() { WallClockTicks = DateTime.UtcNow.AddMinutes(1).Ticks } };
        await SplitTransferScope.RunAsync(() => it.Leaf.Grain.MergeEntriesAsync(new() { [it.Key] = sent }));
        await it.WriteAsync(it.Key, 5);
        var again = (await LogOfAsync(it, 1)).Last(record => record.Key == it.Key);
        Assert.That(again.Timestamp, Is.GreaterThan(sent.Timestamp));
        it.Leaf.Wal[1].GrowTo(it.Leaf.Wal[1].NewestOffset + 1, _ => again with { Timestamp = older });
        await StoreSnapshotAsync(it);
        it.Leaf.Crash();
        if (claimsNothing)
            it.Leaf.Stored!.SnapshotOffset = (it.Leaf.Stored.SnapshotOffsetsByPartition = [-1, -1])[0];

        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(12));
    }

    /// <summary>A snapshot that knows every delete is told apart from one whose build recorded none, once stored and loaded.</summary>
    [Test]
    public void A_snapshot_that_records_no_deletes_differs_from_one_that_knows_them_all([Values] bool recorded, [Values] bool asJson)
    {
        var blob = new LeafSnapshotBlob { DeletesUnknownUpTo = recorded ? HybridLogicalClock.Zero : null };
        using var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        var serializer = services.GetRequiredService<Serializer<LeafSnapshotBlob>>();
        var loaded = asJson
            ? Newtonsoft.Json.JsonConvert.DeserializeObject<LeafSnapshotBlob>(Newtonsoft.Json.JsonConvert.SerializeObject(blob))!
            : serializer.Deserialize(serializer.SerializeToArray(blob));

        Assert.That(loaded!.DeletesUnknownUpTo, Is.EqualTo(recorded ? HybridLogicalClock.Zero : (HybridLogicalClock?)null));
    }

    /// <summary>
    /// Two changes at the same time: the newer one landed, the leaf stored a snapshot, and the older
    /// one landed. Both count, also after an earlier delete.
    /// </summary>
    [Test]
    public async Task A_change_that_lands_after_a_snapshot_with_a_newer_one_counts(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool deletedBefore, [Values] bool claimsNothing)
    {
        var it = new DeletedBatchLeaf(mode, range: true, 0, 1) { Undeclared = true };
        await it.OpenAsync();
        if (deletedBefore)
        {
            await it.WriteAsync(it.Key, 2);
            await it.DeleteAsync();
            await it.WriteAsync(it.Key, 1);
        }

        var older = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        await it.WriteAsync(it.Key, 7);
        await StoreSnapshotAsync(it);
        it.Leaf.Crash();
        if (claimsNothing)
            it.Leaf.Stored!.SnapshotOffset = (it.Leaf.Stored.SnapshotOffsetsByPartition = [-1, -1])[0];

        var landsLate = new DeletedBatchLeaf(mode, range: true, 0, 1) { Undeclared = true };
        await landsLate.OpenAsync();
        await landsLate.WriteAsync(it.Key, 5);
        var change = (await LogOfAsync(landsLate, 1)).Single(record => record.Key == it.Key) with { Timestamp = older };
        it.Leaf.Wal[1].GrowTo(it.Leaf.Wal[1].NewestOffset + 1, _ => change);
        await it.Leaf.ActivateAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(deletedBefore ? 13 : 12));
        Assert.That(change.Timestamp, Is.LessThan(it.Leaf.Grain.EntriesForTest[it.Key].Timestamp), "precondition: the older of the two");
    }

    /// <summary>
    /// A change keeps a stamp from before the delete when that is long past, as a replicated one can.
    /// It landed after it, so it counts, also when it is read again.
    /// </summary>
    [Test]
    public async Task A_change_with_an_old_stamp_that_lands_after_the_delete_counts(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values(0, 1)] int rangeIn, [Values] bool writtenBetween, [Values("again", "opening", "opening behind")] string reads)
    {
        var it = new DeletedBatchLeaf(mode, range: true, rangeIn, 1) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        await it.DeleteAsync();
        if (writtenBetween)
            await it.WriteAsync(it.Key, 1);
        using (LatticeHlcOverrideContext.With(new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.AddMinutes(-10).Ticks }))
            await it.WriteAsync(it.Key, 7);
        await it.WriteAsync(it.Key, 5);
        var expected = writtenBetween ? 13 : 12;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        await it.PadAsync();

        if (reads == "again")
        {
            foreach (var partition in new[] { 1, 0 })
            {
                foreach (var mutation in await LogOfAsync(it, partition))
                    ((ILeafProjection)it.Leaf.Grain).Apply(mutation);
            }
        }
        else
        {
            if (reads == "opening behind")
            {
                await StoreSnapshotAsync(it);
                it.Leaf.Stored!.SnapshotOffset = (it.Leaf.Stored.SnapshotOffsetsByPartition = [-1, -1])[0];
            }

            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), reads);
    }
}
