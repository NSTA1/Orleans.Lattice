using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A batch prepares to delete a counter, or to write it as a plain value, and somebody changes the counter before the batch ends (issue #7182).
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const int OldAmount = 1, PlainAmount = 4, BesideAmount = 8, LastAmount = 32;

    private static readonly string[] WaysToChangeBeside =
    [
        "a write", "a batch", "two writes and a batch", "a batch prepared before", "a batch prepared before, and a write",
    ];

    private static async Task<Guid> ReplaceAsync(DeletedBatchLeaf it, string with)
    {
        var batch = Guid.NewGuid();
        if (with == "a delete")
            await StageDeleteAsync(it, batch, it.Key);
        else
            await StageWholeCounterAsync(it, batch, PlainAmount);
        return batch;
    }

    [Test]
    public async Task A_batchs_delete_or_value_counts_although_the_counter_is_changed_beside_it(
        [Values("a delete", "a plain value")] string with, [Values] bool hadAmount, [ValueSource(nameof(WaysToChangeBeside))] string beside, [Values] bool changedAfter,
        [Values(0, 1)] int readLast, [Values("open", "opens from the log", "opens from a snapshot", "opens from a snapshot that claims less", "is rebuilt", "online snapshot", "is folded")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        if (hadAmount)
            await it.WriteAsync(it.Key, OldAmount);
        var earlier = Guid.NewGuid();
        if (beside.StartsWith("a batch prepared before"))
            await StageOnAsync(it.Leaf.Grain, earlier, 2, it.Key);
        var replaces = await ReplaceAsync(it, with);
        var expected = with == "a delete" ? 0 : PlainAmount;
        if (beside.StartsWith("a batch prepared before"))
            await it.CommitAsync(earlier);
        if (beside is "a write" or "two writes and a batch" || beside.EndsWith("and a write"))
        {
            await it.WriteAsync(it.Key, BesideAmount);
            expected += BesideAmount;
        }

        if (beside is "a batch" or "two writes and a batch")
        {
            var batch = Guid.NewGuid();
            await StageOnAsync(it.Leaf.Grain, batch, 64, it.Key);
            await it.CommitAsync(batch);
            expected += 64;
        }

        if (beside == "two writes and a batch")
        {
            await it.WriteAsync(it.Key, 128);
            expected += 128;
        }

        await it.CommitAsync(replaces);
        Assert.That(await it.ReadAsync(it.Key) ?? 0, Is.EqualTo(expected), "at once");
        if (changedAfter)
        {
            await it.WriteAsync(it.Key, LastAmount);
            expected += LastAmount;
        }

        await it.PadAsync();
        var now = how switch
        {
            "open" => await it.ReadAsync(it.Key),
            "is folded" => await FoldFromStartAsync(it),
            "is rebuilt" => await RebuiltAsync(),
            _ => await ReadAfterAsync(it, how, it.Key),
        };
        Assert.That(now ?? 0, Is.EqualTo(expected));

        async Task<int?> RebuiltAsync()
        {
            await RebuildAsync(it);
            return await it.ReadAsync(it.Key);
        }
    }

    private static readonly string[] WaysToWriteTheRow =
    [
        "a write", "a batch's change", "a plain write", "a delete", "a range delete", "another batch's delete", "another batch's value",
        "a copy that adds something", "a copy with the row's stamp that adds something", "a copy with the row's stamp",
        "a shard's copy with the row's stamp that adds something", "a shard's copy that adds something", "a longer expiry", "reads its log again", "stops and opens", "stops and opens from a snapshot",
        "cleans up",
    ];

    /// <summary>
    /// Whatever writes the row beside the open batch, once or before another change: no confirmed change is lost. The leaf either knows what
    /// was written, or leaves the row alone when the batch ends.
    /// </summary>
    [Test]
    public async Task No_change_is_lost_beside_a_batch_that_replaces_the_counter_whatever_else_writes_the_row(
        [Values("a delete", "a plain value")] string with, [ValueSource(nameof(WaysToWriteTheRow))] string way, [Values] bool changedBefore, [Values] bool changedAfter, [Values] bool opensLater)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, OldAmount);
        var replaces = await ReplaceAsync(it, with);
        var kept = new HashSet<int>();
        if (changedBefore)
            await ChangeAsync(BesideAmount);
        var isDeletedBeside = false;
        switch (way)
        {
            case "a write":
                await ChangeAsync(16);
                break;
            case "a batch's change":
                var batch = Guid.NewGuid();
                await StageOnAsync(it.Leaf.Grain, batch, 16, it.Key);
                await it.CommitAsync(batch);
                kept.Add(16);
                break;
            case "a plain write":
                await it.Leaf.Grain.SetAsync(it.Key, GCounterState(("r16", 16)));
                kept = [16];
                isDeletedBeside = true;
                break;
            case "a delete":
                await it.Leaf.Grain.DeleteAsync(it.Key);
                (kept, isDeletedBeside) = ([], true);
                break;
            case "a range delete":
                await it.Leaf.Grain.DeleteRangeAsync(it.Key, it.Key + "\0");
                (kept, isDeletedBeside) = ([], true);
                break;
            case "another batch's delete" or "another batch's value":
                var other = await ReplaceAsync(it, way.EndsWith("delete") ? "a delete" : "a plain value");
                await it.CommitAsync(other);
                (kept, isDeletedBeside) = ([], true);
                break;
            case "a longer expiry":
                await it.WriteAsync(it.Key, 16, DateTimeOffset.UtcNow.AddHours(1).Ticks);
                kept.Add(16);
                break;
            case "reads its log again":
                await it.Leaf.Grain.DriveStarvedCheckpointAsync();
                break;
            case "stops and opens":
                it.Leaf.Crash();
                await it.Leaf.ActivateAsync();
                break;
            case "stops and opens from a snapshot":
                await StoreSnapshotAsync(it);
                it.Leaf.Crash();
                await it.Leaf.ActivateAsync();
                break;
            case "cleans up":
                await it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
                break;
            default:
                var row = (await it.Leaf.Grain.GetWithVersionAsync(it.Key));
                var stamp = way.Contains("row's stamp") ? row.Version : HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
                var held = (await it.ReadAsync(it.Key))!.Value;
                var parts = Enumerable.Range(0, 8).Select(static bit => 1 << bit).Where(bit => (held & bit) != 0).Select(static bit => ($"r{bit}", (long)bit)).ToList();
                if (way.EndsWith("adds something"))
                {
                    parts.Add(("r16", 16));
                    kept.Add(16);
                }

                await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = LwwValue<byte[]>.Create(GCounterState([.. parts]), stamp) }, isCrossShardMigration: way.StartsWith("a shard's"));
                break;
        }

        if (changedAfter)
            await ChangeAsync(LastAmount);
        var before = await it.ReadAsync(it.Key) ?? 0;
        // A copy that is as new as the row is not joined with it.
        if (way == "a copy with the row's stamp that adds something")
            kept.Remove(16);
        Assert.That(kept.Where(amount => (before & amount) == 0), Is.Empty, "precondition: before the batch ends");
        await it.CommitAsync(replaces);
        await CheckAsync("the open leaf");
        if (!opensLater)
            return;
        await it.PadAsync();
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        await CheckAsync("after an opening");

        async Task CheckAsync(string when)
        {
            var now = await it.ReadAsync(it.Key) ?? 0;
            Assert.That(kept.Where(amount => (now & amount) == 0), Is.Empty, $"{when}: lost, of {before} there is {now}");
            Assert.That(isDeletedBeside ? now & (BesideAmount | OldAmount) & ~kept.Sum() : 0, Is.Zero, $"{when}: deleted, and back in {now}");
        }

        async Task ChangeAsync(int amount)
        {
            await it.WriteAsync(it.Key, amount);
            kept.Add(amount);
        }
    }

    /// <summary>
    /// A change is prepared before the batch's value, and the leaf reads both ends in an opening. The row is older than the value then, so
    /// the value keeps its own stamp, as in any other cluster.
    /// </summary>
    [Test]
    public async Task A_batchs_value_that_is_newer_than_the_row_keeps_its_stamp([Values] bool isAllTheirs, [Values] bool hadAmount)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        using var origin = LatticeOriginContext.With(isAllTheirs ? "west" : null);
        if (hadAmount)
            await it.WriteAsync(it.Key, OldAmount);
        var earlier = Guid.NewGuid();
        await StageOnAsync(it.Leaf.Grain, earlier, 2, it.Key);
        var replaces = await ReplaceAsync(it, "a plain value");
        it.LogCommit(earlier);
        it.LogCommit(replaces);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        var log = it.Leaf.Wal[1].Records;
        Assert.That((await it.ReadAsync(it.Key), (await it.Leaf.Grain.GetWithVersionAsync(it.Key)).Version, log.Count(record => record.IsRowLeftByCommit)),
            Is.EqualTo(((int?)PlainAmount, log.Single(record => record.TransactionId == replaces).Timestamp, 0)));
    }

    private static readonly string[] PartsOfAnotherCluster =
        ["the cluster has an id", "the tree declares its kind", "the older amount is theirs", "the batch is theirs", "the change is theirs", "the batch's change is theirs", "all is theirs"];

    /// <summary>
    /// Another cluster may have a part in it. The row is left alone, as each cluster would decide for itself and they could differ for good.
    /// The documentation says so.
    /// </summary>
    [Test]
    public async Task A_batch_that_replaces_the_counter_leaves_a_row_alone_that_another_cluster_has_a_part_in(
        [Values("a delete", "a plain value")] string with, [ValueSource(nameof(PartsOfAnotherCluster))] string part, [Values] bool changedBefore,
        [Values("open", "opens from the log", "opens from a snapshot", "online snapshot")] string how)
    {
        var it = part switch
        {
            "the cluster has an id" => new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true, ClusterId = "east" },
            "the tree declares its kind" => new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0),
            _ => new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true },
        };
        await it.OpenAsync();
        await FromAsync("the older amount", () => it.WriteAsync(it.Key, OldAmount));
        var replaces = Guid.Empty;
        await FromAsync("the batch", async () => replaces = await ReplaceAsync(it, with));
        if (changedBefore)
            await it.WriteAsync(it.Key, 2);
        if (part.StartsWith("the batch's"))
        {
            var batch = Guid.NewGuid();
            await FromAsync("the batch's change", () => StageOnAsync(it.Leaf.Grain, batch, BesideAmount, it.Key));
            await it.CommitAsync(batch);
        }
        else
        {
            await FromAsync("the change", () => it.WriteAsync(it.Key, BesideAmount));
        }

        await it.CommitAsync(replaces);
        await it.PadAsync();
        Assert.That(how == "open" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(OldAmount + BesideAmount + (changedBefore ? 2 : 0)));

        async Task FromAsync(string what, Func<Task> does)
        {
            using var origin = LatticeOriginContext.With(part == $"{what} is theirs" || part == "all is theirs" ? "west" : null);
            await does();
        }
    }

    /// <summary>
    /// The cluster gets an id after the batch, or loses it, while the batch is open or after it has ended. An opening finds what the running
    /// leaf had.
    /// </summary>
    [Test]
    public async Task An_opening_finds_what_the_leaf_had_when_the_cluster_begins_to_replicate_or_stops(
        [Values("a delete", "a plain value")] string with, [Values] bool begins, [Values] bool isBatchOpen, [Values] bool changedAgain, [Values] bool fromSnapshot)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        it.Leaf.ClusterId = begins ? string.Empty : "east";
        await it.OpenAsync();
        await it.WriteAsync(it.Key, OldAmount);
        var replaces = await ReplaceAsync(it, with);
        await it.WriteAsync(it.Key, BesideAmount);
        if (isBatchOpen)
            await OpensAsync();
        if (isBatchOpen && changedAgain)
            await it.WriteAsync(it.Key, LastAmount);
        await it.CommitAsync(replaces);
        if (!isBatchOpen && changedAgain)
            await it.WriteAsync(it.Key, LastAmount);
        var had = await it.ReadAsync(it.Key);
        // It had to know both sides' settings the whole time to go by the batch.
        var isReplaced = begins && !isBatchOpen;
        Assert.That(had, Is.EqualTo((isReplaced ? with == "a delete" ? 0 : PlainAmount : OldAmount) + BesideAmount + (changedAgain ? LastAmount : 0)));
        await OpensAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(had));

        async Task OpensAsync()
        {
            if (fromSnapshot)
                await StoreSnapshotAsync(it);
            it.Leaf.Crash();
            it.Leaf.ClusterId = begins ? "east" : string.Empty;
            await it.Leaf.ActivateAsync();
        }
    }

    /// <summary>
    /// An increment carries the total of its replica, so it brings back what the same replica had added before the batch's delete. An added
    /// element brings only itself. The documentation says so.
    /// </summary>
    [Test]
    public async Task A_change_beside_a_batchs_delete_brings_only_what_it_carries([Values] bool isCounter, [Values] bool opens)
    {
        var it = new DeletedBatchLeaf(isCounter ? LatticeMergeMode.GCounter : LatticeMergeMode.OrSet, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await AddAsync(5, total: 5);
        var replaces = await ReplaceAsync(it, "a delete");
        await AddAsync(1, total: 6);
        await it.CommitAsync(replaces);
        Assert.That(opens ? await ReadAfterAsync(it, "opens from the log", it.Key) : await it.ReadAsync(it.Key), Is.EqualTo(isCounter ? 6 : 1));

        Task AddAsync(int amount, int total) => isCounter
            ? it.Leaf.Grain.ApplyCrdtDeltaAsync(it.Key, LatticeMergeMode.GCounter, GCounterDeltaBytes("one replica", total))
            : it.WriteAsync(it.Key, amount);
    }

    /// <summary>
    /// One batch writes the counter plain and a later one deletes it, and then it is changed. An opening reads that change while both batches are
    /// still open. The value was gone before it, and must not go under it.
    /// </summary>
    [Test]
    public async Task What_a_later_batch_has_removed_does_not_come_back_under_a_change(
        [Values("a value, then a delete", "a delete, then a value", "a value, then a value")] string batches, [Values] bool isChangeOfABatch, [Values] bool hadAmount, [Values(0, 1)] int readLast,
        [Values("opens from the log", "opens from a snapshot that claims less", "is rebuilt", "online snapshot", "is folded")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        if (hadAmount)
            await it.WriteAsync(it.Key, OldAmount);
        var amount = 2;
        foreach (var step in batches.Split(", then "))
        {
            var batch = Guid.NewGuid();
            if (step == "a delete")
                await StageDeleteAsync(it, batch, it.Key);
            else
                await StageWholeCounterAsync(it, batch, amount *= 2);
            await it.CommitAsync(batch);
        }

        var left = batches.EndsWith("delete") ? 0 : amount;
        if (isChangeOfABatch)
        {
            var batch = Guid.NewGuid();
            await StageOnAsync(it.Leaf.Grain, batch, LastAmount, it.Key);
            await it.CommitAsync(batch);
        }
        else
        {
            await it.WriteAsync(it.Key, LastAmount);
        }

        await it.PadAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(left + LastAmount), "the open leaf");
        if (how == "is rebuilt")
            await RebuildAsync(it);
        Assert.That(how == "is rebuilt" ? await it.ReadAsync(it.Key) : how == "is folded" ? await FoldFromStartAsync(it) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(left + LastAmount));
    }

    /// <summary>Two batches are open on the counter at once, and it is changed beside both. The one that was prepared last says what is under the change.</summary>
    [Test]
    public async Task Two_open_batches_that_replace_the_counter_count_in_the_order_they_were_prepared_in(
        [Values("a delete", "a plain value")] string first, [Values("a delete", "a plain value")] string second, [Values] bool secondEndsFirst, [Values] bool changedBetween, [Values] bool opens)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, OldAmount);
        var (a, b) = (await ReplaceAsync(it, first), Guid.NewGuid());
        if (changedBetween)
            await it.WriteAsync(it.Key, 2);
        if (second == "a delete")
            await StageDeleteAsync(it, b, it.Key);
        else
            await StageWholeCounterAsync(it, b, 64);
        await it.WriteAsync(it.Key, BesideAmount);
        foreach (var batch in secondEndsFirst ? new[] { b, a } : [a, b])
            await it.CommitAsync(batch);
        await it.PadAsync();
        Assert.That(opens ? await ReadAfterAsync(it, "opens from the log", it.Key) : await it.ReadAsync(it.Key), Is.EqualTo((second == "a delete" ? 0 : 64) + BesideAmount));
    }

    /// <summary>The list of changes has an end. After that the row is left alone, and nothing is lost.</summary>
    [Test]
    public async Task More_changes_beside_a_batch_than_are_kept_are_not_lost([Values(-1, 0, 1)] int over)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 1);
        var replaces = await ReplaceAsync(it, "a delete");
        var changes = BPlusLeafGrain.MaxChangesBesideBatch + over;
        for (var i = 0; i < changes; i++)
            await it.WriteAsync(it.Key, 1000 + i);
        await it.CommitAsync(replaces);
        var beside = Enumerable.Range(1000, changes).Sum();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(over > 0 ? beside + 1 : beside));
    }
}
