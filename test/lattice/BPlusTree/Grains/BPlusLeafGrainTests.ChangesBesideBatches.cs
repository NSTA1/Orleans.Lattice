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

    private const string HoldsPlainValues = "the tree declares plain values";

    /// <summary>The change was staged while the counter held <see cref="OldAmount"/>. Its whole value counts only where the tree declares plain values.</summary>
    private static Task StageChangeAsync(DeletedBatchLeaf it, Guid batch, string part) =>
        part == HoldsPlainValues ? StageWithWholeAsync(it, batch, 64, OldAmount + 64) : StageOnAsync(it.Leaf.Grain, batch, 64, it.Key);

    private static DeletedBatchLeaf LeafWith(string part) => part switch
    {
        "the tree is replicated" => new(LatticeMergeMode.GCounter, false, 1, 0) { ClusterId = "east" },
        "the tree declares its kind" => new(LatticeMergeMode.GCounter, false, 1, 0),
        HoldsPlainValues => new(LatticeMergeMode.GCounter, false, 1, 0) { ReplicatedIn = "east" },
        _ => new(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true },
    };

    /// <summary>
    /// The batch's delete or value has its stamp, and the leaf waits for its log. What gets into the row meanwhile lies above that stamp, and
    /// the leaf does not hold the prepare yet. The batch counts all the same.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_or_value_counts_although_the_counter_is_changed_while_its_prepare_is_logged(
        [Values("a delete", "a plain value")] string with, [Values("a write", "a batch", "a batch prepared before", "a batch prepared before, and a write")] string beside,
        [Values] bool hasLanded, [Values] bool inOneCall, [Values] bool isReplicated, [Values("open", "opens from the log", "opens from a snapshot", "is rebuilt")] string how)
    {
        if (isReplicated && (with != "a delete" || beside != "a batch prepared before"))
            Assert.Ignore("Each cluster would decide this for itself (issue #7192).");
        var it = isReplicated ? new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { ReplicatedIn = "east" }
            : new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, OldAmount);
        var (earlier, replaces) = (Guid.NewGuid(), Guid.NewGuid());
        if (beside.StartsWith("a batch prepared before"))
            await StageOnAsync(it.Leaf.Grain, earlier, 2, it.Key);
        var held = new TaskCompletionSource();
        (it.Leaf.Writer!.HoldReplies, it.Leaf.Writer.HoldAppends) = (hasLanded ? held : null, hasLanded ? null : held);
        var logging = StageAsync();
        (it.Leaf.Writer.HoldReplies, it.Leaf.Writer.HoldAppends) = (null, null);
        Assert.That(logging.IsCompleted, Is.False, "precondition: the prepare is being logged");
        var expected = with == "a delete" ? 0 : PlainAmount;
        if (beside.StartsWith("a batch prepared before"))
            await it.CommitAsync(earlier);
        if (beside.EndsWith("a write"))
        {
            await it.WriteAsync(it.Key, BesideAmount);
            expected += BesideAmount;
        }

        if (beside == "a batch")
        {
            var batch = Guid.NewGuid();
            await StageOnAsync(it.Leaf.Grain, batch, 64, it.Key);
            await it.CommitAsync(batch);
            expected += 64;
        }

        held.SetResult();
        await logging;
        await it.CommitAsync(replaces);

        Assert.That(await it.ReadAsync(it.Key) ?? 0, Is.EqualTo(expected), "at once");
        await it.PadAsync();
        if (how == "is rebuilt")
            await RebuildAsync(it);
        Assert.That((how is "open" or "is rebuilt" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key)) ?? 0, Is.EqualTo(expected), how);

        async Task StageAsync()
        {
            if (!inOneCall)
            {
                if (with == "a delete")
                    await StageDeleteAsync(it, replaces, it.Key);
                else
                    await StageWholeCounterAsync(it, replaces, PlainAmount);
                return;
            }

            using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
            using var deletes = LatticeAtomicBatchContext.With((2, 0), null, null, with == "a delete" ? new HashSet<string> { it.Key } : null);
            await PrepareAsync(it.Leaf.Grain, replaces, GCounterState(($"r{PlainAmount}", PlainAmount)), it.Key, DeferredWorkKey(1, 41));
        }
    }

    /// <summary>
    /// The prepare is not logged, or it is and the answer is lost. Either way it is made again with a newer stamp, and what was changed before
    /// that came first, for the open leaf and for one that opens. Also if both prepares are on their way at once.
    /// </summary>
    [Test]
    public async Task A_change_beside_a_prepare_that_is_made_again_goes_with_what_was_there(
        [Values("a delete", "a plain value")] string with, [Values("is not logged", "is logged and the answer is lost", "is still on its way", "is still on its way, and fails")] string first,
        [Values] bool changedAfter, [Values("open", "opens from the log", "is rebuilt")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, OldAmount);
        var replaces = Guid.NewGuid();
        var held = new TaskCompletionSource();
        var hasLanded = first != "is not logged" && !first.EndsWith("fails");
        (it.Leaf.Writer!.HoldReplies, it.Leaf.Writer.HoldAppends) = (hasLanded ? held : null, hasLanded ? null : held);
        var logging = StageAsync();
        (it.Leaf.Writer.HoldReplies, it.Leaf.Writer.HoldAppends) = (null, null);
        await it.WriteAsync(it.Key, BesideAmount);
        if (!first.StartsWith("is still"))
            await FailAsync();
        await StageAsync();
        if (changedAfter)
            await it.WriteAsync(it.Key, LastAmount);
        if (first.EndsWith("fails"))
        {
            await FailAsync();
        }
        else if (first == "is still on its way")
        {
            held.SetResult();
            await logging;
        }

        await it.CommitAsync(replaces);

        var expected = (changedAfter ? LastAmount : 0) + (with == "a delete" ? 0 : PlainAmount);
        Assert.That(await it.ReadAsync(it.Key) ?? 0, Is.EqualTo(expected), "at once");
        await it.PadAsync();
        if (how == "is rebuilt")
            await RebuildAsync(it);
        Assert.That((how == "opens from the log" ? await ReadAfterAsync(it, how, it.Key) : await it.ReadAsync(it.Key)) ?? 0, Is.EqualTo(expected), how);

        Task StageAsync() => with == "a delete" ? StageDeleteAsync(it, replaces, it.Key) : StageWholeCounterAsync(it, replaces, PlainAmount);

        async Task FailAsync()
        {
            held.SetException(new TimeoutException("no answer"));
            await Assert.ThatAsync(async () => await logging, Throws.InstanceOf<TimeoutException>());
        }
    }

    /// <summary>The leaf divides while the delete's prepare is on its way to the log, and an older change ends before that. The new leaf deletes the counter all the same.</summary>
    [Test]
    public async Task A_batchs_delete_finds_the_counter_on_the_new_leaf_if_the_old_one_divides_while_its_prepare_is_logged([Values] bool hasLanded, [Values] bool opensAgain)
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        await pair.Donor.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8));
        var (change, deletes) = (Guid.NewGuid(), Guid.NewGuid());
        await StageOnAsync(pair.Donor.Grain, change, 2, key);
        var held = new TaskCompletionSource();
        (pair.Donor.Writer!.HoldReplies, pair.Donor.Writer.HoldAppends) = (hasLanded ? held : null, hasLanded ? null : held);
        var logging = StageOnAsync(pair.Donor.Grain, deletes, null, key);
        (pair.Donor.Writer.HoldReplies, pair.Donor.Writer.HoldAppends) = (null, null);
        decided.Add(change);
        await pair.Donor.Grain.ApplyTxTerminalAsync(change, committed: true);
        var dividing = pair.DivideAsync();
        held.SetResult();
        await logging;
        await dividing;
        Assert.That(string.CompareOrdinal(key, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: the counter has moved");

        decided.Add(deletes);
        await pair.Donor.Grain.ApplyTxTerminalAsync(deletes, committed: true);

        Assert.That(await ReadCounterAsync(pair.Born.Grain, key), Is.Null, "the running leaf");
        if (!opensAgain)
            return;
        pair.Born.Crash();
        await pair.Born.ActivateAsync();
        Assert.That(await ReadCounterAsync(pair.Born.Grain, key), Is.Null, "after it opened again");
    }

    /// <summary>
    /// An open leaf reads its log again if its stored position is behind. That stores the row anew without changing it, and the batch's end
    /// finds what it would have found without. Also if it does so more often than there is room for changes beside the batch.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_or_value_counts_although_the_open_leaf_reads_its_log_again_before_the_batch_ends(
        [Values("a delete", "a plain value")] string with, [Values("a write", "a batch", "two writes and a batch")] string beside, [Values(1, 80)] int times,
        [Values("a value", "a batch's value", "changes")] string before, [Values] bool changedAfter)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true, Cap = 0 };
        await it.OpenAsync();
        it.Leaf.OnSave = static _ => LeafSnapshotSaveOutcome.Declined;
        // It holds the position back.
        await StageOnAsync(it.Leaf.Grain, Guid.NewGuid(), 1, DeferredWorkKey(1, 30));
        await it.WriteAsync(it.Key, OldAmount);
        if (before == "a value")
            await it.Leaf.Grain.SetAsync(it.Key, GCounterState(("r2", 2)));
        if (before == "a batch's value")
            await it.CommitAsync(await ReplaceAsync(it, "a plain value"));
        await it.WriteAsync(it.Key, 16);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        var replaces = Guid.NewGuid();
        if (with == "a delete")
            await StageDeleteAsync(it, replaces, it.Key);
        else
            await StageWholeCounterAsync(it, replaces, 256);
        var expected = with == "a delete" ? 0 : 256;
        if (beside != "a batch")
        {
            await it.WriteAsync(it.Key, BesideAmount);
            expected += BesideAmount;
        }

        if (beside.EndsWith("batch"))
        {
            var batch = Guid.NewGuid();
            await StageOnAsync(it.Leaf.Grain, batch, 64, it.Key);
            await it.CommitAsync(batch);
            expected += 64;
        }

        if (beside.StartsWith("two"))
        {
            await it.WriteAsync(it.Key, 128);
            expected += 128;
        }

        for (var i = 0; i < times; i++)
            await it.Leaf.Grain.DriveStarvedCheckpointAsync();
        if (changedAfter)
        {
            await it.WriteAsync(it.Key, LastAmount);
            expected += LastAmount;
        }

        await it.CommitAsync(replaces);

        Assert.That(await it.ReadAsync(it.Key) ?? 0, Is.EqualTo(expected));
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
                await StoreSnapshotBesideBatchAsync(it);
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
        // The row is older than the batch as long as nobody has changed the key beside it. So is all that a copy with the row's stamp brings, and it goes with the row.
        var isCopyOlder = way == "a shard's copy with the row's stamp that adds something" && !changedBefore && kept.Remove(16);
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
            Assert.That(isCopyOlder ? now & (16 | OldAmount) : 0, Is.Zero, $"{when}: replaced, and still in {now}");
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
        ["the tree is replicated", "the tree declares its kind", "the older amount is theirs", "the batch is theirs", "the change is theirs", "the batch's change is theirs", "all is theirs"];

    /// <summary>
    /// Another cluster may have a part in it. The row is left alone if the tree is replicated or the batch is the other's, as each cluster would decide
    /// for itself and they could differ for good. The documentation says so.
    /// </summary>
    [Test]
    public async Task A_batch_that_replaces_the_counter_leaves_a_row_alone_that_another_cluster_has_a_part_in(
        [Values("a delete", "a plain value")] string with, [ValueSource(nameof(PartsOfAnotherCluster))] string part, [Values] bool changedBefore,
        [Values("open", "opens from the log", "opens from a snapshot", "online snapshot")] string how)
    {
        var it = part switch
        {
            "the tree is replicated" => new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { ReplicatedIn = "east" },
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
        // In a tree that is not replicated only the batch itself has to be this cluster's.
        var isReplaced = part is "the older amount is theirs" or "the change is theirs" or "the batch's change is theirs";
        Assert.That(how == "open" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key),
            Is.EqualTo((isReplaced ? with == "a delete" ? 0 : PlainAmount : OldAmount) + BesideAmount + (changedBefore ? 2 : 0)));

        async Task FromAsync(string what, Func<Task> does)
        {
            using var origin = LatticeOriginContext.With(part == $"{what} is theirs" || part == "all is theirs" ? "west" : null);
            await does();
        }
    }

    /// <summary>
    /// The tree is enrolled for replication after the batch, or taken out of it, while the batch is open or after it has ended. An opening finds what the running
    /// leaf had.
    /// </summary>
    [Test]
    public async Task An_opening_finds_what_the_leaf_had_when_the_cluster_begins_to_replicate_or_stops(
        [Values("a delete", "a plain value")] string with, [Values] bool begins, [Values] bool isBatchOpen, [Values] bool changedAgain, [Values] bool fromSnapshot)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        (it.Leaf.ClusterId, it.Leaf.MergeMode) = begins ? (string.Empty, (LatticeMergeMode?)null) : ("east", LatticeMergeMode.LwwRegister);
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
                await StoreSnapshotBesideBatchAsync(it);
            it.Leaf.Crash();
            (it.Leaf.ClusterId, it.Leaf.MergeMode) = begins ? ("east", LatticeMergeMode.LwwRegister) : (string.Empty, (LatticeMergeMode?)null);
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

    /// <summary>Many changes are kept as their sum.</summary>
    [Test]
    public async Task More_changes_beside_a_batch_than_are_kept_singly_are_not_lost([Values(-1, 0, 1)] int over)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 1);
        var replaces = await ReplaceAsync(it, "a delete");
        var changes = BPlusLeafGrain.MaxChangesBesideBatch + over;
        for (var i = 0; i < changes; i++)
            await it.WriteAsync(it.Key, 1000 + i);
        await it.CommitAsync(replaces);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(Enumerable.Range(1000, changes).Sum()));
    }
}
