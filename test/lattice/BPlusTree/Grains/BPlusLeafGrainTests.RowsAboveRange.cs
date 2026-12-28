using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// Issue #7040: a leaf [, m) that opened with the live rows "p" and "t", which an earlier
    /// division moved to its next leaf.
    /// </summary>
    private static async Task<DeferredWorkLeaf> LeafWithRowsAboveItsRangeAsync(bool bulkAppendPending = false, bool hasNext = true, string? nextFrom = "m")
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, Timers = [] };
        leaf.ShardRoot.GetSamplingStatusAsync().Returns(new ShardSamplingStatus { HasPendingBulkOperation = bulkAppendPending });
        await leaf.ActivateAsync();
        foreach (var key in new[] { "a", "c", "e" })
            await leaf.Grain.SetAsync(key, DeferredWorkValue("own"));
        foreach (var key in new[] { "p", "t" })
        {
            leaf.Grain.CacheForTest.StoreRow(key, new LwwValue<byte[]>
            {
                Value = DeferredWorkValue("old"),
                Timestamp = new HybridLogicalClock { WallClockTicks = 100 },
            });
        }

        leaf.State.State.HighKeyExclusive = "m";
        leaf.Sibling.GetKeyRangeAndNextSiblingAsync().Returns(new LeafChainLink { KeyRange = new LeafKeyRange { LowKeyInclusive = nextFrom } });
        leaf.State.State.NextSibling = hasNext ? GrainId.Create("leaf", Guid.NewGuid().ToString("N")) : null;
        return leaf;
    }

    [Test]
    public async Task Raw_read_drops_rows_above_the_range_unless_they_may_be_the_only_copy(
        [Values] bool bulkAppendPending, [Values] bool hasNext)
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync(bulkAppendPending, hasNext);

        var page = await leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();

        var kept = bulkAppendPending || !hasNext;
        Assert.That(page.Entries.Select(e => e.Key), Is.EquivalentTo(kept ? new[] { "a", "c", "e", "p", "t" } : ["a", "c", "e"]));
        Assert.That(leaf.Grain.CacheForTest.ContainsKey("p"), Is.EqualTo(kept));
    }

    /// <summary>
    /// The clean-up asks the shard root first. A leaf that has just opened starts it on a timer, and a scan or a count can
    /// come while it waits for the answer.
    /// </summary>
    [Test]
    public async Task Read_beside_a_running_clean_up_waits_for_it([Values("count", "keys", "entries", "copy")] string read)
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync();
        leaf.State.State.NextLeafBegan = "";
        var answer = new TaskCompletionSource<ShardSamplingStatus>(TaskCreationOptions.RunContinuationsAsynchronously);
        leaf.ShardRoot.GetSamplingStatusAsync().Returns(answer.Task);
        var cleansUp = leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();

        var beside = KeysReadAsync(leaf, read);
        answer.SetResult(new ShardSamplingStatus());

        Assert.That(await beside, Has.Length.EqualTo(3), "only the leaf's own keys");
        await cleansUp;
        await leaf.ShardRoot.Received(1).GetSamplingStatusAsync();
    }

    /// <summary>
    /// The shard root waits for a leaf it has asked to divide or to read, so it must answer meanwhile.
    /// </summary>
    [Test]
    public async Task Leaf_asks_the_shard_only_about_rows_above_its_range_and_never_waits_for_its_turn()
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync();
        leaf.ShardRoot.ClearReceivedCalls();
        (leaf.State.State.HighKeyExclusive, leaf.State.State.NextLeafBegan) = ("z", "");
        await leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();
        await leaf.ShardRoot.DidNotReceive().GetSamplingStatusAsync();

        leaf.State.State.HighKeyExclusive = "m";
        await leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();
        await leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();
        await leaf.ShardRoot.Received(1).GetSamplingStatusAsync();
        Assert.That(typeof(IShardRootGrain).GetMethod(nameof(IShardRootGrain.GetSamplingStatusAsync))!
            .IsDefined(typeof(Orleans.Concurrency.AlwaysInterleaveAttribute), inherit: false), Is.True);
    }

    [Test]
    public async Task Rows_above_the_range_stay_when_the_shard_does_not_answer()
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync();
        leaf.ShardRoot.GetSamplingStatusAsync().Returns<ShardSamplingStatus>(_ => throw new TimeoutException("no answer"));

        await leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();

        Assert.That(leaf.Grain.CacheForTest.ContainsKey("p"), Is.True);
    }

    /// <summary>A damaged chain names a leaf that does not begin at the bound: these rows may be the only copy (issue #7084).</summary>
    [TestCase("p")]
    [TestCase("c")]
    [TestCase(null)]
    public async Task Rows_above_the_range_stay_and_are_not_handed_on_when_the_next_leaf_does_not_begin_at_the_bound(string? nextFrom)
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync(nextFrom: nextFrom);

        await leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();
        await SplitTransferScope.RunAsync(() => leaf.Grain.MergeEntriesAsync(new() { ["q"] = new LwwValue<byte[]> { Value = DeferredWorkValue("late"), Timestamp = new HybridLogicalClock { WallClockTicks = 100 } } }));

        await leaf.Sibling.DidNotReceive().MergeEntriesAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>());
        Assert.That(new[] { "p", "q", "t" }.Where(leaf.Grain.CacheForTest.ContainsKey), Is.EquivalentTo(new[] { "p", "q", "t" }));
    }

    [Test]
    public async Task Late_rows_of_a_division_go_to_the_leaf_that_begins_at_the_bound()
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync();
        var sent = new List<string>();
        leaf.Sibling.MergeEntriesAsync(Arg.Do<Dictionary<string, LwwValue<byte[]>>>(rows => sent.AddRange(rows.Keys))).Returns(Task.CompletedTask);

        await SplitTransferScope.RunAsync(() => leaf.Grain.MergeEntriesAsync(new()
        {
            ["b"] = new LwwValue<byte[]> { Value = DeferredWorkValue("late"), Timestamp = new HybridLogicalClock { WallClockTicks = 100 } },
            ["q"] = new LwwValue<byte[]> { Value = DeferredWorkValue("late"), Timestamp = new HybridLogicalClock { WallClockTicks = 100 } },
        }));

        Assert.That(sent, Is.EqualTo(new[] { "q" }));
        Assert.That((leaf.Grain.CacheForTest.ContainsKey("b"), leaf.Grain.CacheForTest.ContainsKey("q")), Is.EqualTo((true, false)));
    }

    /// <summary>
    /// A bulk append that broke off leaves such rows in the log of a leaf that a later attempt narrows, and the leaf
    /// opens with them. A count or a scan with them is wrong, and a scan then skips the owner's keys before them.
    /// </summary>
    [Test]
    public async Task Counts_and_scans_leave_out_rows_above_the_range([Values("count", "keys", "entries")] string read, [Values] bool bulkAppendPending)
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync(bulkAppendPending);

        Assert.That(await RowsReadAsync(leaf, read), Is.EqualTo(bulkAppendPending ? 5 : 3));
        leaf.ShardRoot.GetSamplingStatusAsync().Returns(new ShardSamplingStatus());
        Assert.That(await RowsReadAsync(leaf, read), Is.EqualTo(3), "once the append has ended");
    }

    /// <summary>The next leaf may itself wait for this one, so a read waits for neither of the two for long.</summary>
    [Test]
    public async Task Count_answers_as_before_when_another_grain_does_not_and_does_not_ask_again_at_once([Values] bool shardAnswers)
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync();
        if (shardAnswers)
            leaf.Sibling.GetKeyRangeAndNextSiblingAsync().Returns(new TaskCompletionSource<LeafChainLink>().Task);
        else
            leaf.ShardRoot.GetSamplingStatusAsync().Returns(new TaskCompletionSource<ShardSamplingStatus>().Task);
        leaf.ShardRoot.ClearReceivedCalls();

        Assert.That(await leaf.Grain.CountAsync().WaitAsync(TimeSpan.FromSeconds(20)), Is.EqualTo(5));
        Assert.That(await leaf.Grain.CountAsync().WaitAsync(TimeSpan.FromSeconds(20)), Is.EqualTo(5));
        await leaf.ShardRoot.Received(1).GetSamplingStatusAsync();
    }

    private static async Task<int> RowsReadAsync(DeferredWorkLeaf leaf, string read) => read switch
    {
        "count" => await leaf.Grain.CountAsync(),
        "keys" => (await leaf.Grain.GetKeysAsync()).Count,
        _ => (await leaf.Grain.GetEntriesAsync()).Count,
    };

    /// <summary>The division that was open when the leaf's silo stopped moves [c, m) and nothing above it.</summary>
    [Test]
    public async Task Resumed_division_sends_no_row_above_the_range_it_had_before([Values] bool bulkAppendPending, [Values] bool shardAnswers)
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync(bulkAppendPending);
        if (!shardAnswers)
            leaf.ShardRoot.GetSamplingStatusAsync().Returns<ShardSamplingStatus>(_ => throw new TimeoutException("no answer"));
        var sent = new List<string>();
        leaf.Sibling.MergeEntriesAsync(Arg.Do<Dictionary<string, LwwValue<byte[]>>>(rows => sent.AddRange(rows.Keys))).Returns(Task.CompletedTask);
        var row = leaf.State.State;
        row.SplitKey = "c";
        row.SplitSiblingId = GrainId.Create("leaf", Guid.NewGuid().ToString("N"));
        row.OldNextSibling = row.NextSibling;
        row.SplitInFlight = true;

        var division = await leaf.Grain.CompleteRequestedDivisionAsync();

        Assert.That(division?.PromotedKey, Is.EqualTo("c"), "precondition: the division was resumed");
        Assert.That(sent, Is.EquivalentTo(new[] { "c", "e" }));
        Assert.That(leaf.Grain.CacheForTest.ContainsKey("p"), Is.EqualTo(bulkAppendPending || !shardAnswers), "a bulk append still hands its rows over itself");
    }

    [Test]
    public async Task Leaf_that_takes_over_an_empty_neighbour_does_not_bring_back_what_was_deleted_there([Values] bool bulkAppendPending)
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync(bulkAppendPending);

        var outcome = await leaf.Grain.TryUnlinkSuccessorAsync(leaf.State.State.NextSibling!.Value, newNext: null, absorbHighKeyExclusive: null);

        Assert.That(outcome, Is.EqualTo(bulkAppendPending ? LeafUnlinkOutcome.DeclinedReclaimPending : LeafUnlinkOutcome.Unlinked));
        Assert.That(leaf.State.State.HighKeyExclusive, Is.EqualTo(bulkAppendPending ? "m" : null));
        Assert.That(await leaf.Grain.CountAsync("m", null), Is.EqualTo(bulkAppendPending ? 2 : 0));
    }

    /// <summary>
    /// v10.6.0 could divide a leaf twice at one key. The second new leaf has an empty range, and what it holds is the
    /// only copy: it hands those rows on, and drops them only once the next leaf has them.
    /// </summary>
    [Test]
    public async Task Leaf_with_an_empty_range_hands_its_rows_on_before_it_drops_them([Values("m", "n")] string low)
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync();
        leaf.State.State.LowKeyInclusive = low;
        var heldWhenSent = false;
        var sent = new List<string>();
        leaf.Sibling.MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>()).Returns(call =>
        {
            sent.AddRange(call.Arg<Dictionary<string, LwwValue<byte[]>>>().Keys);
            heldWhenSent = leaf.Grain.CacheForTest.ContainsKey("p") && leaf.Grain.CacheForTest.ContainsKey("t");
            return (SplitResult?)null;
        });

        await leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();

        Assert.That(sent, Is.EquivalentTo(new[] { "p", "t" }));
        Assert.That(heldWhenSent, Is.True, "still held here while the next leaf logs them");
        Assert.That(leaf.Grain.CacheForTest.ContainsKey("p") || leaf.Grain.CacheForTest.ContainsKey("t"), Is.False);
    }

    [Test]
    public async Task Leaf_with_an_empty_range_keeps_its_rows_while_the_next_leaf_does_not_take_them([Values] bool bulkAppendPending)
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync(bulkAppendPending);
        leaf.State.State.LowKeyInclusive = "m";
        leaf.Sibling.MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>())
            .Returns<SplitResult?>(_ => throw new TimeoutException("no answer"));

        var page = await leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();
        var outcome = await leaf.Grain.TryUnlinkSuccessorAsync(leaf.State.State.NextSibling!.Value, newNext: null, absorbHighKeyExclusive: null);

        Assert.That(page.Entries.Select(e => e.Key), Is.SupersetOf(new[] { "p", "t" }));
        Assert.That(outcome, Is.EqualTo(LeafUnlinkOutcome.DeclinedReclaimPending), "it takes over no range while it holds them");
        Assert.That(leaf.Grain.CacheForTest.ContainsKey("p"), Is.True);
    }

    /// <summary>
    /// The owner would find no row to delete or to compare with, answer so, and get the row afterwards: a deleted key
    /// would be back, or an existing value replaced (issue #7085).
    /// </summary>
    [Test]
    public async Task Leaf_with_an_empty_range_hands_its_rows_on_before_it_passes_on_a_call_that_depends_on_them(
        [Values("delete", "tracked delete", "range delete", "set if version", "set where")] string call, [Values] bool ownerTakesThem)
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync();
        leaf.State.State.LowKeyInclusive = "m";
        leaf.Sibling.MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>())
            .Returns<SplitResult?>(_ => ownerTakesThem ? null : throw new IOException("no answer"));
        leaf.Sibling.ClearReceivedCalls();
        Func<Task> run = call switch
        {
            "delete" => () => leaf.Grain.DeleteAsync("p"),
            "tracked delete" => () => leaf.Grain.DeleteTrackedAsync("p"),
            "range delete" => () => leaf.Grain.DeleteRangeAsync("p", "q"),
            "set if version" => () => leaf.Grain.SetIfVersionAsync("p", DeferredWorkValue("new"), HybridLogicalClock.Zero),
            _ => () => leaf.Grain.SetManyWherePredicateAsync([new("p", DeferredWorkValue("new"))], default),
        };

        if (!ownerTakesThem)
        {
            await Assert.ThatAsync(run, Throws.InstanceOf<TimeoutException>());
        }
        else
        {
            try { await run(); }
            catch (NullReferenceException) { /* The stub's answer to the call that was passed on. */ }
        }

        var calls = leaf.Sibling.ReceivedCalls().Select(c => c.GetMethodInfo().Name).ToList();
        var writes = calls.Where(name => name.StartsWith("Delete", StringComparison.Ordinal) || name.StartsWith("GetOrSet", StringComparison.Ordinal) || name.StartsWith("Set", StringComparison.Ordinal)).ToList();
        Assert.That(leaf.Grain.CacheForTest.ContainsKey("p"), Is.EqualTo(!ownerTakesThem));
        Assert.That(calls, Has.Member(nameof(IBPlusLeafGrain.MergeManyAsync)));
        if (ownerTakesThem && call != "range delete")
            Assert.That(calls.IndexOf(writes[0]), Is.GreaterThan(calls.IndexOf(nameof(IBPlusLeafGrain.MergeManyAsync))));
        else if (!ownerTakesThem)
            Assert.That(writes, Is.Empty, "nothing is passed on");
    }

    /// <summary>Only a range that is empty by both of its bounds, and not while a division is under way.</summary>
    [TestCase("c", "m", false)]
    [TestCase(null, "m", false)]
    [TestCase("m", null, false)]
    [TestCase(null, null, false)]
    [TestCase("m", "m", true)]
    public async Task Leaf_whose_range_is_not_empty_hands_nothing_on(string? low, string? high, bool divides)
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync();
        var row = leaf.State.State;
        (row.LowKeyInclusive, row.HighKeyExclusive) = (low, high);
        row.PrevSibling = GrainId.Create("leaf", Guid.NewGuid().ToString("N"));
        if (divides)
        {
            (row.SplitKey, row.OldNextSibling, row.SplitInFlight) = ("e", row.NextSibling, true);
            row.SplitSiblingId = GrainId.Create("leaf", Guid.NewGuid().ToString("N"));
        }

        await leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();

        await leaf.Sibling.DidNotReceiveWithAnyArgs().MergeManyAsync(default!, default);
    }

    [Test]
    public async Task Leaf_with_an_empty_range_starts_on_its_own_and_tries_again_after_longer_and_longer_waits()
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, Timers = [] };
        (leaf.Row.LowKeyInclusive, leaf.Row.HighKeyExclusive) = ("m", "m");
        leaf.Row.NextSibling = GrainId.Create("leaf", Guid.NewGuid().ToString("N"));
        await leaf.ActivateAsync();
        leaf.Grain.CacheForTest.StoreRow("p", new LwwValue<byte[]> { Value = [1], Timestamp = new HybridLogicalClock { WallClockTicks = 100 } });
        leaf.Sibling.MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>())
            .Returns<SplitResult?>(_ => throw new TimeoutException("no answer"));

        var waits = new List<TimeSpan>();
        for (var i = 0; i < 3; i++)
        {
            var armed = ArmedDivisionWatchdog(leaf);
            Assert.That(armed, Is.Not.Null, $"attempt {i}");
            waits.Add(armed!.Options.DueTime);
            await armed.Turn(CancellationToken.None);
        }

        Assert.That(waits[0], Is.EqualTo(TimeSpan.Zero), "soon after the leaf has opened");
        Assert.That(waits[1], Is.GreaterThanOrEqualTo(TimeSpan.FromSeconds(1)));
        Assert.That(waits[2], Is.GreaterThan(waits[1]));
        Assert.That(leaf.Grain.CacheForTest.ContainsKey("p"), Is.True);

        leaf.Sibling.MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>()).Returns((SplitResult?)null);
        await ArmedDivisionWatchdog(leaf)!.Turn(CancellationToken.None);
        Assert.That(leaf.Grain.CacheForTest.ContainsKey("p"), Is.False);
        Assert.That(ArmedDivisionWatchdog(leaf), Is.Null, "nothing left to do");
    }

    /// <summary>
    /// The leaf [, m) holds "p" and "t", which it has given away. Ended by them, a range delete would leave out the
    /// leaves that own the rest of its range. Rows of its own beyond the range still end it.
    /// </summary>
    [TestCase("c", "n", false)]
    [TestCase("c", "q", false)]
    [TestCase("n", "q", false)]
    [TestCase("c", "m", true)]
    [TestCase("a", "d", true)]
    public async Task Range_delete_is_not_ended_by_rows_above_the_leafs_range(string from, string end, bool isLastLeaf)
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync();
        leaf.ShardRoot.GetSamplingStatusAsync().Returns<ShardSamplingStatus>(_ => throw new TimeoutException("no answer"));

        Assert.That((await leaf.Grain.DeleteRangeAsync(from, end)).PastRange, Is.EqualTo(isLastLeaf));
        Assert.That((await leaf.Grain.DeleteRangeAsync(from, end)).PastRange, Is.EqualTo(isLastLeaf), "with nothing left to delete");
    }

    /// <summary>The shard root may still be opening when the leaf opens, and a tree that is only read by key never asks again.</summary>
    [Test]
    public async Task Leaf_asks_again_on_its_own_whether_rows_above_its_range_may_go()
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync();
        await leaf.Grain.DriveStarvedCheckpointAsync();
        await leaf.Grain.CaptureSnapshotAsync();
        var next = GrainId.Create("leaf", Guid.NewGuid().ToString("N"));
        leaf.EditRow(row => (row.HighKeyExclusive, row.NextSibling) = ("m", next));
        var answers = false;
        leaf.ShardRoot.GetSamplingStatusAsync().Returns<ShardSamplingStatus>(_ => answers ? new ShardSamplingStatus() : throw new TimeoutException("no answer"));
        leaf.Crash();
        await leaf.ActivateAsync();
        Assert.That(leaf.Grain.CacheForTest.ContainsKey("p"), Is.True, "precondition: the leaf has opened with them");

        for (var i = 0; i < 2; i++)
            await ArmedDivisionWatchdog(leaf)!.Turn(CancellationToken.None);
        Assert.That(leaf.Grain.CacheForTest.ContainsKey("p"), Is.True);
        Assert.That(ArmedDivisionWatchdog(leaf)?.Options.DueTime, Is.GreaterThan(TimeSpan.FromSeconds(1)), "later each time");

        answers = true;
        await ArmedDivisionWatchdog(leaf)!.Turn(CancellationToken.None);
        Assert.That(leaf.Grain.CacheForTest.ContainsKey("p"), Is.False);
        Assert.That(ArmedDivisionWatchdog(leaf), Is.Null, "nothing left to do");
    }

    /// <summary>The same timer sees to divisions. A leaf that is merely over its limit still waits for a write.</summary>
    [Test]
    public async Task Leaf_over_its_limit_drops_rows_above_its_range_and_does_not_divide()
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync();
        for (var i = 0; i < leaf.MaxLeafKeys; i++)
            leaf.Grain.CacheForTest.StoreRow($"b{i:D3}", LwwValue<byte[]>.Create([1], At(100)));
        await leaf.Grain.DriveStarvedCheckpointAsync();
        await leaf.Grain.CaptureSnapshotAsync();
        leaf.EditRow(row => (row.HighKeyExclusive, row.NextSibling) = ("m", GrainId.Create("leaf", Guid.NewGuid().ToString("N"))));
        leaf.Crash();
        await leaf.ActivateAsync();

        await ArmedDivisionWatchdog(leaf)!.Turn(CancellationToken.None);

        Assert.That(leaf.Grain.CacheForTest.ContainsKey("p"), Is.False);
        Assert.That(leaf.Grain.CacheForTest.Count, Is.GreaterThan(leaf.MaxLeafKeys), "precondition");
        await leaf.ShardRoot.DidNotReceiveWithAnyArgs().RequestLeafDivisionAsync(default, default);
        Assert.That(ArmedDivisionWatchdog(leaf), Is.Null);
    }

    [Test]
    public async Task Leaf_stops_asking_whether_rows_above_its_range_may_go_when_nobody_ever_says()
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync();
        await leaf.Grain.DriveStarvedCheckpointAsync();
        await leaf.Grain.CaptureSnapshotAsync();
        leaf.EditRow(row => (row.HighKeyExclusive, row.NextSibling) = ("m", GrainId.Create("leaf", Guid.NewGuid().ToString("N"))));
        leaf.ShardRoot.GetSamplingStatusAsync().Returns<ShardSamplingStatus>(_ => throw new TimeoutException("no answer"));
        leaf.Crash();
        await leaf.ActivateAsync();

        var asked = 0;
        for (; asked < 40 && ArmedDivisionWatchdog(leaf) is { } armed; asked++)
            await armed.Turn(CancellationToken.None);

        Assert.That(asked, Is.EqualTo(BPlusLeafGrain.MaxDivisionWatchdogRequests + 1));
        Assert.That(leaf.Grain.CacheForTest.ContainsKey("p"), Is.True);
    }

    /// <summary>A leaf that opens again from a snapshot with these rows would hand them on again, whatever became of them since.</summary>
    [Test]
    public async Task Leaf_with_an_empty_range_stores_a_snapshot_without_the_rows_it_has_handed_on()
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync();
        await leaf.Grain.DriveStarvedCheckpointAsync();
        await leaf.Grain.CaptureSnapshotAsync();
        Assert.That(StoredKeys(leaf), Does.Contain("p"), "precondition: the rows are stored");
        leaf.State.State.LowKeyInclusive = "m";

        await leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();

        Assert.That(StoredKeys(leaf), Has.No.Member("p").And.No.Member("t"));
    }

    private static List<string> StoredKeys(DeferredWorkLeaf leaf)
    {
        var keys = new List<string>();
        foreach (var row in leaf.Stored!.EnumerateRows())
            keys.Add(row.Key);
        return keys;
    }

    /// <summary>No position in the log moves with the hand-over, so nothing else would store another snapshot.</summary>
    [Test]
    public async Task Leaf_with_an_empty_range_stores_that_snapshot_later_if_the_store_did_not_keep_it(
        [Values("declined", "failed", "one from before was under way")] string first, [Values("timer", "closing")] string then)
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync();
        await leaf.Grain.DriveStarvedCheckpointAsync();
        await leaf.Grain.CaptureSnapshotAsync();
        leaf.State.State.LowKeyInclusive = "m";
        await leaf.Grain.SetPrevSiblingAsync(GrainId.Create("leaf", Guid.NewGuid().ToString("N")));
        if (first == "one from before was under way")
        {
            var held = new TaskCompletionSource();
            leaf.HoldSave = () => held.Task;
            var earlier = leaf.Grain.CaptureSnapshotAsync();
            await leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();
            leaf.HoldSave = null;
            held.SetResult();
            await earlier;
        }
        else
        {
            leaf.OnSave = _ => first == "failed" ? throw new IOException("not saved") : LeafSnapshotSaveOutcome.Declined;
            await leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();
        }

        Assert.That(leaf.Grain.CacheForTest.ContainsKey("p"), Is.False, "precondition: handed on");
        Assert.That(StoredKeys(leaf), Does.Contain("p"), "precondition: the stored snapshot still has the row");
        if (then == "timer")
        {
            if (first != "one from before was under way")
            {
                await ArmedDivisionWatchdog(leaf)!.Turn(CancellationToken.None);
                Assert.That(StoredKeys(leaf), Does.Contain("p"), "precondition: the store still keeps none");
            }

            leaf.OnSave = null;
            await ArmedDivisionWatchdog(leaf)!.Turn(CancellationToken.None);
            Assert.That(ArmedDivisionWatchdog(leaf), Is.Null, "nothing left to do");
        }
        else
        {
            leaf.OnSave = null;
            await leaf.RestartAsync(cleanly: true);
        }

        Assert.That(StoredKeys(leaf), Has.No.Member("p").And.No.Member("t"));
    }

    /// <summary>The timer serves both, so the end of a division must not stop the attempts to store the hand-over.</summary>
    [Test]
    public async Task Leaf_with_a_hand_over_to_store_keeps_trying_when_a_division_request_ends()
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync();
        await leaf.Grain.DriveStarvedCheckpointAsync();
        await leaf.Grain.CaptureSnapshotAsync();
        leaf.State.State.LowKeyInclusive = "m";
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        await leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();
        leaf.OnSave = null;

        await leaf.Grain.CompleteRequestedDivisionAsync();
        await ArmedDivisionWatchdog(leaf)!.Turn(CancellationToken.None);

        Assert.That(StoredKeys(leaf), Has.No.Member("p"));
    }

    [Test]
    public async Task Leaf_with_an_empty_range_hands_its_rows_on_once_for_two_callers()
    {
        var leaf = await LeafWithRowsAboveItsRangeAsync();
        leaf.State.State.LowKeyInclusive = "m";
        var taken = new TaskCompletionSource<SplitResult?>();
        leaf.Sibling.MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>()).Returns(taken.Task);
        leaf.Sibling.DeleteTrackedAsync("p").Returns(new LeafDeleteResult { Deleted = true });

        var read = leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();
        var delete = leaf.Grain.DeleteTrackedAsync("p");
        await Task.Delay(50);
        Assert.That(delete.IsCompleted, Is.False, "it waits for the hand-over under way");
        taken.SetResult(null);
        await Task.WhenAll(read, delete);

        await leaf.Sibling.Received(1).MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>());
    }

    /// <summary>
    /// An owner that does not know its row is a counter would keep only the newer row, so the leaf joins them before it
    /// sends. One that knows joins itself, because it also knows which deletes lie under its row.
    /// </summary>
    [TestCase(null, 6)]
    [TestCase(LatticeMergeMode.GCounter, 1)]
    public async Task Counter_of_a_leaf_with_an_empty_range_is_joined_for_an_owner_that_does_not_know_it(LatticeMergeMode? ownerKnows, int amount)
    {
        var leaf = await LeafWithACounterAboveItsEmptyRangeAsync();
        leaf.Sibling.GetRawEntryAsync("p").Returns(new LwwEntry("p", LwwValue<byte[]>.Create(GCounterState(("a", 5)), At(200)), ownerKnows));

        var sent = await SentRowAsync(leaf);

        Assert.That(JsonLatticeSerializer<GCounter>.Default.Deserialize(sent.Value!).Value, Is.EqualTo(amount));
        Assert.That(sent.Timestamp, Is.EqualTo(ownerKnows is null ? At(200) with { Counter = 1 } : At(100)), "a later delete at the owner stays the newer one");
    }

    [Test]
    public async Task Counter_of_a_leaf_with_an_empty_range_goes_as_it_is_to_an_owner_that_holds_a_plain_value()
    {
        var leaf = await LeafWithACounterAboveItsEmptyRangeAsync();
        leaf.Sibling.GetRawEntryAsync("p").Returns(new LwwEntry("p", LwwValue<byte[]>.Create([1, 2, 3], At(200))));

        Assert.That((await SentRowAsync(leaf)).Timestamp, Is.EqualTo(At(100)));
    }

    private static HybridLogicalClock At(long ticks) => new() { WallClockTicks = ticks };

    private static async Task<DeferredWorkLeaf> LeafWithACounterAboveItsEmptyRangeAsync()
    {
        var shapes = new CrdtShapeRegistry();
        shapes.Register(MaterialiserTreeId, CrdtShape.ForGCounter());
        var leaf = new DeferredWorkLeaf { WritesLog = true, Shapes = shapes };
        await leaf.ActivateAsync();
        leaf.Grain.CacheForTest.StoreRow("p", LwwValue<byte[]>.Create(GCounterState(("b", 1)), At(100)));
        leaf.Grain.CacheForTest.SetMergeMode("p", LatticeMergeMode.GCounter);
        (leaf.State.State.LowKeyInclusive, leaf.State.State.HighKeyExclusive) = ("m", "m");
        leaf.State.State.NextSibling = GrainId.Create("leaf", Guid.NewGuid().ToString("N"));
        return leaf;
    }

    private static async Task<LwwValue<byte[]>> SentRowAsync(DeferredWorkLeaf leaf)
    {
        LwwValue<byte[]>? sent = null;
        leaf.Sibling.MergeManyAsync(Arg.Do<Dictionary<string, LwwValue<byte[]>>>(rows => sent = rows["p"]), Arg.Any<bool>()).Returns((SplitResult?)null);
        await leaf.Grain.GetLiveRawEntriesAndNextSiblingAsync();
        Assert.That(leaf.Grain.CacheForTest.ContainsKey("p"), Is.False);
        return sent!.Value;
    }
}
