using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Two copies of one counter reach the new shard in the wrong order (issue #7036). What only the older
/// one holds was deleted on the old shard before the newer one was made. The leaf does not know the
/// key as a counter until it is increased here.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public Task An_older_copy_adds_nothing_to_the_newer_one(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode, [Values] bool copiedBefore,
        [Values("newer landed", "older logged first, answered last", "newer logged first, older answered last", "older logged and answered first", "newer logged first, older answered first")] string order,
        [Values("no", "between the answers", "afterwards", "under way, lands between", "under way, lands last")] string increased, [ValueSource(nameof(WaysToReadItAgain))] string how) => OneTurnAtATimeAsync(async () =>
    {
        if (increased.StartsWith("under way") && order == "newer landed")
            Assert.Ignore("only one of the copies is under way");
        if (increased.Contains("between") && !order.EndsWith("last"))
            Assert.Ignore("the increase would be joined with the older copy, and the newer one with both");
        var it = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await it.OpenAsync();
        var stamp = await NextStampAsync(it, lagging: false);
        if (copiedBefore)
            await CopyAtAsync(it, mode, 20, Steps(stamp, -2));

        (TaskCompletionSource Answer, Task Call) Begin(int amount, int steps)
        {
            var answer = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
            var call = CopyAtAsync(it, mode, amount, Steps(stamp, steps));
            it.Leaf.Writer!.HoldReplies = null;
            return (answer, call);
        }

        if (order == "newer landed")
        {
            await CopyAtAsync(it, mode, 3, Steps(stamp, 2));
            await CopyAtAsync(it, mode, 1, stamp);
        }
        else
        {
            var olderFirst = order.StartsWith("older");
            var first = olderFirst ? Begin(1, 0) : Begin(3, 2);
            var second = olderFirst ? Begin(3, 2) : Begin(1, 0);
            var (older, newer) = olderFirst ? (first, second) : (second, first);
            var (one, two) = order.EndsWith("last") ? (newer, older) : (older, newer);
            (TaskCompletionSource Answer, Task Call) increase = default;
            if (increased.StartsWith("under way"))
            {
                var answer = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
                increase = (answer, it.WriteAsync(it.Key, 4));
                it.Leaf.Writer!.HoldReplies = null;
            }

            async Task LandAsync()
            {
                increase.Answer!.SetResult();
                await increase.Call!;
            }

            one.Answer.SetResult();
            await one.Call;
            if (increased.EndsWith("lands between"))
                await LandAsync();
            if (increased == "between the answers")
                await it.WriteAsync(it.Key, 4);
            two.Answer.SetResult();
            await two.Call;
            if (increased.EndsWith("lands last"))
                await LandAsync();
        }

        if (increased == "afterwards")
            await it.WriteAsync(it.Key, 4);
        var expected = increased == "no" ? 3 : mode == LatticeMergeMode.GCounter ? 7 : 4;

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        Assert.That(await ReadInThisWayAsync(it, how), Is.EqualTo(expected), how);
    });

    /// <summary>The same for the copies a resize sends, whose rows carry no mark.</summary>
    [Test]
    public Task An_older_copy_of_a_resize_adds_nothing_to_the_newer_one(
        [Values] bool olderLoggedFirst, [Values] bool olderAnsweredFirst, [Values] bool increasedBetween, [ValueSource(nameof(WaysToReadItAgain))] string how) => OneTurnAtATimeAsync(async () =>
    {
        if (increasedBetween && olderAnsweredFirst)
            Assert.Ignore("the increase would be joined with the older copy, and the newer one with both");
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 0, 1) { Undeclared = true };
        await it.OpenAsync();
        var stamp = await NextStampAsync(it, lagging: false);
        async Task CopyAsync(LwwValue<byte[]> row)
        {
            using var join = LatticeCrdtJoinMergeContext.BeginScope();
            await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row });
        }

        var rows = new[] { (await RowOfAnotherShardAsync(it, 1, "older")) with { Timestamp = stamp }, (await RowOfAnotherShardAsync(it, 3, "newer")) with { Timestamp = Steps(stamp, 2) } };
        var answers = new[] { new TaskCompletionSource(), new TaskCompletionSource() };
        var calls = new Task[2];
        foreach (var copy in olderLoggedFirst ? new[] { 0, 1 } : [1, 0])
        {
            it.Leaf.Writer!.HoldReplies = answers[copy];
            calls[copy] = CopyAsync(rows[copy]);
        }

        it.Leaf.Writer!.HoldReplies = null;
        foreach (var copy in olderAnsweredFirst ? new[] { 0, 1 } : [1, 0])
        {
            answers[copy].SetResult();
            await calls[copy];
            if (increasedBetween && copy == 1)
                await it.WriteAsync(it.Key, 4);
        }

        if (!increasedBetween)
            await it.WriteAsync(it.Key, 4);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(7), "the open leaf");
        Assert.That(await ReadInThisWayAsync(it, how), Is.EqualTo(7), how);
    });

    /// <summary>The older copy is in the log, but has not landed when the snapshot is stored and the silo stops.</summary>
    [Test]
    public Task An_older_copy_that_never_landed_adds_nothing([Values] bool olderLoggedFirst, [Values] bool snapshot, [Values] bool increasedLater) => OneTurnAtATimeAsync(async () =>
    {
        const LatticeMergeMode mode = LatticeMergeMode.GCounter;
        var it = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await it.OpenAsync();
        var stamp = await NextStampAsync(it, lagging: false);
        var never = new TaskCompletionSource();
        var newer = new TaskCompletionSource();
        Task? landing = null;
        foreach (var older in new[] { olderLoggedFirst, !olderLoggedFirst })
        {
            it.Leaf.Writer!.HoldReplies = older ? never : newer;
            var call = CopyAtAsync(it, mode, older ? 1 : 3, older ? stamp : Steps(stamp, 2));
            landing = older ? landing : call;
        }

        it.Leaf.Writer!.HoldReplies = null;
        newer.SetResult();
        await landing!;
        await it.WriteAsync(it.Key, 4);
        if (snapshot)
            await StoreSnapshotAsync(it);
        it.Leaf.Crash();

        await it.Leaf.ActivateAsync();
        if (increasedLater)
            await it.WriteAsync(it.Key, 5);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(increasedLater ? 12 : 7));
        Assert.That(await ReadInThisWayAsync(it, "again"), Is.EqualTo(increasedLater ? 12 : 7), "again");
    });

    /// <summary>
    /// The new shard's clock is behind, so its own increase is stamped above the copy it found, but below
    /// two others that are being logged. What replaces the older copy must not remove the increase.
    /// </summary>
    [Test]
    public Task An_increase_stamped_below_two_copies_under_way_counts(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool olderLoggedFirst,
        [Values("increase, newer, older", "newer, increase, older", "newer, older, increase", "older, newer, increase", "older, newer arrives, increase")] string lands,
        [Values] bool increasedAgain, [Values] bool snapshotBeforeIncreaseLands, [ValueSource(nameof(WaysToReadItAgain))] string how) => OneTurnAtATimeAsync(async () =>
    {
        if (snapshotBeforeIncreaseLands && how != "opens from the log")
            Assert.Ignore("it opens from that snapshot");
        var it = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await it.OpenAsync();
        var stamp = await NextStampAsync(it, lagging: true);
        var source = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await source.OpenAsync();
        async Task<LwwValue<byte[]>> RowAsync(int amount, int steps)
        {
            await source.WriteAsync(source.Key, amount);
            return source.Leaf.Grain.EntriesForTest[source.Key] with { Timestamp = Steps(stamp, steps) };
        }

        Task CopyAsync(LwwValue<byte[]> row) => it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row }, isCrossShardMigration: true);
        await CopyAsync(await RowAsync(1, 0));
        var rows = new Dictionary<string, LwwValue<byte[]>> { ["older"] = await RowAsync(2, 10), ["newer"] = await RowAsync(8, 20) };
        var under = new Dictionary<string, (TaskCompletionSource Answer, Task Call)>();
        void Begin(string what, Func<Task> call)
        {
            var answer = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
            under[what] = (answer, call());
            it.Leaf.Writer!.HoldReplies = null;
        }

        var newerArrivesLater = lands.Contains("arrives");
        foreach (var copy in newerArrivesLater ? ["older"] : olderLoggedFirst ? new[] { "older", "newer" } : ["newer", "older"])
            Begin(copy, () => CopyAsync(rows[copy]));
        using (LatticeHlcOverrideContext.With(Steps(stamp, 1)))
            Begin("increase", () => it.WriteAsync(it.Key, 4));
        foreach (var step in lands.Split(", "))
        {
            if (step == "newer arrives")
            {
                await CopyAsync(rows["newer"]);
                continue;
            }

            if (step == "increase" && snapshotBeforeIncreaseLands)
                await StoreSnapshotAsync(it);
            under[step].Answer.SetResult();
            await under[step].Call;
        }

        if (increasedAgain)
            await it.WriteAsync(it.Key, 16);
        var expected = mode == LatticeMergeMode.GCounter ? increasedAgain ? 31 : 15 : await it.ReadAsync(it.Key);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        Assert.That(await ReadInThisWayAsync(it, how), Is.EqualTo(expected), how);
    });

    /// <summary>
    /// The older copy comes only after the counter was increased here (#7061), also when the leaf has
    /// opened again in between, from its log or a snapshot.
    /// </summary>
    [Test]
    public async Task An_older_copy_that_arrives_after_an_increase_adds_nothing(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values("no", "from the log", "from a snapshot")] string opensBetween,
        [Values] bool lagging, [Values] bool newerJoined, [ValueSource(nameof(WaysToReadItAgain))] string how)
    {
        var old = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await old.OpenAsync();
        await old.WriteAsync(old.Key, 2);
        var older = old.Leaf.Grain.EntriesForTest[old.Key];
        await old.DeleteAsync();
        await old.WriteAsync(old.Key, 7);
        var it = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await it.OpenAsync();
        var stamp = await NextStampAsync(it, lagging);
        Task CopyAsync(LwwValue<byte[]> row, int steps) =>
            it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row with { Timestamp = Steps(stamp, steps) } }, isCrossShardMigration: true);
        await CopyAsync(old.Leaf.Grain.EntriesForTest[old.Key], 5);
        await it.WriteAsync(it.Key, 9);
        if (newerJoined)
            await CopyAsync(old.Leaf.Grain.EntriesForTest[old.Key], 7);
        if (opensBetween != "no")
        {
            if (opensBetween == "from a snapshot")
                await StoreSnapshotAsync(it);
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }

        await CopyAsync(older, 0);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(16), "the open leaf");
        Assert.That(await ReadInThisWayAsync(it, how), Is.EqualTo(16), how);
    }

    /// <summary>
    /// A snapshot of v10.6.0 does not say which copy a row contains. The leaf finds it if it still reads
    /// the copy's record. Otherwise an older copy that comes later is joined, as it was there. What was
    /// confirmed here is not lost by it.
    /// </summary>
    [Test]
    public async Task A_snapshot_that_names_no_copies_loses_no_increase([Values] bool coversTheLog, [Values] bool increasedAgain)
    {
        const LatticeMergeMode mode = LatticeMergeMode.GCounter;
        var it = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await it.OpenAsync();
        var stamp = await NextStampAsync(it, lagging: true);
        await CopyAtAsync(it, mode, 8, Steps(stamp, 5));
        await it.WriteAsync(it.Key, 4);
        await StoreSnapshotAsync(it);
        Assert.That(it.Leaf.Stored!.CopiesUnderRows, Contains.Key(it.Key).WithValue(Steps(stamp, 5)));
        it.Leaf.Stored.CopiesUnderRows = null;
        if (coversTheLog)
            it.Leaf.Stored.SnapshotOffset = (it.Leaf.Stored.SnapshotOffsetsByPartition = [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset)])[0];
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        if (increasedAgain)
            await it.WriteAsync(it.Key, 16);

        await CopyAtAsync(it, mode, 2, stamp);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo((increasedAgain ? 28 : 12) + (coversTheLog ? 2 : 0)));
    }

    /// <summary>
    /// A tree that declares its kind of value refuses a caller's delete, so there a newer copy holds all
    /// that an older one does. Copies are joined in every order, and each amount counts once.
    /// </summary>
    [Test]
    public Task Copies_in_a_declared_tree_count_once_in_any_order(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode,
        [Values("older, newer", "newer, older", "newer, increase, older", "both under way, older first", "both under way, newer first")] string order,
        [Values] bool increasedAtTheEnd, [ValueSource(nameof(WaysToReadItAgain))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var old = new DeletedBatchLeaf(mode, range: false, 0, 1);
        await old.OpenAsync();
        await old.WriteAsync(old.Key, 2);
        var older = await old.Leaf.Grain.GetRawEntryAsync(old.Key);
        await old.WriteAsync(old.Key, 4);
        var newer = await old.Leaf.Grain.GetRawEntryAsync(old.Key);
        var it = new DeletedBatchLeaf(mode, range: false, 0, 1);
        await it.OpenAsync();
        Task CopyAsync(LwwValue<byte[]> row) => it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row }, isCrossShardMigration: true);
        var rows = new Dictionary<string, LwwValue<byte[]>> { ["older"] = older!.Value.ToLwwValue(), ["newer"] = newer!.Value.ToLwwValue() };
        if (order.StartsWith("both"))
        {
            var answers = new[] { new TaskCompletionSource(), new TaskCompletionSource() };
            it.Leaf.Writer!.HoldReplies = answers[0];
            var first = CopyAsync(older.Value.ToLwwValue());
            it.Leaf.Writer!.HoldReplies = answers[1];
            var second = CopyAsync(newer.Value.ToLwwValue());
            it.Leaf.Writer!.HoldReplies = null;
            var olderFirst = order.EndsWith("older first");
            answers[olderFirst ? 0 : 1].SetResult();
            await (olderFirst ? first : second);
            await it.WriteAsync(it.Key, 8);
            answers[olderFirst ? 1 : 0].SetResult();
            await Task.WhenAll(first, second);
        }
        else
        {
            foreach (var step in order.Split(", "))
                await (step == "increase" ? it.WriteAsync(it.Key, 8) : CopyAsync(rows[step]));
        }

        if (increasedAtTheEnd)
            await it.WriteAsync(it.Key, 16);
        var expected = 6 + (order.Contains("increase") || order.StartsWith("both") ? 8 : 0) + (increasedAtTheEnd ? 16 : 0);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        Assert.That(await ReadInThisWayAsync(it, how), Is.EqualTo(expected), how);
    });

    /// <summary>
    /// The counter left and came back. What the leaf remembers of the first time refuses no copy of the
    /// second: it was deleted here, or its row is gone, and the new copies count.
    /// </summary>
    [Test]
    public async Task A_copy_of_a_later_move_is_not_refused(
        [Values("deleted here", "deleted there", "moved on")] string story, [Values] bool changedAgain, [ValueSource(nameof(WaysToReadItAgain))] string how)
    {
        const LatticeMergeMode mode = LatticeMergeMode.GCounter;
        var it = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await it.OpenAsync();
        var stamp = await NextStampAsync(it, lagging: true);
        await CopyAtAsync(it, mode, 2, stamp);
        await it.WriteAsync(it.Key, 4);
        var expected = 32;
        if (story == "deleted here")
            await it.DeleteAsync();
        int[] slot = [ShardMap.GetVirtualSlot(it.Key, 16)];
        await it.Leaf.Grain.MarkSlotsMovedAwayAsync(slot, 16);
        if (story == "deleted there")
            await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = LwwValue<byte[]>.Tombstone(Steps(stamp, 10)) }, isCrossShardMigration: true);
        else if (story == "moved on")
            expected += 6;
        await CopyAtAsync(it, mode, 32, Steps(stamp, 20));
        await it.Leaf.Grain.UnmarkSlotsMovedAwayAsync(slot, 16);
        if (changedAgain)
        {
            await it.WriteAsync(it.Key, 64);
            expected += 64;
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        Assert.That(await ReadInThisWayAsync(it, how), Is.EqualTo(expected), how);
    }

    /// <summary>A pass that is repeated brings the same copy, which is no delete.</summary>
    [Test]
    public Task A_copy_that_comes_twice_counts_once([Values] bool increasedBetween, [Values] bool bothUnderWay, [ValueSource(nameof(WaysToReadItAgain))] string how) => OneTurnAtATimeAsync(async () =>
    {
        const LatticeMergeMode mode = LatticeMergeMode.GCounter;
        var it = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await it.OpenAsync();
        var stamp = await NextStampAsync(it, lagging: false);
        var answer = new TaskCompletionSource();
        it.Leaf.Writer!.HoldReplies = bothUnderWay ? answer : null;
        var first = CopyAtAsync(it, mode, 3, stamp);
        it.Leaf.Writer!.HoldReplies = null;
        if (increasedBetween && !bothUnderWay)
            await it.WriteAsync(it.Key, 4);
        await CopyAtAsync(it, mode, 3, stamp);
        if (increasedBetween && bothUnderWay)
            await it.WriteAsync(it.Key, 4);
        answer.SetResult();
        await first;
        var expected = increasedBetween ? 7 : 3;

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        Assert.That(await ReadInThisWayAsync(it, how), Is.EqualTo(expected), how);
    });
}
