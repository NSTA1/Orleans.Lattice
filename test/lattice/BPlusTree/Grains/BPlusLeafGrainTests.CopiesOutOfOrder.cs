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
    public async Task An_older_copy_adds_nothing_to_the_newer_one(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode, [Values] bool copiedBefore,
        [Values("newer landed", "older logged first, answered last", "newer logged first, older answered last", "older logged and answered first", "newer logged first, older answered first")] string order,
        [Values("no", "between the answers", "afterwards", "under way, lands between", "under way, lands last")] string increased, [ValueSource(nameof(WaysToReadItAgain))] string how)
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
    }

    /// <summary>The same for the copies a resize sends, whose rows carry no mark.</summary>
    [Test]
    public async Task An_older_copy_of_a_resize_adds_nothing_to_the_newer_one(
        [Values] bool olderLoggedFirst, [Values] bool olderAnsweredFirst, [Values] bool increasedBetween, [ValueSource(nameof(WaysToReadItAgain))] string how)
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
    }

    /// <summary>The older copy is in the log, but has not landed when the snapshot is stored and the silo stops.</summary>
    [Test]
    public async Task An_older_copy_that_never_landed_adds_nothing([Values] bool olderLoggedFirst, [Values] bool snapshot, [Values] bool increasedLater)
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
    }

    /// <summary>A pass that is repeated brings the same copy, which is no delete.</summary>
    [Test]
    public async Task A_copy_that_comes_twice_counts_once([Values] bool increasedBetween, [Values] bool bothUnderWay, [ValueSource(nameof(WaysToReadItAgain))] string how)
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
    }
}
