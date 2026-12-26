using System.Reflection;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Testing;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A division that cannot begin yet, because the leaf has to read its log first (issue #7042) or other
/// writes are still under way (issue #5706). The write that made it due may have been the leaf's last:
/// the first leaf of a new shard kept every key of its shard. So the leaf asks again itself.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task Division_that_waits_for_the_log_runs_without_another_write_once_it_is_read([Values] bool asyncSplits)
    {
        var leaf = await LeafWhoseDivisionWaitsForItsLogAsync(asyncSplits);

        await RunLogReadAsync(leaf);
        Assert.That(leaf.Row.HighKeyExclusive, Is.Null, "the read alone does not divide the leaf");
        await ArmedDivisionWatchdog(leaf)!.Turn(CancellationToken.None);

        await leaf.ShardRoot.Received(1).RequestLeafDivisionAsync(Arg.Any<GrainId>(), false);
        Assert.That(await leaf.Grain.CompleteRequestedDivisionAsync(), Is.Not.Null);
        Assert.That(leaf.Row.HighKeyExclusive, Is.Not.Null);
    }

    [Test]
    public async Task Division_that_waits_for_the_log_is_asked_for_with_a_growing_pause_until_it_can_run([Values] bool asyncSplits)
    {
        var leaf = await LeafWhoseDivisionWaitsForItsLogAsync(asyncSplits);
        foreach (var wal in leaf.Wal)
            wal.OnRead = () => throw new IOException("the log does not answer");
        var pauses = new List<TimeSpan>();
        const int Requests = BPlusLeafGrain.MaxDivisionWatchdogRequests + 3;

        for (var request = 0; request < Requests; request++)
        {
            await Assert.ThatAsync(() => RunLogReadAsync(leaf), Throws.TypeOf<IOException>());
            pauses.Add(ArmedDivisionWatchdog(leaf)!.Options.DueTime);
            await ArmedDivisionWatchdog(leaf)!.Turn(CancellationToken.None);
            Assert.That(await leaf.Grain.CompleteRequestedDivisionAsync(), Is.Null, "the leaf still does not know the log");
        }

        Assert.Multiple(() =>
        {
            Assert.That(pauses, Is.Ordered.Ascending);
            Assert.That((pauses[0], pauses[^1]), Is.EqualTo((BPlusLeafGrain.DivisionWatchdogInitialDelay, BPlusLeafGrain.DivisionWatchdogMaxDelay)));
        });

        foreach (var wal in leaf.Wal)
            wal.OnRead = null;
        await RunLogReadAsync(leaf);
        await ArmedDivisionWatchdog(leaf)!.Turn(CancellationToken.None);
        await leaf.ShardRoot.Received(Requests + 1).RequestLeafDivisionAsync(Arg.Any<GrainId>(), false);
        Assert.That(await leaf.Grain.CompleteRequestedDivisionAsync(), Is.Not.Null);
    }

    [Test]
    public async Task Division_that_waits_for_a_write_under_way_runs_without_another_write_once_it_has_ended([Values] bool asyncSplits)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, LogHasBegun = true, MaxLeafKeys = 3, AsyncSplits = asyncSplits, Timers = [] };
        leaf.ShardRoot.RequestLeafDivisionAsync(Arg.Any<GrainId>(), false).Returns(true);
        await leaf.ActivateAsync();
        leaf.Grain.SetMutationDrainDeadlineForTest(TimeSpan.FromMilliseconds(50));
        var append = leaf.Writer!.HoldAppends = new TaskCompletionSource();
        var slow = leaf.Grain.SetAsync("z", [1]);
        leaf.Writer.HoldAppends = null;
        for (var i = 0; i < 4; i++)
            await leaf.Grain.SetAsync($"m{i}", [1]);
        Assert.That(slow.IsCompleted, Is.False, "precondition: the write is under way");
        Assert.That(leaf.Row.HighKeyExclusive, Is.Null, "precondition: the division is put off");

        await ArmedDivisionWatchdog(leaf)!.Turn(CancellationToken.None);
        Assert.That(await leaf.Grain.CompleteRequestedDivisionAsync(), Is.Null, "the write is still under way");
        append.SetResult();
        await slow;
        await ArmedDivisionWatchdog(leaf)!.Turn(CancellationToken.None);

        // With the option off the slow write divides the leaf itself as it ends.
        await leaf.ShardRoot.Received(asyncSplits ? 2 : 1).RequestLeafDivisionAsync(Arg.Any<GrainId>(), false);
        if (asyncSplits)
            Assert.That(await leaf.Grain.CompleteRequestedDivisionAsync(), Is.Not.Null);
        Assert.That(leaf.Row.HighKeyExclusive, Is.Not.Null);
    }

    /// <summary>A leaf that opened on an empty log and has more keys than it may hold, but has not divided.</summary>
    private static async Task<DeferredWorkLeaf> LeafWhoseDivisionWaitsForItsLogAsync(bool asyncSplits)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, MaxLeafKeys = 3, AsyncSplits = asyncSplits, Timers = [] };
        leaf.ShardRoot.RequestLeafDivisionAsync(Arg.Any<GrainId>(), false).Returns(true);
        await leaf.ActivateAsync();
        for (var i = 0; i < 4; i++)
            await leaf.Grain.SetAsync($"m{i}", [1]);

        Assert.That(leaf.Row.HighKeyExclusive, Is.Null, "precondition: the division is put off");
        Assert.That(ArmedDivisionWatchdog(leaf)?.Options.DueTime, Is.EqualTo(BPlusLeafGrain.DivisionWatchdogInitialDelay), "and asked for again");
        return leaf;
    }

    /// <summary>Runs the read of the log that a division which was put off has started.</summary>
    private static async Task RunLogReadAsync(DeferredWorkLeaf leaf)
    {
        var field = typeof(BPlusLeafGrain).GetField("_interleavedTimerDrive", BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.That(field, Is.Not.Null, "_interleavedTimerDrive was renamed; update this fixture.");
        var armed = field!.GetValue(leaf.Grain);
        await leaf.Timers!.Single(t => ReferenceEquals(t.Timer, armed)).Turn(CancellationToken.None);
        Assert.That(leaf.Grain.InterleavedTimerDrivePendingForTest, Is.False, "the read has ended");
    }
}