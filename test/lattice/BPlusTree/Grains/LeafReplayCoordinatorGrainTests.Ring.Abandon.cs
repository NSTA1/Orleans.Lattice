using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Detectors for abandoned shared page fills. A fill every waiter has given up on
/// runs on, so that slow storage's work is not thrown away (issue #7131), but only until
/// its aging bound: then it is cancelled and forgotten, and whoever waits on it by then
/// reads afresh, since it may never finish (issue #6695).
/// </summary>
public partial class LeafReplayCoordinatorGrainTests
{
    private static readonly TimeSpan AbandonBound = TimeSpan.FromSeconds(10);

    [Test]
    public async Task A_fill_every_waiter_abandoned_is_cancelled_at_its_bound_and_the_next_request_reads_afresh()
    {
        var (grain, log) = RingGrain();
        for (var i = 0; i < 4; i++)
            log.Append(i, "k" + i, 1);
        log.HangingReads = 1;
        grain.PageFillAgingBound = TimeSpan.FromMilliseconds(200);

        await StartAndAbandonAsync(grain, log);
        await WaitUntilAsync(() => Volatile.Read(ref log.CancelledReads) == 1);

        var second = await grain.ReadSliceAsync(-1, 3, 100).WaitAsync(AbandonBound);

        Assert.That(second.Select(e => e.Offset), Is.EqualTo(new long[] { 0, 1, 2, 3 }));
        Assert.That(log.Reads, Is.EqualTo(2), "the second request must issue its own read, not rejoin the abandoned one");
    }

    [Test]
    public async Task A_request_that_joins_a_hanging_fill_others_abandoned_reads_the_page_itself_at_the_bound()
    {
        var (grain, log) = RingGrain();
        for (var i = 0; i < 4; i++)
            log.Append(i, "k" + i, 1);
        log.HangingReads = 1;
        grain.PageFillAgingBound = TimeSpan.FromSeconds(1);

        await StartAndAbandonAsync(grain, log);
        var same = grain.ReadSliceAsync(-1, 3, 100);
        var inside = grain.ReadSliceAsync(1, 3, 100);

        Assert.That((await same.WaitAsync(AbandonBound)).Select(e => e.Offset), Is.EqualTo(new long[] { 0, 1, 2, 3 }));
        Assert.That((await inside.WaitAsync(AbandonBound)).Select(e => e.Offset), Is.EqualTo(new long[] { 2, 3 }));
        Assert.That(log.CancelledReads, Is.EqualTo(1), "the hanging read is cancelled although it was joined again");
    }

    [Test]
    public async Task A_fill_every_waiter_abandoned_serves_the_request_that_comes_while_it_runs()
    {
        var (grain, log) = RingGrain(GatedLog(4));

        await StartAndAbandonAsync(grain, log);
        var second = grain.ReadSliceAsync(-1, 3, 100);
        log.Gate!.SetResult();

        Assert.That((await second.WaitAsync(AbandonBound)).Select(e => e.Offset), Is.EqualTo(new long[] { 0, 1, 2, 3 }));
        Assert.That(log.Reads, Is.EqualTo(1), "the read is not started over");
    }

    [Test]
    public async Task A_fill_that_ends_with_nobody_waiting_still_caches_its_page()
    {
        var (grain, log) = RingGrain(GatedLog(4));

        await StartAndAbandonAsync(grain, log);
        log.Gate!.SetResult();
        await WaitUntilAsync(() => grain.RingForTest!.Pages.Count == 1);

        Assert.That((await grain.ReadSliceAsync(-1, 3, 100)).Select(e => e.Offset), Is.EqualTo(new long[] { 0, 1, 2, 3 }));
        Assert.That(log.Reads, Is.EqualTo(1));
    }

    [Test]
    public async Task A_fill_left_running_does_not_serve_a_partition_that_was_reset_meanwhile()
    {
        var (grain, log) = RingGrain(GatedLog(4));

        await StartAndAbandonAsync(grain, log);
        log.Incarnation++;
        var second = grain.ReadSliceAsync(-1, 3, 100);
        await WaitUntilAsync(() => Volatile.Read(ref log.Reads) == 2);
        log.Gate!.SetResult();

        Assert.That((await second.WaitAsync(AbandonBound)).Select(e => e.Offset), Is.EqualTo(new long[] { 0, 1, 2, 3 }));
        Assert.That(grain.RingForTest!.Pages.Select(p => p.Incarnation), Is.All.EqualTo(log.Incarnation));
    }

    [Test]
    public async Task A_fill_left_running_is_cancelled_when_the_coordinator_closes()
    {
        var (grain, log) = RingGrain();
        log.HangingReads = 1;

        await StartAndAbandonAsync(grain, log);
        Assert.That(log.CancelledReads, Is.Zero, "precondition: the read runs on");
        await ((IGrainBase)grain).OnDeactivateAsync(default, CancellationToken.None);

        await WaitUntilAsync(() => Volatile.Read(ref log.CancelledReads) == 1);
    }

    private static async Task StartAndAbandonAsync(LeafReplayCoordinatorGrain grain, ControlledLog log)
    {
        using var abandoned = new CancellationTokenSource();
        var first = grain.ReadSliceAsync(-1, 3, 100, abandoned.Token);
        await WaitUntilAsync(() => Volatile.Read(ref log.Reads) == 1);
        abandoned.Cancel();
        Assert.That(async () => await first, Throws.InstanceOf<OperationCanceledException>());
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow + AbandonBound;
        while (!condition())
        {
            if (DateTime.UtcNow > deadline)
                Assert.Fail("condition not reached");
            await Task.Delay(10);
        }
    }
}
