namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Detectors for coalescing overlapping cold-leaf replays (issue #6806): a request
/// whose low bound lies inside an in-flight fill's window waits on that read and
/// takes the suffix past its own offset, instead of issuing an overlapping range
/// read of its own.
/// </summary>
public partial class LeafReplayCoordinatorGrainTests
{
    private static ControlledLog GatedLog(int entries)
    {
        var log = new ControlledLog();
        for (var i = 0; i < entries; i++)
            log.Append(i, "k" + i, (byte)i);
        log.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        return log;
    }

    [Test]
    public async Task Overlapping_cold_replays_of_one_partition_share_one_storage_read()
    {
        var (grain, log) = RingGrain(GatedLog(20));

        var first = grain.ReadSliceAsync(-1, 19, 100);
        await WaitUntilAsync(() => Volatile.Read(ref log.Reads) == 1);
        var froms = new long[] { 2, 5, 9, 14 };
        var others = froms.Select(from => grain.ReadSliceAsync(from, 19, 100)).ToArray();
        log.Gate!.SetResult();

        var slices = await Task.WhenAll(others.Prepend(first)).WaitAsync(AbandonBound);

        Assert.That(log.Reads, Is.EqualTo(1), "five overlapping cold replays issued one range read, not five");
        Assert.That(slices[0].Select(e => e.Offset), Is.EqualTo(Enumerable.Range(0, 20).Select(i => (long)i)));
        for (var i = 0; i < froms.Length; i++)
        {
            Assert.That(slices[i + 1].Select(e => e.Offset), Is.EqualTo(Enumerable.Range((int)froms[i] + 1, 19 - (int)froms[i]).Select(o => (long)o)),
                $"the waiter from {froms[i]} gets exactly its own slice");
            Assert.That(slices[i + 1].Select(e => e.Mutation.Key), Is.EqualTo(slices[i + 1].Select(e => "k" + e.Offset)));
        }
    }

    [Test]
    public async Task A_coalesced_waiter_takes_no_more_than_its_own_budget_or_ceiling()
    {
        var (grain, log) = RingGrain(GatedLog(20));

        var first = grain.ReadSliceAsync(-1, 19, 100);
        await WaitUntilAsync(() => Volatile.Read(ref log.Reads) == 1);
        var bounded = grain.ReadSliceAsync(3, 10, 4);
        log.Gate!.SetResult();
        await first.WaitAsync(AbandonBound);

        var slice = await bounded.WaitAsync(AbandonBound);

        Assert.That(log.Reads, Is.EqualTo(1));
        Assert.That(slice.Select(e => e.Offset), Is.EqualTo(new long[] { 4, 5, 6, 7 }));
    }

    [Test]
    public async Task A_request_beyond_the_in_flight_fills_budget_reads_for_itself()
    {
        var (grain, log) = RingGrain(GatedLog(20));

        var first = grain.ReadSliceAsync(-1, 19, 3);
        await WaitUntilAsync(() => Volatile.Read(ref log.Reads) == 1);
        var beyond = grain.ReadSliceAsync(5, 19, 3);
        await WaitUntilAsync(() => Volatile.Read(ref log.Reads) == 2);
        log.Gate!.SetResult();

        Assert.That((await first.WaitAsync(AbandonBound)).Select(e => e.Offset), Is.EqualTo(new long[] { 0, 1, 2 }));
        Assert.That((await beyond.WaitAsync(AbandonBound)).Select(e => e.Offset), Is.EqualTo(new long[] { 6, 7, 8 }),
            "a fill whose budget ends short of the request's offset cannot serve it");
    }

    [Test]
    public async Task A_waiter_the_shared_read_fell_short_of_still_gets_its_full_slice()
    {
        var (grain, log) = RingGrain(GatedLog(20));

        var first = grain.ReadSliceAsync(-1, 19, 3);
        await WaitUntilAsync(() => Volatile.Read(ref log.Reads) == 1);
        var tail = grain.ReadSliceAsync(1, 19, 3);
        log.Gate!.SetResult();

        Assert.That((await first.WaitAsync(AbandonBound)).Select(e => e.Offset), Is.EqualTo(new long[] { 0, 1, 2 }));
        Assert.That((await tail.WaitAsync(AbandonBound)).Select(e => e.Offset), Is.EqualTo(new long[] { 2, 3, 4 }),
            "a shared page ending inside the request's budget is continued from storage");
    }

    [Test]
    public async Task A_failed_shared_read_fails_every_coalesced_waiter()
    {
        var log = GatedLog(20);
        log.Fault = new InvalidOperationException("storage unavailable");
        var (grain, _) = RingGrain(log);

        var first = grain.ReadSliceAsync(-1, 19, 100);
        await WaitUntilAsync(() => Volatile.Read(ref log.Reads) == 1);
        var waiters = new[] { grain.ReadSliceAsync(3, 19, 100), grain.ReadSliceAsync(8, 19, 100) };
        log.Gate!.SetResult();

        Assert.That(async () => await first.WaitAsync(AbandonBound), Throws.InstanceOf<InvalidOperationException>());
        foreach (var waiter in waiters)
            Assert.That(async () => await waiter.WaitAsync(AbandonBound), Throws.InstanceOf<InvalidOperationException>());
        Assert.That(log.Reads, Is.EqualTo(1), "the waiters observed the shared fault rather than retrying it");
    }

    [Test]
    public async Task A_shared_fill_is_cancelled_only_once_its_coalesced_waiters_also_abandon_it()
    {
        var (grain, log) = RingGrain();
        for (var i = 0; i < 10; i++)
            log.Append(i, "k" + i, 1);
        log.HangingReads = 1;
        grain.PageFillAgingBound = TimeSpan.FromMilliseconds(200);

        using var owner = new CancellationTokenSource();
        using var joiner = new CancellationTokenSource();
        var first = grain.ReadSliceAsync(-1, 9, 100, owner.Token);
        await WaitUntilAsync(() => Volatile.Read(ref log.Reads) == 1);
        var joined = grain.ReadSliceAsync(4, 9, 100, joiner.Token);
        await Task.Delay(50);

        owner.Cancel();
        Assert.That(async () => await first, Throws.InstanceOf<OperationCanceledException>());
        await Task.Delay(50);
        Assert.That(Volatile.Read(ref log.CancelledReads), Is.Zero, "the coalesced waiter still holds the fill");
        Assert.That(log.Reads, Is.EqualTo(1));

        joiner.Cancel();
        Assert.That(async () => await joined, Throws.InstanceOf<OperationCanceledException>());
        await WaitUntilAsync(() => Volatile.Read(ref log.CancelledReads) == 1);
    }
}
