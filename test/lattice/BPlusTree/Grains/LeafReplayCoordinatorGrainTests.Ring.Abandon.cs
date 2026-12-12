namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Detectors for abandoned shared page fills (issue #6695): a fill every waiter
/// has given up on is cancelled and forgotten, so the next request reads afresh
/// instead of rejoining a read that may never finish.
/// </summary>
public partial class LeafReplayCoordinatorGrainTests
{
    private static readonly TimeSpan AbandonBound = TimeSpan.FromSeconds(10);

    [Test]
    public async Task A_fill_every_waiter_abandoned_is_cancelled_and_the_next_request_reads_afresh()
    {
        var (grain, log) = RingGrain();
        for (var i = 0; i < 4; i++)
            log.Append(i, "k" + i, 1);
        log.HangingReads = 1;

        using var abandoned = new CancellationTokenSource();
        var first = grain.ReadSliceAsync(-1, 3, 100, abandoned.Token);
        await WaitUntilAsync(() => Volatile.Read(ref log.Reads) == 1);
        abandoned.Cancel();

        Assert.That(async () => await first, Throws.InstanceOf<OperationCanceledException>());
        await WaitUntilAsync(() => Volatile.Read(ref log.CancelledReads) == 1);

        var second = await grain.ReadSliceAsync(-1, 3, 100).WaitAsync(AbandonBound);

        Assert.That(second.Select(e => e.Offset), Is.EqualTo(new long[] { 0, 1, 2, 3 }));
        Assert.That(log.Reads, Is.EqualTo(2), "the second request must issue its own read, not rejoin the abandoned one");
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
