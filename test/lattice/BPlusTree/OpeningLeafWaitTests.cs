using System.Diagnostics;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>The pauses and the limit of calls that wait in the router for an opening leaf (issue #7015).</summary>
[TestFixture]
public sealed class OpeningLeafWaitTests
{
    private static readonly TimeSpan Hour = TimeSpan.FromHours(1);

    [Test]
    public void NextPause_doubles_to_its_longest_and_spreads_by_a_quarter()
    {
        for (var pauses = 0; pauses < 100; pauses++)
        {
            var nominal = Math.Min(1000, 100 * Math.Pow(2, pauses));
            Assert.That(OpeningLeafWait.NextPause(pauses, 0).TotalMilliseconds, Is.EqualTo(nominal * 0.75).Within(0.001));
            Assert.That(OpeningLeafWait.NextPause(pauses, 1).TotalMilliseconds, Is.EqualTo(nominal * 1.25).Within(0.001));
        }
    }

    [Test]
    public async Task PauseAsync_counts_a_call_once_and_refuses_above_the_limit()
    {
        var waiters = new OpeningLeafWaiters();
        var calls = Enumerable.Range(0, OpeningLeafWaiters.MaxPerTree).Select(_ => new OpeningLeafWait(waiters, "tree", Hour, Stopwatch.GetTimestamp())).ToList();
        await Task.WhenAll(calls.Select(call => call.PauseAsync(0, CancellationToken.None)));
        await calls[0].PauseAsync(0, CancellationToken.None);
        using var late = new OpeningLeafWait(waiters, "tree", Hour, Stopwatch.GetTimestamp());
        using var elsewhere = new OpeningLeafWait(waiters, "other tree", Hour, Stopwatch.GetTimestamp());

        Assert.That(await late.PauseAsync(0, CancellationToken.None), Is.False);
        Assert.That(await elsewhere.PauseAsync(0, CancellationToken.None), Is.True);
        calls[0].Dispose();
        calls[0].Dispose();
        Assert.That(waiters.WaitingFor("tree"), Is.EqualTo(OpeningLeafWaiters.MaxPerTree - 1));
        Assert.That(await calls[0].PauseAsync(0, CancellationToken.None), Is.False, "the call has ended");
        Assert.That(await late.PauseAsync(0, CancellationToken.None), Is.True);
    }

    [Test]
    public async Task PauseAsync_refuses_when_the_time_is_over()
    {
        using var call = new OpeningLeafWait(null, "tree", TimeSpan.FromSeconds(1), Stopwatch.GetTimestamp() - (2 * Stopwatch.Frequency));
        Assert.That(await call.PauseAsync(0, CancellationToken.None), Is.False);
    }
}