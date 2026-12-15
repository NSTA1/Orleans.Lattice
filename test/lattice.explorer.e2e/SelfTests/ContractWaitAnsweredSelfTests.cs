using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.SelfTests;

/// <summary>
/// The answered-read retry's contract (#6638): a read that fails is recovered and tried again
/// for as long as the cluster keeps answering, past the stall window in all, and fails at the
/// stall window once no recovery is answered, naming the last failure.
/// </summary>
[TestFixture]
[Category("EndToEnd")]
public sealed class ContractWaitAnsweredSelfTests
{
    private static readonly TimeSpan Stall = TimeSpan.FromSeconds(2);

    /// <summary>Failed attempts whose recoveries are answered are retried past the stall window until one succeeds.</summary>
    [Test]
    public async Task Answered_recoveries_keep_a_failing_read_going_past_the_stall_window()
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();
        var attempts = 0;
        var recoveries = 0;

        await ContractWait.UntilAnsweredAsync(
            "the self-test",
            () => Task.FromResult(++attempts > 1 && clock.Elapsed > Stall * 2 ? null : "the cluster did not answer in time"),
            () =>
            {
                recoveries++;
                return Task.FromResult(true);
            },
            Stall,
            TimeSpan.FromMinutes(1));

        Assert.That(clock.Elapsed, Is.GreaterThan(Stall * 2));
        Assert.That(recoveries, Is.EqualTo(attempts - 1));
    }

    /// <summary>A read whose recoveries are never answered fails at the stall window with the read's own failure.</summary>
    [Test]
    public void Unanswered_recoveries_fail_at_the_stall_window()
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();

        var ex = Assert.ThrowsAsync<TimeoutException>(() => ContractWait.UntilAnsweredAsync(
            "the self-test",
            () => Task.FromResult<string?>("the cluster did not answer in time"),
            () => Task.FromResult(false),
            Stall,
            TimeSpan.FromMinutes(1)));

        Assert.That(clock.Elapsed, Is.LessThan(TimeSpan.FromSeconds(30)));
        Assert.That(ex!.Message, Does.Contain("made no progress").And.Contain("0 recoveries answered; the last failure: the cluster did not answer in time"));
    }
}
