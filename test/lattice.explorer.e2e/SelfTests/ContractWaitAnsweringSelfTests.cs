using Grpc.Core;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.SelfTests;

/// <summary>
/// The answering-work retry's contract (#6642): idempotent work whose pass times out is run again
/// for as long as the cluster keeps answering its calls, past the stall window in all; it fails
/// at the stall window once no call is answered, and fails at once on a non-transient error.
/// </summary>
[TestFixture]
[Category("EndToEnd")]
public sealed class ContractWaitAnsweringSelfTests
{
    private static readonly TimeSpan Stall = TimeSpan.FromSeconds(2);

    private static RpcException Timeout() =>
        new(new Status(StatusCode.DeadlineExceeded, "the cluster did not answer in time"));

    /// <summary>Passes that time out after an answered call are run again past the stall window until one completes.</summary>
    [Test]
    public async Task Answered_calls_keep_a_timing_out_pass_going_past_the_stall_window()
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();
        var passes = 0;

        await ContractWait.WhileAnsweringAsync(
            "the self-test",
            answered =>
            {
                passes++;
                answered();
                return clock.Elapsed > Stall * 2 ? Task.CompletedTask : throw Timeout();
            },
            Stall,
            TimeSpan.FromMinutes(1));

        Assert.That(clock.Elapsed, Is.GreaterThan(Stall * 2));
        Assert.That(passes, Is.GreaterThan(1));
    }

    /// <summary>Passes whose calls are never answered fail at the stall window, naming the last timeout.</summary>
    [Test]
    public void Unanswered_passes_fail_at_the_stall_window()
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();

        var ex = Assert.ThrowsAsync<TimeoutException>(() => ContractWait.WhileAnsweringAsync(
            "the self-test",
            _ => throw Timeout(),
            Stall,
            TimeSpan.FromMinutes(1)));

        Assert.That(clock.Elapsed, Is.LessThan(TimeSpan.FromSeconds(30)));
        Assert.That(ex!.Message, Does.Contain("made no progress").And.Contain("0 calls answered").And.Contain("DeadlineExceeded"));
    }

    /// <summary>A non-transient failure is not retried.</summary>
    [Test]
    public void A_non_transient_failure_fails_the_first_pass()
    {
        var passes = 0;

        var ex = Assert.ThrowsAsync<RpcException>(() => ContractWait.WhileAnsweringAsync(
            "the self-test",
            _ =>
            {
                passes++;
                throw new RpcException(new Status(StatusCode.NotFound, "no such tree"));
            },
            Stall,
            TimeSpan.FromMinutes(1)));

        Assert.That(ex!.StatusCode, Is.EqualTo(StatusCode.NotFound));
        Assert.That(passes, Is.EqualTo(1));
    }
}
