using Grpc.Core;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.SelfTests;

/// <summary>
/// A backup posture read waits while the cluster answers it (#6667): a backup store that keeps
/// refusing with back-pressure is answering, so the read outlasts the read interceptor's fixed
/// retries; a read cut off by a deadline is no answer, so it stalls.
/// </summary>
[TestFixture]
[Category("EndToEnd")]
public sealed class ReadWhileAnsweringSelfTests
{
    private static readonly TimeSpan Stall = TimeSpan.FromSeconds(2);

    private static RpcException Busy() =>
        new(new Status(StatusCode.ResourceExhausted, "The backup store is busy."));

    /// <summary>Refusals that together outlast the stall window are answers, and the read returns once one succeeds.</summary>
    [Test]
    public async Task Back_pressure_refusals_past_the_stall_window_are_waited_out()
    {
        var reads = 0;

        var value = await ContractWait.ReadWhileAnsweringAsync(
            "the scope status",
            () => ++reads <= 8 ? throw Busy() : Task.FromResult("registered"),
            Stall,
            TimeSpan.FromMinutes(1));

        Assert.That(value, Is.EqualTo("registered"));
        Assert.That(reads, Is.EqualTo(9));
    }

    /// <summary>A read only ever cut off by a deadline is never answered, so it times out after the stall window.</summary>
    [Test]
    public void A_read_only_ever_cut_off_by_a_deadline_stalls()
    {
        var reads = 0;

        var ex = Assert.ThrowsAsync<TimeoutException>(() => ContractWait.ReadWhileAnsweringAsync<string>(
            "the scope status",
            () =>
            {
                reads++;
                throw new RpcException(new Status(StatusCode.DeadlineExceeded, "the cluster did not answer in time"));
            },
            Stall,
            TimeSpan.FromMinutes(1)));

        Assert.That(ex!.Message, Does.Contain("made no progress"));
        Assert.That(reads, Is.GreaterThan(1));
    }

    /// <summary>A non-transient failure propagates at once, unretried.</summary>
    [Test]
    public void A_non_transient_failure_propagates_at_once()
    {
        var reads = 0;

        var ex = Assert.ThrowsAsync<RpcException>(() => ContractWait.ReadWhileAnsweringAsync<string>(
            "the scope status",
            () =>
            {
                reads++;
                throw new RpcException(new Status(StatusCode.PermissionDenied, "denied"));
            },
            Stall,
            TimeSpan.FromMinutes(1)));

        Assert.That(ex!.StatusCode, Is.EqualTo(StatusCode.PermissionDenied));
        Assert.That(reads, Is.EqualTo(1));
    }

    /// <summary>Refusals do not extend the read past its ceiling.</summary>
    [Test]
    public void Refusals_do_not_outlast_the_ceiling()
    {
        var ex = Assert.ThrowsAsync<TimeoutException>(() => ContractWait.ReadWhileAnsweringAsync<string>(
            "the scope status",
            () => throw Busy(),
            Stall,
            TimeSpan.FromSeconds(3)));

        Assert.That(ex!.Message, Does.Contain("ceiling"));
    }
}
