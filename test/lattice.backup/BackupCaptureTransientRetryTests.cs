namespace Orleans.Lattice.Backup.Tests;

/// <summary>
/// Unit coverage for <see cref="BackupCaptureTransientRetry"/>, the bounded retry
/// that keeps a transient timeout on an idempotent capture read from ending the
/// capture terminally (issues #6352, #6357, #6359, #6374).
/// </summary>
[TestFixture]
public sealed class BackupCaptureTransientRetryTests
{
    private static readonly TimeSpan[] TwoRetries = [TimeSpan.Zero, TimeSpan.Zero];

    [Test]
    public async Task RunAsync_returns_the_result_after_a_transient_timeout()
    {
        var calls = 0;

        var result = await BackupCaptureTransientRetry.RunAsync(
            () => ++calls == 1 ? Task.FromException<int>(new TimeoutException()) : Task.FromResult(42),
            TwoRetries, logger: null, "op", CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(result, Is.EqualTo(42));
            Assert.That(calls, Is.EqualTo(2));
        });
    }

    [Test]
    public void RunAsync_rethrows_the_last_timeout_once_the_budget_is_spent()
    {
        var calls = 0;
        TimeoutException? last = null;

        var actual = Assert.ThrowsAsync<TimeoutException>(() => BackupCaptureTransientRetry.RunAsync<int>(
            () =>
            {
                calls++;
                last = new TimeoutException($"attempt {calls}");
                return Task.FromException<int>(last);
            },
            TwoRetries, logger: null, "op", CancellationToken.None));

        Assert.Multiple(() =>
        {
            Assert.That(calls, Is.EqualTo(TwoRetries.Length + 1));
            Assert.That(actual, Is.SameAs(last));
        });
    }

    [Test]
    public void RunAsync_propagates_a_non_transient_fault_without_retrying()
    {
        var calls = 0;

        Assert.ThrowsAsync<InvalidOperationException>(() => BackupCaptureTransientRetry.RunAsync<int>(
            () =>
            {
                calls++;
                return Task.FromException<int>(new InvalidOperationException());
            },
            TwoRetries, logger: null, "op", CancellationToken.None));

        Assert.That(calls, Is.EqualTo(1));
    }

    [Test]
    public void RunAsync_does_not_retry_once_cancellation_is_requested()
    {
        using var cts = new CancellationTokenSource();
        var calls = 0;

        Assert.ThrowsAsync<TimeoutException>(() => BackupCaptureTransientRetry.RunAsync<int>(
            () =>
            {
                calls++;
                cts.Cancel();
                return Task.FromException<int>(new TimeoutException());
            },
            TwoRetries, logger: null, "op", cts.Token));

        Assert.That(calls, Is.EqualTo(1));
    }

    [Test]
    public void RunAsync_rejects_null_arguments()
    {
        Assert.Multiple(() =>
        {
            Assert.ThrowsAsync<ArgumentNullException>(() => BackupCaptureTransientRetry.RunAsync<int>(
                null!, TwoRetries, logger: null, "op", CancellationToken.None));
            Assert.ThrowsAsync<ArgumentNullException>(() => BackupCaptureTransientRetry.RunAsync(
                () => Task.FromResult(1), null!, logger: null, "op", CancellationToken.None));
        });
    }

    [Test]
    public async Task RunAsync_retries_a_replay_permit_refusal_on_its_own_budget()
    {
        var calls = 0;

        var result = await BackupCaptureTransientRetry.RunAsync(
            () => ++calls <= 2
                ? Task.FromException<int>(Refusal(LatticeSaturationSource.ReplayPermitAdmission))
                : Task.FromResult(7),
            backoffBetweenAttempts: [],
            replayPermitBackoff: TwoRetries,
            logger: null, "op", CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(result, Is.EqualTo(7));
            Assert.That(calls, Is.EqualTo(3));
        });
    }

    [Test]
    public void RunAsync_rethrows_the_last_replay_permit_refusal_once_its_budget_is_spent()
    {
        var calls = 0;

        var actual = Assert.ThrowsAsync<LatticeSaturatedException>(() => BackupCaptureTransientRetry.RunAsync<int>(
            () =>
            {
                calls++;
                return Task.FromException<int>(Refusal(LatticeSaturationSource.ReplayPermitAdmission));
            },
            backoffBetweenAttempts: TwoRetries,
            replayPermitBackoff: TwoRetries,
            logger: null, "op", CancellationToken.None));

        Assert.Multiple(() =>
        {
            Assert.That(calls, Is.EqualTo(TwoRetries.Length + 1));
            Assert.That(actual!.SaturationSource, Is.EqualTo(LatticeSaturationSource.ReplayPermitAdmission));
        });
    }

    [TestCase(LatticeSaturationSource.Unspecified)]
    [TestCase(LatticeSaturationSource.WalAdmission)]
    [TestCase(LatticeSaturationSource.SnapshotCursorOpen)]
    public void RunAsync_does_not_retry_a_load_shedding_saturation(LatticeSaturationSource source)
    {
        var calls = 0;

        Assert.ThrowsAsync<LatticeSaturatedException>(() => BackupCaptureTransientRetry.RunAsync<int>(
            () =>
            {
                calls++;
                return Task.FromException<int>(Refusal(source));
            },
            TwoRetries, TwoRetries, logger: null, "op", CancellationToken.None));

        Assert.That(calls, Is.EqualTo(1));
    }

    [Test]
    public void IsReplayPermitRefusal_reads_the_outermost_saturation_in_the_chain()
    {
        var permit = Refusal(LatticeSaturationSource.ReplayPermitAdmission);
        var shedOverPermit = new LatticeSaturatedException(
            "shed", "tree", LatticeSaturationSource.WalAdmission, permit);

        Assert.Multiple(() =>
        {
            Assert.That(BackupCaptureTransientRetry.IsReplayPermitRefusal(permit), Is.True);
            Assert.That(
                BackupCaptureTransientRetry.IsReplayPermitRefusal(new AggregateException(permit)),
                Is.True);
            Assert.That(BackupCaptureTransientRetry.IsReplayPermitRefusal(shedOverPermit), Is.False);
            Assert.That(BackupCaptureTransientRetry.IsReplayPermitRefusal(new TimeoutException()), Is.False);
            Assert.That(BackupCaptureTransientRetry.IsReplayPermitRefusal(null), Is.False);
        });
    }

    private static LatticeSaturatedException Refusal(LatticeSaturationSource source)
        => new("refused", "tree", source);

    [Test]
    public void IsTransient_classifies_timeouts_wrapped_timeouts_and_cancellation()
    {
        Assert.Multiple(() =>
        {
            Assert.That(BackupCaptureTransientRetry.IsTransient(new TimeoutException()), Is.True);
            Assert.That(BackupCaptureTransientRetry.IsTransient(new ScanPageStalledException("stalled")), Is.True);
            Assert.That(
                BackupCaptureTransientRetry.IsTransient(new AggregateException(new TimeoutException())),
                Is.True);
            Assert.That(BackupCaptureTransientRetry.IsTransient(new OperationCanceledException()), Is.False);
            Assert.That(
                BackupCaptureTransientRetry.IsTransient(new InvalidOperationException("x", new OperationCanceledException())),
                Is.False);
            Assert.That(BackupCaptureTransientRetry.IsTransient(new InvalidOperationException()), Is.False);
            Assert.That(BackupCaptureTransientRetry.IsTransient(null), Is.False);
        });
    }
}
