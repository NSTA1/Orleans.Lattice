namespace Orleans.Lattice.Backup.Tests;

/// <summary>
/// A restore's retained-redirect arm and clear fan out over every shard of the
/// retained tree with bounded concurrency, and each shard step retries an Orleans
/// response timeout, so a saturated storage backend does not fail a revert with
/// Unavailable (issue #6381).
/// </summary>
public sealed class LatticeBackupRestoreRetainedRedirectRetryTests
{
    [Test]
    public async Task RunRetainedRedirectStepWithRetryAsync_retries_a_response_timeout_and_completes()
    {
        var calls = 0;

        await LatticeBackupRestoreService.RunRetainedRedirectStepWithRetryAsync(
            () => ++calls == 1 ? Task.FromException(new TimeoutException("response timeout")) : Task.CompletedTask,
            CancellationToken.None);

        Assert.That(calls, Is.EqualTo(2));
    }

    [Test]
    public void RunRetainedRedirectStepWithRetryAsync_does_not_retry_a_non_transient_fault()
    {
        var calls = 0;

        Assert.ThrowsAsync<InvalidOperationException>(() =>
            LatticeBackupRestoreService.RunRetainedRedirectStepWithRetryAsync(
                () =>
                {
                    calls++;
                    return Task.FromException(new InvalidOperationException("boom"));
                },
                CancellationToken.None));
        Assert.That(calls, Is.EqualTo(1));
    }

    [Test]
    public async Task FanOutRetainedRedirectStepAsync_runs_every_shard_with_bounded_concurrency()
    {
        var indices = Enumerable.Range(0, 50).ToArray();
        var visited = new System.Collections.Concurrent.ConcurrentBag<int>();
        var inFlight = 0;
        var peak = 0;

        await LatticeBackupRestoreService.FanOutRetainedRedirectStepAsync(
            indices,
            async shardIndex =>
            {
                var now = Interlocked.Increment(ref inFlight);
                int seen;
                while ((seen = Volatile.Read(ref peak)) < now && Interlocked.CompareExchange(ref peak, now, seen) != seen)
                {
                }

                await Task.Delay(5).ConfigureAwait(false);
                visited.Add(shardIndex);
                Interlocked.Decrement(ref inFlight);
            },
            CancellationToken.None);

        Assert.That(visited.OrderBy(i => i), Is.EqualTo(indices));
        Assert.That(peak, Is.LessThanOrEqualTo(LatticeBackupRestoreService.RetainedRedirectFanOutDegree));
    }
}
