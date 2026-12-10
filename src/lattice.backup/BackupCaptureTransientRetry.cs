using Microsoft.Extensions.Logging;

namespace Orleans.Lattice.Backup;

/// <summary>
/// Bounded, backoff retry for the idempotent tree reads a backup capture makes
/// (the size-gate count, the per-shard topology digests, and the resumable
/// snapshot page reads).
/// <para>
/// A capture spans many grain round trips, and under load any one of them can
/// exceed the Orleans response deadline or the scan's page-progress deadline
/// (<see cref="ScanPageStalledException"/>, itself a <see cref="TimeoutException"/>).
/// Those reads observe a pinned or settled state and do not mutate it, so
/// re-issuing one is safe. Without this envelope a single transient timeout ended
/// the whole capture terminally (issues #6352, #6357, #6359, #6374). The retry
/// does not lengthen any deadline: every attempt runs under the same per-call
/// timeout, and a genuinely stuck read still surfaces its original exception once
/// the small budget is spent.
/// </para>
/// </summary>
internal static class BackupCaptureTransientRetry
{
    /// <summary>
    /// Default inter-attempt backoff. One entry per retry, so the attempt count is
    /// <c>Length + 1</c> (four total attempts, about 600 ms of cumulative backoff).
    /// </summary>
    internal static readonly IReadOnlyList<TimeSpan> DefaultBackoff =
    [
        TimeSpan.FromMilliseconds(50),
        TimeSpan.FromMilliseconds(150),
        TimeSpan.FromMilliseconds(400),
    ];

    /// <summary>
    /// True when <paramref name="ex"/> is, or wraps anywhere in its inner chain, a
    /// <see cref="TimeoutException"/>. Cancellation is never transient: an
    /// <see cref="OperationCanceledException"/> is not a timeout.
    /// </summary>
    internal static bool IsTransient(Exception? ex)
    {
        for (var cur = ex; cur is not null; cur = cur.InnerException)
        {
            if (cur is OperationCanceledException)
            {
                return false;
            }

            if (cur is TimeoutException)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Invokes <paramref name="operation"/> and, when it fails with a transient
    /// timeout, waits the corresponding <see cref="DefaultBackoff"/> delay and
    /// retries. See the backoff-injectable overload for the full contract.
    /// </summary>
    internal static Task<TResult> RunAsync<TResult>(
        Func<Task<TResult>> operation,
        ILogger? logger,
        string operationName,
        CancellationToken cancellationToken)
        => RunAsync(operation, DefaultBackoff, logger, operationName, cancellationToken);

    /// <summary>
    /// Backoff-injectable core of
    /// <see cref="RunAsync{TResult}(Func{Task{TResult}}, ILogger?, string, CancellationToken)"/>.
    /// The total attempt count is <c>backoffBetweenAttempts.Count + 1</c>. A
    /// non-transient exception propagates immediately; a transient one seen after
    /// <paramref name="cancellationToken"/> is cancelled is not retried; when every
    /// attempt times out the most recent exception is rethrown unchanged. Each
    /// absorbed timeout is recorded as a capture retry with the
    /// <see cref="LatticeBackupMetrics.ReasonTransientTimeout"/> reason.
    /// </summary>
    internal static async Task<TResult> RunAsync<TResult>(
        Func<Task<TResult>> operation,
        IReadOnlyList<TimeSpan> backoffBetweenAttempts,
        ILogger? logger,
        string operationName,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(operation);
        ArgumentNullException.ThrowIfNull(backoffBetweenAttempts);

        var maxAttempts = backoffBetweenAttempts.Count + 1;
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await operation().ConfigureAwait(false);
            }
            catch (Exception ex) when (attempt < maxAttempts
                && !cancellationToken.IsCancellationRequested
                && IsTransient(ex))
            {
                var delay = backoffBetweenAttempts[attempt - 1];
                LatticeBackupMetrics.RecordCaptureRetry(LatticeBackupMetrics.ReasonTransientTimeout);
                logger?.LogWarning(
                    ex,
                    "Backup capture read {Operation} timed out on attempt {Attempt}/{MaxAttempts}; retrying after {Delay}.",
                    operationName, attempt, maxAttempts, delay);
                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            }
        }
    }
}
