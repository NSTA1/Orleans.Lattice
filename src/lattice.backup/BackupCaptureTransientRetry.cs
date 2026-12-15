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
/// <para>
/// A cold leaf whose WAL replay is parked in the replay permit queue refuses a
/// read with a <see cref="LatticeSaturatedException"/> whose source is
/// <see cref="LatticeSaturationSource.ReplayPermitAdmission"/>. That source is
/// documented as the one automatically retryable saturation: the refusal is
/// raised before the read does any work, and the caller is told to retry with
/// backoff. It is retried on its own bounded, jittered ladder
/// (<see cref="ReplayPermitBackoff"/>) sized to the queue's recovery rather than
/// to a response deadline (issue #6747). Every other saturation source is
/// deliberate load shedding and still ends the capture.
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
    /// Nominal backoff before each retry of a replay-permit admission refusal,
    /// before jitter. Its length is that refusal's retry budget. The ladder spans
    /// the 1-10 second recovery the replay permit queue documents, matching the
    /// control-plane scan's reopen ladder for the same refusal.
    /// </summary>
    internal static readonly IReadOnlyList<TimeSpan> ReplayPermitBackoff =
    [
        TimeSpan.FromSeconds(2),
        TimeSpan.FromSeconds(4),
        TimeSpan.FromSeconds(8),
    ];

    /// <summary>
    /// Proportional jitter on <see cref="ReplayPermitBackoff"/> (0.25 = +/-25%).
    /// Replay-permit refusals are correlated by construction, so an unjittered
    /// retry would re-converge the refused readers on the gate.
    /// </summary>
    private const double ReplayPermitJitter = 0.25;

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
    /// True when the outermost <see cref="LatticeSaturatedException"/> in the chain
    /// of <paramref name="ex"/> is a
    /// <see cref="LatticeSaturationSource.ReplayPermitAdmission"/> refusal. The walk
    /// stops at the outermost saturation, so a nested retryable refusal never
    /// licenses retrying an outer one that forbids it.
    /// </summary>
    internal static bool IsReplayPermitRefusal(Exception? ex)
    {
        for (var cur = ex; cur is not null; cur = cur.InnerException)
        {
            if (cur is LatticeSaturatedException saturated)
            {
                return saturated.SaturationSource == LatticeSaturationSource.ReplayPermitAdmission;
            }
        }

        return false;
    }

    /// <summary>
    /// Invokes <paramref name="operation"/> and, when it fails with a transient
    /// timeout or a replay-permit admission refusal, waits the corresponding
    /// <see cref="DefaultBackoff"/> or <see cref="ReplayPermitBackoff"/> delay and
    /// retries. See the backoff-injectable overload for the full contract.
    /// </summary>
    internal static Task<TResult> RunAsync<TResult>(
        Func<Task<TResult>> operation,
        ILogger? logger,
        string operationName,
        CancellationToken cancellationToken)
        => RunAsync(operation, DefaultBackoff, ReplayPermitBackoff, logger, operationName, cancellationToken);

    /// <summary>
    /// Runs <paramref name="operation"/> with an injected timeout backoff and the
    /// production <see cref="ReplayPermitBackoff"/>.
    /// </summary>
    internal static Task<TResult> RunAsync<TResult>(
        Func<Task<TResult>> operation,
        IReadOnlyList<TimeSpan> backoffBetweenAttempts,
        ILogger? logger,
        string operationName,
        CancellationToken cancellationToken)
        => RunAsync(operation, backoffBetweenAttempts, ReplayPermitBackoff, logger, operationName, cancellationToken);

    /// <summary>
    /// Backoff-injectable core of
    /// <see cref="RunAsync{TResult}(Func{Task{TResult}}, ILogger?, string, CancellationToken)"/>.
    /// A transient timeout is retried up to <c>backoffBetweenAttempts.Count</c>
    /// times and a replay-permit admission refusal up to
    /// <c>replayPermitBackoff.Count</c> times (each delay jittered by +/-25%); the
    /// two budgets are independent. Any other exception propagates immediately; a
    /// retryable one seen after <paramref name="cancellationToken"/> is cancelled is
    /// not retried; when a budget is spent the most recent exception is rethrown
    /// unchanged. Each absorbed timeout is recorded as a capture retry with the
    /// <see cref="LatticeBackupMetrics.ReasonTransientTimeout"/> reason, and each
    /// absorbed refusal with <see cref="LatticeBackupMetrics.ReasonSaturation"/>.
    /// </summary>
    internal static async Task<TResult> RunAsync<TResult>(
        Func<Task<TResult>> operation,
        IReadOnlyList<TimeSpan> backoffBetweenAttempts,
        IReadOnlyList<TimeSpan> replayPermitBackoff,
        ILogger? logger,
        string operationName,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(operation);
        ArgumentNullException.ThrowIfNull(backoffBetweenAttempts);
        ArgumentNullException.ThrowIfNull(replayPermitBackoff);

        var timeoutRetries = 0;
        var refusalRetries = 0;
        while (true)
        {
            try
            {
                return await operation().ConfigureAwait(false);
            }
            catch (Exception ex) when (refusalRetries < replayPermitBackoff.Count
                && !cancellationToken.IsCancellationRequested
                && IsReplayPermitRefusal(ex))
            {
                var factor = 1.0 + ((Random.Shared.NextDouble() * 2.0 - 1.0) * ReplayPermitJitter);
                var delay = replayPermitBackoff[refusalRetries] * factor;
                refusalRetries++;
                LatticeBackupMetrics.RecordCaptureRetry(LatticeBackupMetrics.ReasonSaturation);
                logger?.LogWarning(
                    ex,
                    "Backup capture read {Operation} was refused while a cold leaf's WAL replay waits for a replay permit "
                    + "(refusal {Attempt}/{MaxAttempts}); retrying after {Delay}.",
                    operationName, refusalRetries, replayPermitBackoff.Count, delay);
                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (timeoutRetries < backoffBetweenAttempts.Count
                && !cancellationToken.IsCancellationRequested
                && !IsReplayPermitRefusal(ex)
                && IsTransient(ex))
            {
                var delay = backoffBetweenAttempts[timeoutRetries];
                timeoutRetries++;
                LatticeBackupMetrics.RecordCaptureRetry(LatticeBackupMetrics.ReasonTransientTimeout);
                logger?.LogWarning(
                    ex,
                    "Backup capture read {Operation} timed out on attempt {Attempt}/{MaxAttempts}; retrying after {Delay}.",
                    operationName, timeoutRetries, backoffBetweenAttempts.Count + 1, delay);
                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            }
        }
    }
}
