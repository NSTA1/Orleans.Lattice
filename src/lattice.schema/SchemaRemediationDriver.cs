using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.Operations;

namespace Orleans.Lattice.Schema;

/// <summary>
/// Drives an accepted remediation to a terminal report one bounded
/// <see cref="ILatticeSchemaRemediationGrain.RunSliceAsync(string)"/> at a time, from
/// outside the grain, so no single grain call runs for the whole remediation and
/// none is cut off by the response timeout (issue #4123). Shared by the in-process
/// blocking admin verbs and the tracked schema operations.
/// </summary>
/// <remarks>
/// A driver follows exactly the remediation its accept call returned, identified by
/// that report's <see cref="LatticeSchemaRemediationReport.OperationId"/>, and never
/// slices, cancels or reports another (issue #5267). A start that joined a
/// remediation already in flight follows that remediation; when it ends under the
/// operation that started it, the follower reports its terminal outcome while the
/// coordinator still holds it. Once a later remediation has replaced that outcome,
/// the driver stops and returns the last report it saw of the followed remediation,
/// which is still <see cref="LatticeSchemaRemediationReport.InProgress"/>: the
/// followed remediation was superseded (<see cref="IsSuperseded"/>).
/// <para>
/// A slice call that outruns the grain call timeout is retried rather than failing
/// the run (issue #5440): each slice persists its cursor, so the retry resumes where
/// the slow slice left off. After each timeout the driver reads the remediation's
/// status, and a timeout after which the remediation moved on (a later phase or more
/// values processed) resets the count (issue #6377). Only
/// <see cref="MaxConsecutiveSliceTimeouts"/> timeouts in a row with no progress
/// between them end the run, rethrowing the cause.
/// </para>
/// </remarks>
internal static class SchemaRemediationDriver
{
    /// <summary>The backoff between accept attempts while another alias operation holds the tree's reservation (#5750).</summary>
    internal static readonly IReadOnlyList<TimeSpan> AliasWaitBackoff =
        [TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(10)];

    /// <summary>
    /// Accepts a remediation, waiting behind another alias operation that holds the
    /// tree's alias reservation (#5750), and retrying an accept call that timed out
    /// (#5832), both within <paramref name="ceiling"/>.
    /// </summary>
    /// <param name="treeId">The tree, for the log.</param>
    /// <param name="accept">The accept call.</param>
    /// <param name="ceiling">The longest total wait.</param>
    /// <param name="logger">Where each wait is logged, or <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <param name="backoff">The delays between attempts; <see cref="AliasWaitBackoff"/> by default.</param>
    /// <param name="progress">
    /// Where the wait is reported, or <see langword="null"/> for none: one
    /// <see cref="SchemaOperationPhases.WaitingForAliasOperation"/> report on entering
    /// it, not one per attempt, so the operation's status says why it has not started.
    /// The driver's first report of the accepted remediation's phase, or the
    /// operation's terminal status, replaces it on leaving.
    /// </param>
    /// <returns>The accepted report.</returns>
    internal static async Task<LatticeSchemaRemediationReport> AcceptAsync(
        string treeId,
        Func<Task<LatticeSchemaRemediationReport>> accept,
        TimeSpan ceiling,
        ILogger? logger,
        CancellationToken cancellationToken,
        IReadOnlyList<TimeSpan>? backoff = null,
        ILatticeOperationProgress? progress = null)
    {
        ArgumentNullException.ThrowIfNull(accept);
        backoff ??= AliasWaitBackoff;
        var started = Stopwatch.GetTimestamp();
        var reportedWaiting = false;
        for (var attempt = 0; ; attempt++)
        {
            try
            {
                return await accept().ConfigureAwait(false);
            }
            catch (LatticeAliasOperationInProgressException refused)
            {
                // The holder releases the reservation when it completes (for example a
                // replication bootstrap copy), so the refusal is transient: back off and
                // accept again, unless the next wait would pass the ceiling.
                var delay = backoff[Math.Min(attempt, backoff.Count - 1)];
                if (Stopwatch.GetElapsedTime(started) + delay > ceiling)
                {
                    throw;
                }

                logger?.LogInformation(
                    "Schema remediation of tree {TreeId} is waiting for alias operation {Holder} to finish before it starts.",
                    treeId, refused.HolderOperationId);
                if (!reportedWaiting && progress is not null)
                {
                    reportedWaiting = true;
                    await ReportWaitingAsync(progress, cancellationToken).ConfigureAwait(false);
                }

                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            }
            catch (TimeoutException timedOut)
            {
                // The accept call outran the grain call timeout, typically while the
                // silo is saturated by the alias holder's cleanup fan-out (#5832). The
                // accept may still land, but it is idempotent: a retry with the same
                // parameters returns the in-flight report instead of accepting twice.
                var delay = backoff[Math.Min(attempt, backoff.Count - 1)];
                if (Stopwatch.GetElapsedTime(started) + delay > ceiling)
                {
                    throw;
                }

                logger?.LogWarning(
                    timedOut,
                    "Accepting the schema remediation of tree {TreeId} timed out; retrying.",
                    treeId);
                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// How many slices in a row may time out before the driver gives up and fails
    /// the run with the cause (issue #5440). A slice that completes resets the count.
    /// </summary>
    internal const int MaxConsecutiveSliceTimeouts = 5;

    /// <summary>
    /// How many slices in a row may be refused by storage saturation before the
    /// driver gives up and rethrows the refusal (issue #6329). A slice that
    /// completes resets the count. Each refusal is followed by a backoff delay.
    /// </summary>
    internal const int MaxConsecutiveSliceSaturations = 8;

    /// <summary>
    /// The failure text of a storage call the WAL saturation signal short-circuited
    /// (the Azure Table provider's synthetic 503), matched on the message because
    /// the schema package takes no dependency on the storage provider.
    /// </summary>
    internal const string WalSaturationShortCircuitText = "WAL saturation signal short-circuited";

    /// <summary>
    /// Whether <paramref name="exception"/>, or any exception in its inner chain, is
    /// a transient storage-saturation refusal: a <see cref="LatticeSaturatedException"/>,
    /// or a storage call the WAL saturation signal short-circuited (issue #6329).
    /// </summary>
    /// <param name="exception">The fault a slice raised.</param>
    internal static bool IsSliceSaturation(Exception exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is LatticeSaturatedException
                || current.Message.Contains(WalSaturationShortCircuitText, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// How many slices in a row may be refused by the WAL overlap guard before the
    /// driver gives up and rethrows the refusal (issue #6342). A slice that completes
    /// resets the count. Each refusal is followed by a backoff delay.
    /// </summary>
    internal const int MaxConsecutiveSliceOverlaps = 5;

    /// <summary>
    /// Whether <paramref name="exception"/>, or any exception in its inner chain, is a
    /// WAL storage provider's overlap guard refusing an append whose offsets were
    /// already issued (issue #6342). The guard's batch was not written, so a re-run of
    /// the slice is safe. Matched on the message because the schema package takes no
    /// dependency on the storage providers, which all phrase the refusal as
    /// "Append batch for '...' ... overlaps ...".
    /// </summary>
    /// <param name="exception">The fault a slice raised.</param>
    internal static bool IsSliceWalOverlap(Exception exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is InvalidOperationException
                && current.Message.StartsWith("Append batch for '", StringComparison.Ordinal)
                && current.Message.Contains(" overlaps ", StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Whether a slice fault is a deadline the driver retries rather than a failure:
    /// a <see cref="TimeoutException"/> (issue #5440), or an
    /// <see cref="OperationCanceledException"/> raised while
    /// <paramref name="cancellationToken"/> was not cancelled (issue #6675). A slice
    /// carries no token of its own, so a cancellation it surfaces came from a deadline
    /// inside it, for example a destination grain activation cancelled under brownout,
    /// and the slice banked its cursor before it faulted.
    /// </summary>
    /// <param name="exception">The fault a slice raised.</param>
    /// <param name="cancellationToken">The driver's own cancellation token.</param>
    internal static bool IsSliceDeadline(Exception exception, CancellationToken cancellationToken) =>
        exception is TimeoutException
        || (exception is OperationCanceledException && !cancellationToken.IsCancellationRequested);

    /// <summary>
    /// Drives <paramref name="accepted"/> to a terminal report.
    /// </summary>
    /// <param name="grain">The tree's remediation coordinator.</param>
    /// <param name="accepted">The report the accept call returned.</param>
    /// <param name="progress">Where each slice's progress is reported, or <see langword="null"/> for none.</param>
    /// <param name="cancellationToken">
    /// Requests cancellation. Once cancelled, the driver asks the coordinator to
    /// cancel the remediation it follows before every further slice; a remediation
    /// already at cutover declines and is driven on to completion.
    /// </param>
    /// <returns>
    /// The followed remediation's terminal report, or, when it ended under another
    /// operation and the coordinator no longer holds its outcome, the last in-flight
    /// report the driver saw of it (<see cref="IsSuperseded"/>).
    /// </returns>
    /// <exception cref="TimeoutException">
    /// <see cref="MaxConsecutiveSliceTimeouts"/> slices in a row timed out with no
    /// progress observed between them; the inner exception is the last timeout. A
    /// cancellation the driver did not request counts as a timeout here
    /// (<see cref="IsSliceDeadline"/>, issue #6675).
    /// </exception>
    /// <exception cref="LatticeSaturatedException">
    /// <see cref="MaxConsecutiveSliceSaturations"/> slices in a row were refused by
    /// storage saturation (<see cref="IsSliceSaturation"/>); the last refusal is
    /// rethrown unchanged, whatever its type.
    /// </exception>
    /// <exception cref="InvalidOperationException">
    /// <see cref="MaxConsecutiveSliceOverlaps"/> slices in a row were refused by the
    /// WAL overlap guard (<see cref="IsSliceWalOverlap"/>, issue #6342); the last
    /// refusal is rethrown unchanged, whatever its type.
    /// </exception>
    /// <param name="saturationBackoff">
    /// The delays between slices refused by saturation, between slices that timed
    ///     out with no progress (issue #6331), and between slices deferred to a
        /// replication bootstrap copy holding the tree (issues #6490, #6535, an unbounded wait
    /// reported once as waiting for an alias operation), the last repeated;
    /// <see cref="AliasWaitBackoff"/> by default.
    /// </param>
    internal static async Task<LatticeSchemaRemediationReport> DriveAsync(
        ILatticeSchemaRemediationGrain grain,
        LatticeSchemaRemediationReport accepted,
        ILatticeOperationProgress? progress,
        CancellationToken cancellationToken,
        IReadOnlyList<TimeSpan>? saturationBackoff = null)
    {
        ArgumentNullException.ThrowIfNull(grain);
        saturationBackoff ??= AliasWaitBackoff;
        var report = accepted;
        var followed = report.OperationId;
        var consecutiveTimeouts = 0;
        var consecutiveSaturations = 0;
        var consecutiveDeferrals = 0;
        var consecutiveOverlaps = 0;
        if (progress is not null && report.InProgress)
        {
            await ReportAsync(progress, report, phaseTotal: null, cancellationToken).ConfigureAwait(false);
        }

        while (report.InProgress)
        {
            if (cancellationToken.IsCancellationRequested && followed is not null)
            {
                var afterCancel = await grain.CancelAsync(followed).ConfigureAwait(false);
                if (!Follows(afterCancel, followed))
                {
                    return report;
                }

                report = afterCancel;
                if (!report.InProgress)
                {
                    break;
                }
            }

            SchemaRemediationSlice slice;
            try
            {
                slice = followed is null
                    ? await grain.RunSliceAsync().ConfigureAwait(false)
                    : await grain.RunSliceAsync(followed).ConfigureAwait(false);
                consecutiveTimeouts = 0;
                consecutiveSaturations = 0;
                consecutiveDeferrals = 0;
                consecutiveOverlaps = 0;
            }
            catch (LatticeAliasOperationInProgressException)
            {
                // The slice deferred to a replication bootstrap copy of the tree
                // (issues #6490, #6535): a cutover would supersede the copy, and a dry
                // run or build would read the source the copy is replacing. The copy
                // cuts over on its own schedule, so wait for it without counting the
                // wait against the saturation or timeout budgets, then re-run the slice.
                if (consecutiveDeferrals++ == 0 && progress is not null)
                {
                    await ReportWaitingAsync(progress, cancellationToken).ConfigureAwait(false);
                }

                var delay = saturationBackoff.Count == 0
                    ? TimeSpan.Zero
                    : saturationBackoff[Math.Min(consecutiveDeferrals - 1, saturationBackoff.Count - 1)];
                if (delay > TimeSpan.Zero)
                {
                    try
                    {
                        await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        // Fall through: the loop head cancels the followed remediation.
                    }
                }

                continue;
            }
            catch (Exception ex) when (ex is not TimeoutException && IsSliceSaturation(ex))
            {
                // Storage refused the slice under saturation (issue #6329). Like a
                // timeout, the slice banked its cursor before it faulted and its writes
                // are idempotent, so back off to let the WAL drain and re-run it.
                if (++consecutiveSaturations >= MaxConsecutiveSliceSaturations)
                {
                    throw;
                }

                var delay = saturationBackoff.Count == 0
                    ? TimeSpan.Zero
                    : saturationBackoff[Math.Min(consecutiveSaturations - 1, saturationBackoff.Count - 1)];
                if (delay > TimeSpan.Zero)
                {
                    try
                    {
                        await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        // Fall through: the loop head cancels the followed remediation.
                    }
                }

                continue;
            }
            catch (Exception ex) when (ex is not TimeoutException && IsSliceWalOverlap(ex))
            {
                // The WAL overlap guard refused a destination append (issue #6342). The
                // guard is correct to refuse a reissued offset, and the refused batch was
                // never written; the slice banked its cursor before it faulted and its
                // writes are idempotent, so back off and re-run it from that cursor.
                if (++consecutiveOverlaps >= MaxConsecutiveSliceOverlaps)
                {
                    throw;
                }

                var delay = saturationBackoff.Count == 0
                    ? TimeSpan.Zero
                    : saturationBackoff[Math.Min(consecutiveOverlaps - 1, saturationBackoff.Count - 1)];
                if (delay > TimeSpan.Zero)
                {
                    try
                    {
                        await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        // Fall through: the loop head cancels the followed remediation.
                    }
                }

                continue;
            }
            catch (Exception ex) when (IsSliceDeadline(ex, cancellationToken))
            {
                // The call outran the grain call timeout (issue #5440), or a call inside
                // the slice was cancelled by a deadline the driver does not own, such as
                // an activation of a destination WAL shard cancelled under brownout
                // (issue #6675); both are retried the same way. The slice
                // itself may still be running, and it persists its cursor before it
                // returns or banks what it wrote before it faults, so the next slice
                // queues behind it on the non-reentrant coordinator and resumes from
                // that cursor; a destination write is idempotent, so a repeated value
                // is written again, never twice. The operation stays Running while the
                // retries last.
                //
                // A timed-out call is not evidence of a stall: under saturated storage a
                // slice can outlive the call timeout and still land its progress, and its
                // retries queue behind it, so they time out too (issue #6377). The
                // interleaving status read shows whether the remediation moved since the
                // last observation; only timeouts with no progress in between count.
                // The read is only a hint: a status that does not name the remediation
                // being driven is ignored, and a takeover is left to the slice path.
                if (await TryGetStatusAsync(grain).ConfigureAwait(false) is { } status
                    && report.OperationId is not null
                    && Follows(status, report.OperationId))
                {
                    if (!status.InProgress)
                    {
                        report = status;
                        continue;
                    }

                    if (Advanced(report, status))
                    {
                        consecutiveTimeouts = 0;
                        report = status;
                        if (progress is not null)
                        {
                            await ReportAsync(progress, report, phaseTotal: null, cancellationToken).ConfigureAwait(false);
                        }

                        continue;
                    }
                }

                if (++consecutiveTimeouts >= MaxConsecutiveSliceTimeouts)
                {
                    throw new TimeoutException(
                        $"The schema remediation slice timed out {consecutiveTimeouts} consecutive times; the last "
                        + $"attempt failed with: {ex.Message}",
                        ex);
                }

                // A slice that timed out with no progress is most often a destination
                // write outrunning its budget on a saturated WAL (issue #6331). Retrying
                // at once only queues behind the same contention, so back off first and
                // let the WAL drain; the grain meanwhile shrinks its write batches.
                var timeoutDelay = saturationBackoff.Count == 0
                    ? TimeSpan.Zero
                    : saturationBackoff[Math.Min(consecutiveTimeouts - 1, saturationBackoff.Count - 1)];
                if (timeoutDelay > TimeSpan.Zero)
                {
                    try
                    {
                        await Task.Delay(timeoutDelay, cancellationToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        // Fall through: the loop head cancels the followed remediation.
                    }
                }

                continue;
            }

            if (followed is not null && !Follows(slice.Report, followed))
            {
                return report;
            }

            report = slice.Report;
            if (progress is not null && report.InProgress)
            {
                await ReportAsync(progress, report, slice.PhaseTotal, cancellationToken).ConfigureAwait(false);
            }
        }

        return report;
    }

    /// <summary>
    /// Whether a report <see cref="DriveAsync"/> returned means the followed
    /// remediation ended under another operation, with its outcome no longer held by
    /// the coordinator: the driver returns a report still in flight only then.
    /// </summary>
    /// <param name="report">The report <see cref="DriveAsync"/> returned.</param>
    /// <returns><see langword="true"/> when the followed remediation was superseded.</returns>
    internal static bool IsSuperseded(LatticeSchemaRemediationReport report) => report.InProgress;

    /// <summary>
    /// Why an operation that followed <paramref name="followedOperationId"/> ended
    /// without its outcome.
    /// </summary>
    /// <param name="followedOperationId">The followed remediation's operation id.</param>
    /// <returns>The reason.</returns>
    internal static string SupersededReason(string? followedOperationId) =>
        $"The remediation this operation followed ('{followedOperationId}') ended under another operation, and "
        + "the tree's remediation coordinator no longer holds its outcome because a later remediation replaced it. "
        + $"Its outcome is on the record of operation '{followedOperationId}', which started it, when that operation "
        + "was tracked. This operation applied nothing further.";

    /// <summary>
    /// Returns <paramref name="report"/> when it is terminal, for a caller that must
    /// return a terminal report, and throws when the followed remediation was
    /// superseded.
    /// </summary>
    /// <param name="report">The report <see cref="DriveAsync"/> returned.</param>
    /// <returns><paramref name="report"/>.</returns>
    /// <exception cref="InvalidOperationException">The followed remediation was superseded.</exception>
    internal static LatticeSchemaRemediationReport RequireTerminal(LatticeSchemaRemediationReport report) =>
        IsSuperseded(report) ? throw new InvalidOperationException(SupersededReason(report.OperationId)) : report;

    /// <summary>The <see cref="SchemaOperationPhases"/> name of a remediation phase.</summary>
    /// <param name="phase">The phase.</param>
    /// <returns>The phase name.</returns>
    internal static string PhaseName(LatticeSchemaRemediationPhase phase) => phase switch
    {
        LatticeSchemaRemediationPhase.DryRun => SchemaOperationPhases.DryRun,
        LatticeSchemaRemediationPhase.Build => SchemaOperationPhases.Build,
        LatticeSchemaRemediationPhase.Cutover => SchemaOperationPhases.Cutover,
        _ => phase.ToString(),
    };

    private static bool Follows(LatticeSchemaRemediationReport report, string followed) =>
        string.Equals(report.OperationId, followed, StringComparison.Ordinal);

    /// <summary>
    /// Whether <paramref name="current"/> shows the remediation moved past
    /// <paramref name="last"/>: a later phase, or more values processed in the same
    /// phase.
    /// </summary>
    private static bool Advanced(LatticeSchemaRemediationReport last, LatticeSchemaRemediationReport current) =>
        current.Phase != last.Phase || current.ScannedCount > last.ScannedCount;

    /// <summary>
    /// Reads the remediation status after a timed-out slice, or <see langword="null"/>
    /// when the read itself fails: the read is a progress hint, so its failure leaves
    /// the timeout counted as it was before issue #6377.
    /// </summary>
    private static async Task<LatticeSchemaRemediationReport?> TryGetStatusAsync(ILatticeSchemaRemediationGrain grain)
    {
        try
        {
            return await grain.GetStatusAsync().ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return null;
        }
    }

    private static async Task ReportWaitingAsync(ILatticeOperationProgress progress, CancellationToken cancellationToken)
    {
        try
        {
            await progress.ReportAsync(SchemaOperationPhases.WaitingForAliasOperation).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // The sink refuses reports once cancellation is requested; the wait's own
            // delay observes the same request.
        }
    }

    private static async Task ReportAsync(
        ILatticeOperationProgress progress,
        LatticeSchemaRemediationReport report,
        int? phaseTotal,
        CancellationToken cancellationToken)
    {
        var counted = report.Phase is LatticeSchemaRemediationPhase.DryRun or LatticeSchemaRemediationPhase.Build;
        try
        {
            await progress.ReportAsync(
                PhaseName(report.Phase),
                counted ? report.ScannedCount : 0,
                counted ? phaseTotal : null,
                counted ? SchemaOperationPhases.ValuesUnit : null).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // The sink refuses reports once cancellation is requested; the loop turns
            // the request into a cancel of the remediation itself before the next
            // slice, so the remediation is never abandoned mid-phase.
        }
    }
}
