namespace VehicleFleetSimulator.AzureThroughput.Engine;

/// <summary>
/// Classifies exceptions thrown by the silo's proactive shard warm-up loop
/// so a transient, self-healing failure can be retried instead of aborting
/// the whole host. Extracted as a <c>public static</c> helper (mirroring
/// <see cref="BenchWorkloadDispatcher"/>) so the classification is
/// independently unit-testable without exposing <c>Program</c>'s private
/// helpers via <c>[InternalsVisibleTo]</c>.
/// </summary>
public static class WarmUpRetryClassifier
{
    /// <summary>
    /// True when <paramref name="ex"/> is, or wraps anywhere in its inner
    /// chain, an <see cref="OperationCanceledException"/> - which includes
    /// <see cref="TaskCanceledException"/>.
    /// <para>
    /// A shard warm-up probe activates the shard root, which can cascade into
    /// a grain-state read against a transiently-throttled storage account. When
    /// that read exceeds the activation deadline Orleans surfaces a bare
    /// <see cref="TaskCanceledException"/> out of <c>ActivationData.ActivateAsync</c>.
    /// Because the silo's warm-up runs inside a <c>BackgroundService</c> with
    /// <c>BackgroundServiceExceptionBehavior.StopHost</c>, letting that
    /// cancellation escape kills the entire silo and produces a spurious WEDGE
    /// (no FINAL emitted) on re-runs - even though retrying a few hundred
    /// milliseconds later succeeds once the throttle window clears (issue #821).
    /// </para>
    /// <para>
    /// This predicate intentionally does NOT distinguish a genuine
    /// host-shutdown cancellation from a transient activation timeout: both
    /// surface as <see cref="OperationCanceledException"/>. The caller is
    /// responsible for excluding the shutdown case first (typically via a
    /// <c>!stoppingToken.IsCancellationRequested</c> guard) so that a real
    /// shutdown is still honoured immediately rather than retried.
    /// </para>
    /// </summary>
    public static bool IsTransientActivationCancellation(Exception? ex)
    {
        for (var cur = ex; cur is not null; cur = cur.InnerException)
        {
            if (cur is OperationCanceledException)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// True when <paramref name="ex"/> is, or wraps anywhere in its inner
    /// chain, an Orleans placement failure raised because no silo is yet
    /// compatible with the target grain - the "no active nodes are compatible
    /// with grain" condition thrown by <c>PlacementService.GetCompatibleSilos</c>
    /// (via <c>StatelessWorkerDirector.OnAddActivation</c> for the
    /// local-placed <c>LatticeGrain</c>).
    /// <para>
    /// This is a startup-ordering race, not a genuine misconfiguration: the
    /// silo's proactive warm-up (and, when a shard override is set, its reshard
    /// submit) is the very first grain call, and it can fire in the brief window
    /// after the host has begun executing hosted <c>BackgroundService</c>s but
    /// before local membership has marked this silo Active and published its
    /// grain manifest - so placement transiently sees zero compatible silos
    /// ("Known nodes with grain type: none"). Retrying a few hundred
    /// milliseconds later succeeds once membership converges.
    /// </para>
    /// <para>
    /// Before the Orleans package bump in #1598 the early call was tolerated and
    /// this exception did not surface; since then it does, so without classifying it the warm-up
    /// loop drops to its fatal branch and - because the silo runs with
    /// <c>BackgroundServiceExceptionBehavior.StopHost</c> - the whole host
    /// aborts, producing a spurious WEDGE (no FINAL emitted) on every cohort.
    /// </para>
    /// <para>
    /// Matching is by the stable message fragment rather than the concrete
    /// exception type (which is a bare <c>OrleansException</c>) so it is robust
    /// to the grain/interface names embedded in the message. A genuinely
    /// unregistered grain would carry the same message, but retrying it is safe:
    /// it simply exhausts the bounded attempt budget and still aborts loudly,
    /// merely delayed - strictly better than an instant host core-dump on a
    /// self-healing race. The shutdown-vs-transient distinction remains the
    /// caller's responsibility (a <c>stopping-token</c> guard).
    /// </para>
    /// </summary>
    public static bool IsTransientPlacementConvergence(Exception? ex)
    {
        for (var cur = ex; cur is not null; cur = cur.InnerException)
        {
            var message = cur.Message;
            if (!string.IsNullOrEmpty(message)
                && message.Contains("No active nodes are compatible with grain", StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// True when <paramref name="ex"/> is the <see cref="TimeoutException"/> the Orleans
    /// messaging layer raises when a grain call's response does not arrive within
    /// <c>ResponseTimeout</c> (BENCH_RESPONSE_TIMEOUT_SEC). Any other
    /// <see cref="TimeoutException"/> - a storage provider's refusal surfaced by an older
    /// silo, a WAL flush or dispatch deadline - is not one, and raising the response
    /// timeout does nothing for it (issue #6863). Matched on the message Orleans
    /// writes, because its type is the plain BCL one.
    /// </summary>
    public static bool IsOrleansResponseTimeout(Exception? ex)
        => ex is TimeoutException { Message: { } message }
            && message.Contains("Response did not arrive on time", StringComparison.Ordinal);

    /// <summary>
    /// True when <paramref name="ex"/> (or any exception in its inner chain) is
    /// Lattice's typed WAL back-pressure refusal.
    /// <para>
    /// <c>LatticeSaturatedException</c> means the tree's per-silo WAL replay
    /// permit queue refused admission rather than queueing behind work the
    /// caller could not outlast. It is explicitly a <em>retry-after-backoff</em>
    /// condition - the exception's own message says so - not a terminal error,
    /// and it is exactly what a cold multi-silo reshard provokes: pinning a
    /// fresh tree to S shards asks the cluster to activate S shard roots at
    /// once, each of which needs a replay permit, so a large S transiently
    /// overruns a ceiling that drains within seconds.
    /// </para>
    /// <para>
    /// Matching is by type NAME, not by a typed <c>catch</c>. The benchmark
    /// Engine assembly deliberately does not reference the core Lattice
    /// package's exception types beyond <c>ILattice</c>, and the exception
    /// arrives here wrapped in Orleans' serialization envelope, so a name
    /// match is both sufficient and robust to the wrapping. The blast radius
    /// of a false positive is one extra bounded retry.
    /// </para>
    /// </summary>
    public static bool IsTransientSaturation(Exception? ex)
    {
        for (var cur = ex; cur is not null; cur = cur.InnerException)
        {
            if (string.Equals(cur.GetType().Name, "LatticeSaturatedException", StringComparison.Ordinal))
            {
                return true;
            }

            var message = cur.Message;
            if (!string.IsNullOrEmpty(message)
                && message.Contains("LatticeSaturatedException", StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// True when <paramref name="ex"/> (or any exception in its inner chain) is
    /// an Azure Storage server timeout or busy response surfaced unwrapped,
    /// as a bulk-load chunk does: <c>BulkAppendChunkAsync</c> commits through the
    /// WAL provider and lets a <c>TableTransactionFailedException</c> ("Operation
    /// could not be completed within the specified time") reach the caller,
    /// where a batched write would have reported it as a failed key.
    /// <para>
    /// Retryable for the preseed because a chunk is re-driven under the same
    /// operation id, which is an idempotent no-op on every shard that already
    /// applied it. Matched by message fragment, not by Azure SDK type, because
    /// the Engine does not reference the storage SDK and the exception may
    /// arrive inside an Orleans envelope.
    /// </para>
    /// </summary>
    public static bool IsTransientStorageTimeout(Exception? ex)
    {
        for (var cur = ex; cur is not null; cur = cur.InnerException)
        {
            var message = cur.Message;
            if (string.IsNullOrEmpty(message))
            {
                continue;
            }

            foreach (var fragment in StorageTimeoutFragments)
            {
                if (message.Contains(fragment, StringComparison.Ordinal))
                {
                    return true;
                }
            }
        }

        return false;
    }

    /// <summary>
    /// True when <paramref name="ex"/> (or any exception in its inner chain) is
    /// an Orleans grain-state ETag conflict (<c>InconsistentStateException</c>,
    /// Azure Tables <c>UpdateConditionNotSatisfied</c>, HTTP 412) surfaced from a
    /// topology grain during a bulk-load chunk.
    /// <para>
    /// Retryable for the preseed because the conflicting grain deactivates on the
    /// lost ETag check and the next activation reloads the durable row, and the
    /// chunk is re-driven under the same operation id, which is an idempotent
    /// no-op on every shard that already applied it. Matched by type name and
    /// message fragment because the exception may arrive inside an Orleans
    /// envelope.
    /// </para>
    /// </summary>
    public static bool IsTransientEtagConflict(Exception? ex)
    {
        for (var cur = ex; cur is not null; cur = cur.InnerException)
        {
            if (cur.GetType().Name == "InconsistentStateException")
            {
                return true;
            }

            var message = cur.Message;
            if (!string.IsNullOrEmpty(message)
                && (message.Contains("UpdateConditionNotSatisfied", StringComparison.Ordinal)
                    || message.Contains("Table storage condition not Satisfied", StringComparison.Ordinal)))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// The Azure Storage server-side outcomes <see cref="IsTransientStorageTimeout"/>
    /// treats as transient: a server timeout (<c>OperationTimedOut</c>, HTTP 500)
    /// and a busy service (<c>ServerBusy</c>, HTTP 503), by error code and by the
    /// service's own message text.
    /// </summary>
    private static readonly string[] StorageTimeoutFragments =
    [
        "OperationTimedOut",
        "Operation could not be completed within the specified time",
        "ServerBusy",
        "The server is busy",
    ];

    /// <summary>
    /// True when <paramref name="ex"/> (or any exception in its inner chain) is
    /// an Orleans request timeout - the "Response did not arrive on time"
    /// <see cref="TimeoutException"/> raised client-side when a grain call
    /// outlives the configured response timeout.
    /// <para>
    /// This is retryable <em>specifically for warm-up</em>, and the reason is
    /// that the timeout is client-side only: Orleans abandons the response, but
    /// the silo keeps executing <c>WarmUpAsync</c>. A cold multi-silo cohort
    /// opens against a freshly resharded tree whose shard roots must all
    /// activate and replay before warm-up can return, and on a large shard
    /// count that can legitimately outlast a response timeout sized for the
    /// measurement window's per-call latency. The next attempt then arrives
    /// against a tree the abandoned attempt has already been warming, so each
    /// retry starts strictly warmer than the last and the loop converges.
    /// </para>
    /// <para>
    /// Retrying is therefore self-healing rather than a way of waiting out a
    /// real fault, and it is preferable to simply raising the response timeout:
    /// the timeout also governs the measurement window, where a long deadline
    /// would convert genuine overload into latency and hide the very knee this
    /// benchmark exists to find. A warm-up that is failing for a real reason
    /// still exhausts the bounded attempt budget and aborts loudly.
    /// </para>
    /// <para>
    /// Matched by type and by message fragment for the same wrapping reasons
    /// <see cref="IsTransientSaturation"/> gives: the exception arrives through
    /// Orleans' serialization envelope and may be rewrapped.
    /// </para>
    /// </summary>
    public static bool IsTransientRequestTimeout(Exception? ex)
    {
        for (var cur = ex; cur is not null; cur = cur.InnerException)
        {
            if (cur is TimeoutException)
            {
                return true;
            }

            var message = cur.Message;
            if (!string.IsNullOrEmpty(message)
                && message.Contains("Response did not arrive on time", StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }
}
