using VehicleFleetSimulator.AzureThroughput.Engine;

namespace VehicleFleetSimulator.AzureThroughput.Silo.Tests;

/// <summary>
/// Pins the warm-up retry-classification contract of
/// <see cref="WarmUpRetryClassifier.IsTransientActivationCancellation"/>:
/// the silo's proactive shard warm-up loop must treat an activation-timeout
/// cancellation (a bare <see cref="TaskCanceledException"/> raised when a
/// shard root's grain-state read exceeds the activation deadline against a
/// transiently-throttled storage account) as a retriable, self-healing
/// failure rather than letting it escape the <c>BackgroundService</c> and
/// StopHost the silo - the spurious-WEDGE host-death of issue #821. Genuine
/// non-cancellation faults must NOT be classified as transient cancellations
/// (the caller still aborts on those); the shutdown-vs-transient distinction
/// is the caller's responsibility (a stopping-token guard), so this predicate
/// classifies any <see cref="OperationCanceledException"/> in the chain as a
/// cancellation regardless of origin.
/// </summary>
[TestFixture]
public class WarmUpRetryClassifierTests
{
    [Test]
    public void Only_an_orleans_response_timeout_is_classified_as_the_response_timeout()
    {
        // Issue #6863: the rig labelled every TimeoutException from a flush as the
        // harness's ResponseTimeout, so a storage refusal surfaced as a timeout was
        // misreported as a tuning problem.
        var responseTimeout = new TimeoutException(
            "Response did not arrive on time in 00:00:30 for message: Request [S127.0.0.1:11111]->[S127.0.0.1:11111] ILattice.SetManyAsync");
        var storageRefusal = new TimeoutException(
            "Phase-2 commit for partition 'p' was refused ... the write may be retried (issue #5810).");

        Assert.Multiple(() =>
        {
            Assert.That(WarmUpRetryClassifier.IsOrleansResponseTimeout(responseTimeout), Is.True);
            Assert.That(WarmUpRetryClassifier.IsOrleansResponseTimeout(storageRefusal), Is.False);
            Assert.That(WarmUpRetryClassifier.IsOrleansResponseTimeout(new InvalidOperationException("x")), Is.False);
            Assert.That(WarmUpRetryClassifier.IsOrleansResponseTimeout(null), Is.False);
        });
    }

    [Test]
    public void Bare_task_canceled_exception_is_a_transient_activation_cancellation()
    {
        // The exact shape Orleans surfaces out of ActivationData.ActivateAsync
        // when a warm-up probe's activation read times out.
        var ex = new TaskCanceledException("A task was canceled.");

        Assert.That(WarmUpRetryClassifier.IsTransientActivationCancellation(ex), Is.True);
    }

    [Test]
    public void Bare_operation_canceled_exception_is_a_transient_activation_cancellation()
    {
        var ex = new OperationCanceledException("The operation was canceled.");

        Assert.That(WarmUpRetryClassifier.IsTransientActivationCancellation(ex), Is.True);
    }

    [Test]
    public void Cancellation_wrapped_in_an_inner_chain_is_detected()
    {
        // Some grain-call faults arrive wrapped (e.g. an aggregate or an
        // Orleans transport exception carrying the cancellation as inner).
        var ex = new InvalidOperationException(
            "warm-up probe failed",
            new ApplicationException(
                "shard activation faulted",
                new TaskCanceledException("A task was canceled.")));

        Assert.That(WarmUpRetryClassifier.IsTransientActivationCancellation(ex), Is.True);
    }

    [Test]
    public void Non_cancellation_exception_is_not_a_transient_activation_cancellation()
    {
        var ex = new InvalidOperationException("cold tree - warm-up genuinely failed");

        Assert.That(WarmUpRetryClassifier.IsTransientActivationCancellation(ex), Is.False);
    }

    [Test]
    public void Non_cancellation_inner_chain_is_not_misclassified()
    {
        var ex = new InvalidOperationException(
            "outer",
            new TimeoutException("inner, but not a cancellation"));

        Assert.That(WarmUpRetryClassifier.IsTransientActivationCancellation(ex), Is.False);
    }

    [Test]
    public void Null_exception_is_not_a_transient_activation_cancellation()
    {
        Assert.That(WarmUpRetryClassifier.IsTransientActivationCancellation(null), Is.False);
    }

    [Test]
    public void No_compatible_silos_placement_failure_is_transient_placement_convergence()
    {
        // The exact shape the Orleans runtime surfaces out of
        // PlacementService.GetCompatibleSilos when the warm-up call races the
        // local silo becoming Active in membership (grain manifest not yet
        // published), for the local-placed LatticeGrain.
        var ex = new InvalidOperationException(
            "No active nodes are compatible with grain lattice and interface ol.gl version 0. "
            + "Known nodes with grain type: none. All known nodes compatible with interface version: none");

        Assert.That(WarmUpRetryClassifier.IsTransientPlacementConvergence(ex), Is.True);
    }

    [Test]
    public void Placement_convergence_wrapped_in_an_inner_chain_is_detected()
    {
        // The BackgroundService surfaces the placement fault wrapped: the host
        // rethrows it inside its own InvalidOperation. We must see through the
        // wrapper to the inner "no compatible nodes" message.
        var ex = new InvalidOperationException(
            "[silo] warm-up faulted",
            new InvalidOperationException(
                "No active nodes are compatible with grain lattice and interface ol.gl version 0. "
                + "Known nodes with grain type: none."));

        Assert.That(WarmUpRetryClassifier.IsTransientPlacementConvergence(ex), Is.True);
    }

    [Test]
    public void Unrelated_exception_is_not_transient_placement_convergence()
    {
        var ex = new InvalidOperationException("cold tree - warm-up genuinely failed");

        Assert.That(WarmUpRetryClassifier.IsTransientPlacementConvergence(ex), Is.False);
    }

    [Test]
    public void A_cancellation_is_not_misclassified_as_placement_convergence()
    {
        var ex = new TaskCanceledException("A task was canceled.");

        Assert.That(WarmUpRetryClassifier.IsTransientPlacementConvergence(ex), Is.False);
    }

    [Test]
    public void Null_exception_is_not_transient_placement_convergence()
    {
        Assert.That(WarmUpRetryClassifier.IsTransientPlacementConvergence(null), Is.False);
    }

    [Test]
    public void Orleans_response_timeout_is_a_transient_request_timeout()
    {
        // The exact shape Orleans raises client-side when a grain call
        // outlives the response timeout. The silo keeps executing the call,
        // so the next warm-up attempt inherits its progress.
        var ex = new TimeoutException(
            "Response did not arrive on time in 00:03:00 for message: Request "
            + "Orleans.Lattice.ILattice.WarmUpAsync(System.Threading.CancellationToken)");

        Assert.That(WarmUpRetryClassifier.IsTransientRequestTimeout(ex), Is.True);
    }

    [Test]
    public void Wrapped_response_timeout_is_a_transient_request_timeout()
    {
        // Orleans may rewrap the timeout as it crosses the serialization
        // envelope, so the predicate walks the whole inner chain.
        var ex = new InvalidOperationException(
            "warm-up failed",
            new TimeoutException("Response did not arrive on time in 00:03:00"));

        Assert.That(WarmUpRetryClassifier.IsTransientRequestTimeout(ex), Is.True);
    }

    [Test]
    public void Message_only_response_timeout_is_a_transient_request_timeout()
    {
        // Rewrapping can also lose the concrete type, leaving only the
        // message, which is why matching is by type OR fragment.
        var ex = new InvalidOperationException("Response did not arrive on time in 00:03:00");

        Assert.That(WarmUpRetryClassifier.IsTransientRequestTimeout(ex), Is.True);
    }

    [Test]
    public void Unrelated_exception_is_not_a_transient_request_timeout()
    {
        var ex = new InvalidOperationException("cold tree - warm-up genuinely failed");

        Assert.That(WarmUpRetryClassifier.IsTransientRequestTimeout(ex), Is.False);
    }

    [Test]
    public void A_cancellation_is_not_misclassified_as_a_request_timeout()
    {
        // TaskCanceledException has its own classifier; keeping the two
        // disjoint is what lets the retry loop pick the right backoff.
        var ex = new TaskCanceledException("A task was canceled.");

        Assert.That(WarmUpRetryClassifier.IsTransientRequestTimeout(ex), Is.False);
    }

    [Test]
    public void Null_exception_is_not_a_transient_request_timeout()
    {
        Assert.That(WarmUpRetryClassifier.IsTransientRequestTimeout(null), Is.False);
    }

    // The message the Layer 3 tree-size preseed surfaced at offset 98304, abbreviated.
    [TestCase("Table storage condition not Satisfied.  GrainType: internal, GrainId: bplusinternal/d760, TableName: TsGrainlatsz2, StoredETag: Unknown")]
    [TestCase("Status: 412 (The update condition specified in the request was not satisfied.)\nErrorCode: UpdateConditionNotSatisfied")]
    public void Grain_state_etag_conflict_wrapped_in_an_outer_exception_is_recognised(string message)
    {
        var ex = new InvalidOperationException("chunk failed", new InvalidOperationException(message));

        Assert.That(WarmUpRetryClassifier.IsTransientEtagConflict(ex), Is.True);
    }

    [Test]
    public void Unrelated_exception_is_not_an_etag_conflict()
    {
        Assert.That(WarmUpRetryClassifier.IsTransientEtagConflict(new InvalidOperationException("ErrorCode: OperationTimedOut")), Is.False);
        Assert.That(WarmUpRetryClassifier.IsTransientEtagConflict(null), Is.False);
    }

    // The message a bulk-load chunk surfaced on the Layer 3 rig, verbatim.
    [TestCase("Operation could not be completed within the specified time.\nRequestId:abc\nStatus: 500 (Operation could not be completed within the specified time.)\nErrorCode: OperationTimedOut")]
    [TestCase("ErrorCode: OperationTimedOut")]
    [TestCase("The server is busy.\nStatus: 503\nErrorCode: ServerBusy")]
    public void Azure_storage_server_timeout_or_busy_is_a_transient_storage_timeout(string message)
    {
        Assert.That(WarmUpRetryClassifier.IsTransientStorageTimeout(new InvalidOperationException(message)), Is.True);
    }

    [Test]
    public void Storage_timeout_wrapped_in_an_outer_exception_is_recognised()
    {
        var ex = new InvalidOperationException("outer", new InvalidOperationException("ErrorCode: OperationTimedOut"));

        Assert.That(WarmUpRetryClassifier.IsTransientStorageTimeout(ex), Is.True);
    }

    [TestCase("Status: 409 (The specified entity already exists.)\nErrorCode: EntityAlreadyExists")]
    [TestCase("Status: 403\nErrorCode: AuthorizationPermissionMismatch")]
    [TestCase("")]
    public void Other_storage_failures_are_not_transient_storage_timeouts(string message)
    {
        Assert.That(WarmUpRetryClassifier.IsTransientStorageTimeout(new InvalidOperationException(message)), Is.False);
    }

    [Test]
    public void Null_exception_is_not_a_transient_storage_timeout()
    {
        Assert.That(WarmUpRetryClassifier.IsTransientStorageTimeout(null), Is.False);
    }
}
