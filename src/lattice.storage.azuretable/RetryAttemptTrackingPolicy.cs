using System.Diagnostics;
using System.Globalization;
using Azure.Core;
using Azure.Core.Pipeline;

namespace Orleans.Lattice.Storage.AzureTable;

/// <summary>
/// Per-retry <see cref="HttpPipelinePolicy"/> that increments
/// <see cref="LatticeMetrics.ProviderRetryAttempts"/> exactly once per
/// retry attempt the Azure SDK performs on a request - regardless of
/// whether the retry ultimately succeeds.
/// <para>
/// <b>Why.</b> The Phase A scaling diagnostic
/// found a 5-100x gap
/// between caller-observed wall p99 (700-1,700 ms) and Azure Tables
/// server-timing p99 (10-130 ms) on the WAL hot path. That signature
/// is the canonical fingerprint of retry storms whose retries
/// eventually succeed - so they never increment the existing
/// <see cref="LatticeMetrics.ProviderRetryExhausted"/> counter, which
/// only fires when the SDK gives up. This policy fills the gap by
/// recording <i>attempted</i> retries with the HTTP status that
/// triggered each retry, so dashboards can attribute wall-time
/// inflation to SDK backoff directly.
/// </para>
/// <para>
/// <b>How.</b> Registered at
/// <see cref="HttpPipelinePosition.PerRetry"/>, the policy is invoked
/// once per attempt including the initial try. The policy uses
/// <see cref="HttpMessage.SetProperty(string, object)"/> /
/// <see cref="HttpMessage.TryGetProperty(string, out object)"/> to
/// track attempt count off the message itself - the first invocation
/// stamps a marker and is a no-op for the counter; every subsequent
/// invocation sees the marker, captures the previous attempt's
/// status from <see cref="HttpMessage.Response"/>, and increments the
/// counter. Transport-level retries that surface no HTTP response
/// (e.g. a network exception before any header bytes arrived) are
/// tagged with <c>0</c> so the counter still increments and is
/// distinguishable in dashboards.
/// </para>
/// <para>
/// <b>Cardinality.</b> Tags only by HTTP status (small bounded set);
/// per-tree / per-shard correlation is intentionally omitted to keep
/// the counter's cardinality low on multi-tenant silos. Per-shard
/// failure attribution is covered by
/// <see cref="LatticeMetrics.ProviderRetryExhausted"/>, which fires
/// rarely and already carries shard tags.
/// </para>
/// <para>
/// <b>Storage pressure per account (epic #6907, item #6909).</b> An
/// instance bound to a storage target also records every attempt that
/// reached storage as a request against that target, with its latency
/// (a transport fault is a failed request), and notes each retry against
/// the target as well as the process-wide tally the replay governor
/// reads. <see cref="AzureTableWalStorageProvider"/> binds the instance
/// it attaches to its own account; <see cref="Instance"/> names no
/// target and feeds the process-wide tally only.
/// </para>
/// </summary>
public sealed class RetryAttemptTrackingPolicy : HttpPipelinePolicy
{
    /// <summary>
    /// Property name used to stash the attempt marker on the
    /// <see cref="HttpMessage"/>. Lives in the message's property
    /// bag; the SDK creates a fresh <see cref="HttpMessage"/> per
    /// pipeline invocation, so the marker's lifetime is exactly one
    /// request's full retry chain.
    /// </summary>
    private const string AttemptMarkerProperty = "Orleans.Lattice.RetryAttemptTrackingPolicy.Attempted";

    /// <summary>
    /// Shared instance. The policy is stateless across messages (it
    /// keys all per-attempt state off the <see cref="HttpMessage"/>
    /// itself), so a single instance is safe to attach to every
    /// <see cref="HttpPipeline"/> the provider builds. It names no
    /// storage target, so it feeds the process-wide pressure tally
    /// only; the provider attaches a target-bound instance instead.
    /// </summary>
    public static readonly RetryAttemptTrackingPolicy Instance = new();

    // The storage pressure tallies of the account every request through this
    // pipeline reaches (epic #6907, item #6909), or null for Instance.
    private readonly StoragePressureTally? _pressure;

    /// <summary>
    /// Creates a policy that records requests and retries against no storage
    /// target; equivalent to <see cref="Instance"/>.
    /// </summary>
    public RetryAttemptTrackingPolicy()
    {
    }

    /// <summary>
    /// Creates a policy bound to the storage target of the pipeline it is
    /// attached to (epic #6907, item #6909): every attempt is recorded as a
    /// <see cref="StorageCallKind.Request"/> with its latency, and every retry
    /// is noted against <paramref name="pressure"/> as well as the process-wide
    /// tally.
    /// </summary>
    /// <param name="pressure">The target's tallies, or <see langword="null"/> for none.</param>
    internal RetryAttemptTrackingPolicy(StoragePressureTally? pressure)
    {
        _pressure = pressure;
    }

    /// <summary>The tallies this policy records against, or <see langword="null"/>.</summary>
    internal StoragePressureTally? Pressure => _pressure;

    /// <inheritdoc/>
    public override void Process(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
    {
        RecordIfRetry(message);
        var started = Stopwatch.GetTimestamp();
        var completed = false;
        try
        {
            ProcessNext(message, pipeline);
            completed = true;
        }
        finally
        {
            RecordAttempt(message, started, completed);
        }
    }

    /// <inheritdoc/>
    public override async ValueTask ProcessAsync(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
    {
        RecordIfRetry(message);
        var started = Stopwatch.GetTimestamp();
        var completed = false;
        try
        {
            await ProcessNextAsync(message, pipeline).ConfigureAwait(false);
            completed = true;
        }
        finally
        {
            RecordAttempt(message, started, completed);
        }
    }

    /// <summary>
    /// Records one attempt as a storage request against the pipeline's target:
    /// its latency, and a failure when it surfaced no response (a transport
    /// fault). An attempt the saturation short-circuit answered synthetically
    /// never reached storage, so it is not a request.
    /// </summary>
    private void RecordAttempt(HttpMessage message, long started, bool completed)
    {
        if (_pressure is null || (completed && SaturationAwareRetryPolicy.IsShortCircuitResponse(message)))
        {
            return;
        }

        var cancelled = !completed && message.CancellationToken.IsCancellationRequested;
        _pressure.RecordSince(StorageCallKind.Request, started, failed: !completed && !cancelled);
    }

    private void RecordIfRetry(HttpMessage message)
    {
        // First attempt for this message: stamp the marker and return.
        // The PerRetry pipeline position guarantees we are re-invoked
        // for every retry attempt on the same HttpMessage instance, so
        // subsequent invocations observe the marker and treat the call
        // as a retry attempt.
        if (!message.TryGetProperty(AttemptMarkerProperty, out _))
        {
            message.SetProperty(AttemptMarkerProperty, BoxedTrue);
            return;
        }

        // The previous attempt's Response is what the SDK's retry
        // policy inspected to decide a retry was warranted. A
        // transport-level failure with no HTTP exchange leaves
        // HasResponse false; tag those with status 0 so the counter
        // still increments and dashboards can separate transport
        // retries from HTTP-status retries.
        var status = message.HasResponse ? message.Response.Status : 0;
        StoragePressureRecorder.NoteStorageRetry(_pressure, status);
        LatticeMetrics.ProviderRetryAttempts.Add(1,
            new KeyValuePair<string, object?>(LatticeMetrics.TagStatus,
                status.ToString(CultureInfo.InvariantCulture)),
            LatticeTenantLabel.Platform);
    }

    /// <summary>
    /// Pre-boxed <see langword="true"/> so the per-message
    /// <see cref="HttpMessage.SetProperty(string, object)"/> stamp
    /// allocates zero on every first-attempt invocation. The marker
    /// value is opaque to the policy; only its presence matters.
    /// </summary>
    private static readonly object BoxedTrue = true;
}
