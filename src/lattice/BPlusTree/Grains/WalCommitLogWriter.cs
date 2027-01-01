using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.Options;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Default <see cref="ICommitLogWriter"/> registered by
/// <see cref="Orleans.Lattice.LatticeServiceCollectionExtensions.AddLattice"/>.
/// Routes a producer-built <see cref="WalRecord"/> to the per-shard
/// <see cref="IWalShardGrain.AppendAsync"/> entry point so the caller
/// observes the per-shard sequence number.
/// <para>
/// Producer call sites (the leaf grain's foreground commit path, the
/// shard-root saga terminal path) construct the <see cref="WalRecord"/>
/// directly and forward it through this adapter. The adapter applies
/// two producer-side stamps that are uniform across every leaf in the
/// tree and therefore live on the adapter rather than at every call
/// site:
/// </para>
/// <list type="bullet">
///   <item><description><see cref="WalRecord.Mode"/> from the registered
///   <see cref="ILatticeMergeModeResolver"/>; defaults to
///   <see cref="LatticeMergeMode.LwwRegister"/> when no resolver is
///   registered (single-cluster deployments).</description></item>
///   <item><description><see cref="WalRecord.OriginClusterId"/>
///   fallback from the registered
///   <see cref="ILatticeOriginClusterIdResolver"/> when the producer
///   did not stamp an origin (a remote replay's origin already wins
///   when present, mirroring the historical converter behaviour).</description></item>
/// </list>
/// <para>
/// Bypasses <c>IReplogSink</c> by design - the replication-package sink
/// seam returns <see cref="System.Threading.Tasks.Task"/> rather than
/// <see cref="System.Threading.Tasks.Task{Long}"/>, and the leaf
/// commit path needs the assigned offset to drive replay coordination
/// after a leaf reactivation.
/// </para>
/// <para>
/// A complementary short-circuit on the replication mutation observer
/// suppresses double WAL appends from the post-commit observer dispatch
/// when the foreground commit path has already appended the same
/// mutation.
/// </para>
/// </summary>
internal sealed class WalCommitLogWriter(
    IGrainFactory grainFactory,
    IOptionsMonitor<LatticeOptions> options,
    LatticeOptionsResolver optionsResolver,
    ILatticeMergeModeResolver modeResolver,
    ILatticeOriginClusterIdResolver clusterIdResolver,
    IWalSaturationSignal? saturationSignal = null) : IFencedCommitLogWriter
{
    // Per-(tree, partition) pending-append tracker. The append paths
    // create one PendingAppend per dispatch, link it into the partition's
    // chain at Enqueued, mutate Stage at every milestone, and unlink at
    // Acked / Failed. The StallWatchdog walks _trackers from a heap
    // snapshot when the silo wedges so the dominant stuck stage is
    // attributable per partition without a source walk. See the
    // PendingAppend / WalAppendStage docstrings for the full lifecycle.
    //
    // Static so the watchdog has a fixed root to find; the field is
    // never read in production code paths (the per-instance Append paths
    // own the only references). Trackers are stateless wrt drain: drain
    // state lives on the per-instance _drainCts below, not on the
    // shared tracker, so disposing one writer never poisons a tracker
    // that a sibling (or a successor in an in-process test fixture)
    // would resolve from the same map.
    internal static readonly ConcurrentDictionary<(string TreeId, int Partition), PartitionTracker> _trackers
        = new();

    // Per-(tree, shard) cumulative dispatch-timeout trip counter,
    // incremented every time the writer abandons an outbound
    // IWalShardGrain.AppendAsync / AppendBatchAsync await because
    // the per-tree WalAppendDispatchTimeout fired. Read by the silo-
    // scoped saturation sampler that backs IWalSaturationSignal: the
    // sampler subtracts the previous tick's reading to derive the
    // per-window trip delta and uses it to drive the Saturated state
    // when the delta crosses WalSaturationDispatchTimeoutThreshold.
    // Static so the sampler has a fixed root to find (the sampler is
    // a hosted singleton constructed off the same DI container as the
    // writer); zero per-call allocation cost - dispatch-timeout trips
    // are exceptional, not a hot path.
    internal static readonly ConcurrentDictionary<(string TreeId, int Shard), long> _dispatchTimeoutCounts
        = new();

    // Per-(tree, shard) cumulative provider-failure counter,
    // incremented every time the writer observes a non-timeout, non-
    // cancellation exception escape from an outbound
    // IWalShardGrain.AppendAsync / AppendBatchAsync RPC. Captures
    // the third saturation regime (the 409-Conflict burst on Azure
    // Tables single-account, an SDK retry-exhausted failure on any
    // provider, etc.) that the dispatch-timeout counter cannot reach
    // because the provider's terminal failure surfaces well within
    // the dispatch deadline. The silo-scoped saturation sampler
    // subtracts the previous tick's reading to derive the per-window
    // failure delta and uses it to drive the Saturated state when the
    // delta crosses WalSaturationProviderFailureRateThreshold.
    // Caller-cancellation paths are deliberately excluded (an
    // OperationCanceledException whose token matches the caller's CT)
    // so a healthy caller-driven cancellation never inflates the
    // saturation signal. Same static-singleton shape as
    // _dispatchTimeoutCounts so the sampler can read both maps off a
    // fixed root regardless of writer-instance lifetime in tests.
    internal static readonly ConcurrentDictionary<(string TreeId, int Shard), long> _providerFailureCounts
        = new();

    // Per-(tree, shard) cumulative flush-latency trip counter,
    // incremented every time the WAL shard grain observes a provider
    // flush whose wall-clock duration met or exceeded the per-tree
    // LatticeOptions.WalSaturationFlushLatencyThreshold. Captures the
    // small-batch workload-shape blind spot the other three classifier
    // inputs miss: under a per-call entries=1 workload (single-entry
    // SetAsync) the per-partition admission semaphore never reaches
    // the throttled ratio so the depth-ratio path never trips, the
    // writer's dispatch-deadline takes too long to surface, and
    // terminal provider failures arrive late in the regime. A
    // sustained slow-flush regime is the leading-edge signal on these
    // shapes. The silo-scoped saturation sampler subtracts the
    // previous tick's reading to derive the per-window trip delta and
    // applies the consecutive-window check on
    // LatticeOptions.WalSaturationFlushLatencySampleWindows. Same
    // static-singleton shape as _providerFailureCounts so the sampler
    // can read every classifier-input map off a fixed root regardless
    // of WalShardGrain activation lifetime in tests.
    internal static readonly ConcurrentDictionary<(string TreeId, int Shard), long> _flushLatencyTripCounts
        = new();

    // Legacy routed HLC high-water mark. Never use it for drain age: mutation
    // stamps and append offsets are independent (compaction and replication).
    internal static readonly ConcurrentDictionary<string, long> _walHeadWallClockTicks
        = new(StringComparer.Ordinal);

    internal static readonly ConcurrentDictionary<string, ConcurrentDictionary<int, WalAppendTimeline>> _walAppendTimes
        = new(StringComparer.Ordinal);

    internal static void RecordAppend(string treeId, int partition, long offset, long utcTicks)
        => _walAppendTimes.GetOrAdd(treeId, static _ => new())
            .GetOrAdd(partition, static _ => new()).Record(offset, utcTicks);

    // Advances the per-tree WAL head wall clock to <paramref name="wallClockTicks"/>
    // when it is newer than the current reading. A non-positive tick (e.g. a
    // range-delete entry carrying HybridLogicalClock.Zero) is ignored so it
    // cannot lower the head. Lock-free monotonic max.
    internal static void RecordWalHead(string treeId, long wallClockTicks)
    {
        if (wallClockTicks <= 0)
        {
            return;
        }
        _walHeadWallClockTicks.AddOrUpdate(
            treeId,
            static (_, incoming) => incoming,
            static (_, prev, incoming) => incoming > prev ? incoming : prev,
            wallClockTicks);
    }

    // Per-instance drain CTS. Each WalCommitLogWriter owns its own
    // token; DrainAsync cancels it; AcquireAsync observes it alongside
    // the caller's CT. Because the token lives on the writer instance
    // (not on the process-wide PartitionTracker), a writer's drain
    // cannot reach traffic dispatched through a peer writer instance
    // - that's the multi-silo correctness property the original
    // tracker-state design quietly broke for in-process test fixtures
    // that share the static _trackers map across successive silo
    // builds.
    //
    // Constructed eagerly so the token is non-default from the first
    // dispatch. Never disposed - the writer is a DI singleton with
    // process lifetime; the CTS is a small heap object the GC reclaims
    // at process exit.
    private readonly CancellationTokenSource _drainCts = new();

    // (#3348) The partition-scoped view of the saturation signal,
    // resolved once at construction so the gate's hot path costs a
    // null-check on a readonly field rather than a type test per
    // append.
    //
    // Null whenever the injected IWalSaturationSignal does not carry
    // the internal partition-scoped surface - a foreign implementation,
    // or one standing behind a dynamic proxy (a mocking framework, a DI
    // interception decorator). The gate then falls back to the
    // tree-wide verdict, which is strictly more restrictive and
    // byte-identical to the pre-#3348 behaviour, so the fallback is
    // fail-closed. See IWalPartitionSaturationSignal for why the
    // partition surface is a separate internal interface rather than a
    // default interface method on the public one.
    private readonly IWalPartitionSaturationSignal? _partitionSaturationSignal
        = saturationSignal as IWalPartitionSaturationSignal;

    // Writer-level drain flag. Flipped at DrainAsync entry so
    // GetTracker calls during shutdown fast-fail with
    // InvalidOperationException instead of registering fresh dispatches
    // that would race against the drain.
    private volatile bool _isDraining;

    /// <summary>
    /// Partition grain references every append resolves (#6896): resolving one
    /// formats its key, reads the interface's grain type through reflection and
    /// builds a fresh proxy, which a CPU profile of 64-key atomic sagas put at
    /// about 1.5% of a silo's managed CPU on this path alone. Bounded by
    /// clearing, as <see cref="WalCommitLogReader"/>'s cache is, since a
    /// reference is cheap to resolve again.
    /// </summary>
    private readonly ConcurrentDictionary<(string TreeId, int Partition), IWalShardGrain> _shardGrains = new();

    private const int MaxCachedShardGrains = 4096;

    private IWalShardGrain ShardGrain(string treeId, int partition)
    {
        if (_shardGrains.TryGetValue((treeId, partition), out var grain))
            return grain;

        if (_shardGrains.Count >= MaxCachedShardGrains)
            _shardGrains.Clear();
        grain = grainFactory.GetGrain<IWalShardGrain>($"{treeId}/{partition}");
        _shardGrains[(treeId, partition)] = grain;
        return grain;
    }

    private PartitionTracker GetTracker(string treeId, int partition)
    {
        // Pre-drain gate at the writer level: refuse to route a
        // dispatch through a writer instance that has already begun
        // draining. Reads the writer-local flag, not any tracker state,
        // so successor writers in the same process see a clean gate.
        if (WalAdmissionGateCore.IsDispatchRefused(_isDraining))
        {
            // Typed shutdown-back-pressure exception (part of the
            // typed shutdown-refusal surface exposed by the public
            // LatticeShuttingDownException type). Derives
            // from InvalidOperationException so the historical catch-
            // by-type call sites still match, but lets callers that
            // care about the shutdown regime detect it cleanly via
            // `is LatticeShuttingDownException` without parsing
            // exception messages. The downstream
            // WalCommitLogWriter.AppendAsync / AppendBatchAsync
            // dispatch-deadline catches preserve the typed exception
            // when they discriminate the drain-release path from the
            // genuine dispatch-deadline path (the message-substring
            // check on WalDrainBudget still works because this
            // exception's message names WalDrainBudget too).
            throw new LatticeShuttingDownException(
                $"WAL append dispatch to tree '{treeId}' partition {partition} refused: the owning WalCommitLogWriter is shutting down ({nameof(LatticeOptions.WalDrainBudget)}).");
        }
        return _trackers.GetOrAdd((treeId, partition),
            static (key, resolver) => new PartitionTracker(key.TreeId, key.Partition, resolver),
            optionsResolver);
    }

    /// <summary>
    /// Increments the per-(tree, shard) cumulative provider-failure
    /// counter consumed by the silo-scoped saturation sampler. Invoked
    /// from the writer's broad catches whenever a downstream
    /// <see cref="IWalShardGrain"/> RPC fails for a reason other than
    /// the writer's own dispatch-deadline timeout (already counted via
    /// <see cref="_dispatchTimeoutCounts"/>) and other than caller-
    /// driven cancellation. <see cref="ConcurrentDictionary{TKey, TValue}.AddOrUpdate(TKey, System.Func{TKey, TValue}, System.Func{TKey, TValue, TValue})"/>
    /// runs under the dictionary's internal striped-lock so concurrent
    /// dispatches from peer call sites cannot drop an increment.
    /// </summary>
    private static void IncrementProviderFailureCount(string treeId, int partition)
    {
        _providerFailureCounts.AddOrUpdate(
            (treeId, partition),
            static _ => 1L,
            static (_, prior) => prior + 1L);
    }

    /// <summary>
    /// Increments the per-(tree, shard) cumulative flush-latency trip
    /// counter consumed by the silo-scoped saturation sampler. Invoked
    /// from <c>WalShardGrain</c> after a provider flush whose wall-
    /// clock duration met or exceeded
    /// <see cref="LatticeOptions.WalSaturationFlushLatencyThreshold"/>.
    /// Hot-path-cheap: a single <see cref="ConcurrentDictionary{TKey, TValue}.AddOrUpdate(TKey, System.Func{TKey, TValue}, System.Func{TKey, TValue, TValue})"/>
    /// under the dictionary's internal striped-lock; the caller already
    /// owns the wall-clock measurement so this is purely
    /// fire-and-forget book-keeping.
    /// </summary>
    internal static void RecordFlushLatencyTrip(string treeId, int shard)
    {
        _flushLatencyTripCounts.AddOrUpdate(
            (treeId, shard),
            static _ => 1L,
            static (_, prior) => prior + 1L);
    }

    /// <summary>
    /// The refusal a write caller receives when the writer's dispatch deadline
    /// (<see cref="LatticeOptions.WalAppendDispatchTimeout"/>) gives up on a WAL shard call
    /// (issue #6865). The call may still complete and its append land, so the outcome is
    /// unknown: <see cref="LatticeSaturationSource.WalStorageFault"/>, with the deadline's
    /// <see cref="TimeoutException"/> as the inner exception.
    /// </summary>
    internal static LatticeSaturatedException DispatchDeadlineRefusal(string treeId, TimeoutException deadline)
    {
        LatticeMetrics.RecordSaturationRefusal(treeId, LatticeSaturationSource.WalStorageFault);
        return new LatticeSaturatedException(
            $"{deadline.Message} The append's outcome is unknown: the WAL shard call may still complete. Back off, then retry; re-issuing the same write is safe for an idempotent write such as a set.",
            treeId,
            LatticeSaturationSource.WalStorageFault,
            deadline);
    }

    /// <summary>
    /// The refusal a write caller receives when the writer's per-partition admission
    /// semaphore stays full past <see cref="LatticeOptions.WalAppendDispatchTimeout"/>
    /// (issue #6865). Nothing was dispatched, so nothing was written:
    /// <see cref="LatticeSaturationSource.WalAdmission"/>, with the admission deadline's
    /// <see cref="TimeoutException"/> as the inner exception.
    /// </summary>
    internal static LatticeSaturatedException AdmissionTimeoutRefusal(string treeId, TimeoutException deadline)
    {
        LatticeMetrics.RecordSaturationRefusal(treeId, LatticeSaturationSource.WalAdmission);
        return new LatticeSaturatedException(
            $"{deadline.Message} The append was not dispatched, so nothing was written. Back off, then retry.",
            treeId,
            LatticeSaturationSource.WalAdmission,
            deadline);
    }

    /// <summary>
    /// Returns true when the supplied exception is one of the shapes
    /// the provider-failure counter must exclude (so a cancellation
    /// event or a peer-silo / writer drain release never inflates
    /// the saturation signal):
    /// <list type="bullet">
    /// <item><description>Any <see cref="OperationCanceledException"/>
    /// regardless of which token it carries. Cancellation is an
    /// abandonment-of-the-call event, not a "provider failed" event:
    /// the caller stopped waiting (caller-driven) or the writer
    /// stopped waiting (deadline-driven - already attributed via the
    /// separate dispatch-deadline catch + the
    /// <c>WalAppendDispatchTimeouts</c> counter). Counting either
    /// shape as a provider failure would inflate the saturation
    /// signal during routine control-flow events.</description></item>
    /// <item><description><see cref="LatticeShuttingDownException"/>
    /// from this writer's drain gate or from a downstream peer's
    /// drain gate. The shutdown regime is its own caller-detectable
    /// surface; counting it as a "provider failure" would conflate
    /// the steady-state saturation regime with the one-way
    /// shutdown-back-pressure regime.</description></item>
    /// </list>
    /// All other exception shapes (SDK-retry-exhausted failures,
    /// 409-Conflict bursts, transient transport errors that are not
    /// cancellation) flow through to <see cref="IncrementProviderFailureCount"/>.
    /// </summary>
    internal static bool IsExcludedFromProviderFailureCount(Exception ex)
    {
        // Shutdown back-pressure - distinct regime from provider
        // saturation, has its own typed caller-detection surface.
        if (ex is LatticeShuttingDownException) return true;
        // All cancellation events are abandonments, not provider
        // failures. The token-slot inspection performed by an earlier
        // implementation could not distinguish caller-driven OCEs
        // from writer-deadline-linked OCEs reliably because the
        // writer's bounded-deadline branch wraps the caller's token
        // in a linked CTS, so the OCE that escapes a cancelled
        // grain.AppendAsync carries the linked token, not the bare
        // caller token. The conservative rule "no OCE counts toward
        // provider failure" is both simpler and correct.
        if (ex is OperationCanceledException) return true;
        // A clock-floor refusal (issue #4586) is the partition rejecting a
        // stale stamp before any provider work, not a provider failure.
        if (ex is WalStampBelowFloorException) return true;
        // An append-fence rejection (epic #5605) is a superseded leaf activation
        // refused before any provider work; its seam retries it against the live
        // activation. It must never feed a provider-health or saturation signal.
        if (ex is LeafRetiredException { ActivationSuperseded: true }) return true;
        // A hand-off close's routing-generation rejection (member 2) is the same kind
        // of pre-provider refusal, retried from the shard root.
        if (ex is WalRoutingGenerationStaleException) return true;
        return false;
    }

    /// <summary>
    /// Pre-admission saturation gate: when the optional
    /// <see cref="IWalSaturationSignal"/> reports
    /// <see cref="WalSaturationState.Saturated"/> for
    /// <paramref name="treeId"/>, awaits the recovery up to
    /// <paramref name="budget"/> before letting the caller proceed
    /// into the per-partition admission semaphore. On budget expiry
    /// with the tree still <see cref="WalSaturationState.Saturated"/>
    /// throws <see cref="LatticeSaturatedException"/> so the caller
    /// sees the back-pressure as a typed refusal in bounded time
    /// instead of parking on the admission semaphore for up to
    /// <see cref="LatticeOptions.WalAppendDispatchTimeout"/>.
    /// <para>
    /// <b>Fast paths.</b> No-op when no signal is registered
    /// (single-node / unit-test deployments build the writer without
    /// the signal). No-op when <paramref name="budget"/> is
    /// <see cref="TimeSpan.Zero"/> (the operator opted out of the
    /// gate; the historical pre-admission-gate behaviour applies). No-op when
    /// the signal reports <see cref="WalSaturationState.Healthy"/> or
    /// <see cref="WalSaturationState.Throttled"/> (the natural lead-up
    /// regime - dispatching through it is correct, the per-partition
    /// admission semaphore handles the back-pressure naturally).
    /// </para>
    /// <para>
    /// <b>Cancellation.</b> Caller-supplied cancellation surfaces as
    /// <see cref="OperationCanceledException"/> as expected. The drain
    /// token short-circuits the saturation wait by surfacing a
    /// <see cref="LatticeShuttingDownException"/> (so the caller's
    /// catch-by-type continues to work and the drain release is
    /// attributable separately from the saturation refusal).
    /// </para>
    /// </summary>
    /// <param name="treeId">Tree id whose saturation signal to consult.</param>
    /// <param name="partition">Writer partition (for metric and exception attribution).</param>
    /// <param name="budget">Budget to wait on <c>WaitForHealthyAsync</c> before refusing.</param>
    /// <param name="callBudget">Per-top-level-call share of gate waiting.</param>
    /// <param name="acuteOnly">(#3348) <see cref="LatticeOptions.WalSaturationAcuteOnly"/>:
    /// when set, a parked caller resumes as soon as the partition leaves
    /// Saturated - the same condition a fresh caller passes the gate on - rather
    /// than waiting for Healthy.</param>
    /// <param name="cancellationToken">Caller-supplied cancellation.</param>
    /// <param name="drainToken">Writer-supplied drain token.</param>
    private async ValueTask GateOnSaturationAsync(
        string treeId,
        int partition,
        TimeSpan budget,
        TimeSpan callBudget,
        bool acuteOnly,
        CancellationToken cancellationToken,
        CancellationToken drainToken)
    {
        if (saturationSignal is null) return;
        if (budget == TimeSpan.Zero) return;
        // (#3348) Partition-scoped, not tree-scoped. The tree-wide
        // verdict is a max across every partition, so consulting it here
        // let one partition at its admission cap refuse appends routed
        // at its idle siblings - turning a single hot partition into a
        // tree-wide write stall, and reporting it against the innocent
        // partition below. Tree-wide causes are still reflected in every
        // partition's state, so narrowing the gate does not lose them.
        var state = GetGateState(treeId, partition);
        if (state != WalSaturationState.Saturated) return;

        // (#3348) Charge this wait against the enclosing top-level call's
        // remaining share. Without this the three nested retry layers on the
        // write path each open a fresh `budget`, multiplying a 5 s bound into
        // the 90 s branches observed at 8 silos. Zero here means the call has
        // already spent its share, so the gate refuses without waiting again
        // rather than granting a fresh one.
        var effectiveBudget = ResolveEffectiveGateBudget(budget, callBudget);
        var callBudgetExhausted = effectiveBudget == TimeSpan.Zero;
        // The per-call bound is what an operator should be told about whenever
        // it is the binding constraint, not only when it is fully spent. A
        // wait truncated from 5 s to 1.2 s because the call had 1.2 s left is
        // a per-call refusal; blaming the per-append budget there would send
        // the operator to raise a knob that was never reached.
        var callBudgetBinding = callBudgetExhausted || effectiveBudget != budget;

        // Saturated regime observed. Park on WaitForHealthyAsync up
        // to the effective budget, observing both the caller's token
        // and the writer's drain token via a linked CTS.
        CancellationTokenSource? linkedCts = null;
        try
        {
            if (!callBudgetExhausted)
            {
                linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, drainToken);
                if (effectiveBudget != Timeout.InfiniteTimeSpan)
                {
                    linkedCts.CancelAfter(effectiveBudget);
                }
                try
                {
                    await WaitForGateHealthyAsync(treeId, partition, acuteOnly, linkedCts.Token);
                    // Recovery observed within the budget; the caller
                    // proceeds into the admission semaphore as normal.
                    return;
                }
                catch (OperationCanceledException)
                {
                    // Disambiguate the three cancellation sources, in
                    // priority order: caller-driven cancellation wins (the
                    // caller asked to abandon), drain cancellation second
                    // (the silo is shutting down), budget expiry last
                    // (the saturation regime persisted past the budget).
                    if (cancellationToken.IsCancellationRequested)
                    {
                        throw;
                    }
                    if (drainToken.IsCancellationRequested)
                    {
                        throw new LatticeShuttingDownException(
                            $"WAL append dispatch to tree '{treeId}' partition {partition} refused: the owning WalCommitLogWriter is shutting down ({nameof(LatticeOptions.WalDrainBudget)}).");
                    }
                }
            }
            else
            {
                // The call's share is spent, so there is no wait to observe
                // cancellation on. Honour an already-cancelled caller token
                // ahead of the refusal so abandonment still wins.
                cancellationToken.ThrowIfCancellationRequested();
            }

            // Budget expiry: re-check the signal once - if the
            // partition recovered between the wait expiring and us
            // re-reading, suppress the refusal so a borderline
            // recovery is not penalised.
            if (GetGateState(treeId, partition) != WalSaturationState.Saturated)
            {
                return;
            }
            LatticeMetrics.WalAppendAdmissionSaturationRefusals.Add(
                1,
                new KeyValuePair<string, object?>(LatticeMetrics.TagTree, optionsResolver.GetMetricTreeId(treeId)),
                new KeyValuePair<string, object?>(LatticeMetrics.TagPartition, partition),
                LatticeTenantLabel.ForTree(treeId));
            LatticeMetrics.RecordSaturationRefusal(treeId, LatticeSaturationSource.WalAdmission);
            var bound = callBudgetBinding
                ? $"the enclosing call exhausted its {nameof(LatticeOptions.WalAdmissionSaturationCallBudget)} ({callBudget}) waiting at this gate"
                : $"the saturation signal for this partition stayed Saturated beyond {nameof(LatticeOptions.WalAdmissionSaturationWaitBudget)} ({budget})";
            throw new LatticeSaturatedException(
                $"WAL append dispatch to tree '{treeId}' partition {partition} refused: {bound}; offered load is exceeding the storage layer's sustained drain rate. The caller should back off and retry once the signal returns to Healthy.",
                treeId,
                LatticeSaturationSource.WalAdmission);
        }
        finally
        {
            linkedCts?.Dispose();
        }
    }

    /// <summary>
    /// (#3348) Resolves how long this individual wait may park at the
    /// saturation gate, as the lesser of the per-append
    /// <see cref="LatticeOptions.WalAdmissionSaturationWaitBudget"/> and
    /// whatever remains of the enclosing top-level call's
    /// <see cref="LatticeOptions.WalAdmissionSaturationCallBudget"/>.
    /// <para>
    /// Returns <see cref="TimeSpan.Zero"/> when the call's share is already
    /// spent, which the caller reads as "refuse now" rather than as the
    /// gate-disabled meaning <see cref="TimeSpan.Zero"/> carries on the
    /// per-append budget - that case is short-circuited before this is called.
    /// </para>
    /// <para>
    /// Falls back to the per-append budget unchanged when the per-call budget
    /// is infinite (the default, so behaviour is untouched unless a host opts
    /// in) or when no ambient call-start stamp is present, which is the case
    /// for convergence-only and background writes that never passed through a
    /// public entry-point.
    /// </para>
    /// </summary>
    private static TimeSpan ResolveEffectiveGateBudget(TimeSpan appendBudget, TimeSpan callBudget)
    {
        if (callBudget == Timeout.InfiniteTimeSpan) return appendBudget;

        var startTicks = LatticeTransactionContext.CallStartUtcTicks;
        if (startTicks is null) return appendBudget;

        // Wall-clock difference, because the stamp crosses silos where
        // monotonic tick origins are not comparable. A clock stepping
        // backwards yields a negative elapsed and so a remaining larger than
        // the budget; clamping to the budget keeps the bound honest either way.
        var elapsedTicks = DateTimeOffset.UtcNow.UtcTicks - startTicks.Value;
        var remainingTicks = callBudget.Ticks - elapsedTicks;
        if (remainingTicks <= 0) return TimeSpan.Zero;

        var remaining = TimeSpan.FromTicks(Math.Min(remainingTicks, callBudget.Ticks));
        if (appendBudget == Timeout.InfiniteTimeSpan) return remaining;
        return appendBudget < remaining ? appendBudget : remaining;
    }

    /// <summary>
    /// (#3348) Reads the saturation verdict the writer's admission gate
    /// should act on: partition-scoped when the injected signal carries
    /// <see cref="IWalPartitionSaturationSignal"/>, otherwise the
    /// tree-wide verdict.
    /// <para>
    /// The fallback is deliberately the more restrictive of the two - a
    /// tree reads Saturated whenever <i>any</i> partition is - so an
    /// implementation that cannot answer per partition keeps exactly
    /// the pre-#3348 gating rather than silently losing back-pressure.
    /// </para>
    /// </summary>
    private WalSaturationState GetGateState(string treeId, int partition)
        => _partitionSaturationSignal is { } partitionSignal
            ? partitionSignal.GetCurrentState(treeId, partition)
            : saturationSignal!.GetCurrentState(treeId);

    /// <summary>
    /// (#3348) The await-able sibling of
    /// <see cref="GetGateState(string, int)"/>, with the same
    /// partition-scoped-when-available, tree-scoped-otherwise
    /// resolution.
    /// </summary>
    /// <remarks>
    /// (#3348) With <paramref name="untilNotSaturated"/> set the
    /// partition-scoped wait resumes once the partition leaves Saturated. The
    /// tree-scoped fallback keeps its Healthy condition regardless: it is the
    /// fail-closed shape for a signal that cannot answer per partition, and a
    /// foreign implementation offers no weaker wait to relax it to.
    /// </remarks>
    private Task WaitForGateHealthyAsync(string treeId, int partition, bool untilNotSaturated, CancellationToken cancellationToken)
        => _partitionSaturationSignal is { } partitionSignal
            ? (untilNotSaturated
                ? partitionSignal.WaitForNotSaturatedAsync(treeId, partition, cancellationToken)
                : partitionSignal.WaitForHealthyAsync(treeId, partition, cancellationToken))
            : saturationSignal!.WaitForHealthyAsync(treeId, cancellationToken);

    /// <summary>
    /// Local-path Throttled pacing: when the optional
    /// <see cref="IWalSaturationSignal"/> reports
    /// <see cref="WalSaturationState.Throttled"/> for
    /// <paramref name="treeId"/> partition
    /// <paramref name="partition"/>, applies a single bounded
    /// <see cref="Task.Delay(TimeSpan, CancellationToken)"/> of
    /// <paramref name="pace"/> before the caller admits into the
    /// per-partition admission semaphore. This gives the Throttled
    /// drain-lag back-pressure teeth on the single-silo local-write
    /// path, where no remote replication sender exists to drip-feed and
    /// the Saturated-only admission gate never engages. It is a pure
    /// back-off: it never throws a saturation fault.
    /// <para>
    /// <b>Fast paths.</b> No-op when no signal is registered, when
    /// <paramref name="pace"/> is <see cref="TimeSpan.Zero"/>, or when
    /// the signal reports anything other than
    /// <see cref="WalSaturationState.Throttled"/> (Healthy is the common
    /// case - a single dictionary lookup, no await; Saturated is left to
    /// the admission gate so the caller is not double-charged).
    /// </para>
    /// <para>
    /// <b>Cancellation.</b> Caller cancellation surfaces as
    /// <see cref="OperationCanceledException"/> as expected. A drain
    /// request short-circuits the pace silently (the delay is abandoned
    /// and the caller proceeds straight into admission, which then
    /// observes the drain token itself) so shutdown is never slowed by
    /// the pace.
    /// </para>
    /// </summary>
    /// <param name="treeId">Tree id whose saturation signal to consult.</param>
    /// <param name="partition">Writer partition whose verdict to pace on.</param>
    /// <param name="pace">Per-append pacing delay applied while Throttled.</param>
    /// <param name="cancellationToken">Caller-supplied cancellation.</param>
    /// <param name="drainToken">Writer-supplied drain token.</param>
    private async ValueTask PaceOnThrottleAsync(
        string treeId,
        int partition,
        TimeSpan pace,
        CancellationToken cancellationToken,
        CancellationToken drainToken)
    {
        if (saturationSignal is null) return;
        if (pace <= TimeSpan.Zero) return;
        if (GetGateState(treeId, partition) != WalSaturationState.Throttled) return;

        CancellationTokenSource? linkedCts = null;
        try
        {
            linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, drainToken);
            await Task.Delay(pace, linkedCts.Token);
        }
        catch (OperationCanceledException)
        {
            // Caller cancellation propagates; drain cancellation is a
            // silent short-circuit (proceed straight into admission).
            if (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
        }
        finally
        {
            linkedCts?.Dispose();
        }
    }

    /// <summary>
    /// Writer-side drain entry: releases every parked admission caller
    /// this writer dispatched through, then returns. Idempotent; the
    /// second call is a no-op.
    /// <para>
    /// Multi-silo correctness: cancels only this writer's per-instance
    /// drain token. Peer silos in the cluster have their own
    /// <see cref="WalCommitLogWriter"/> singleton with its own drain
    /// token, so a drain here does not touch any admission gate on a
    /// peer silo. In-process test fixtures that build successive
    /// silos through the same static <see cref="_trackers"/> map see
    /// the same isolation - drain state lives on the writer instance,
    /// not on the shared tracker, so a drained writer cannot poison a
    /// tracker that a successor writer instance resolves from the
    /// shared map. The downstream
    /// <see cref="IWalShardGrain"/> activations are also untouched -
    /// they continue serving traffic from any peer silo whose writer
    /// has not yet drained.
    /// </para>
    /// <para>
    /// Caller contract: typically invoked by the silo lifecycle's
    /// stop stage via the registered
    /// <c>WalCommitLogWriterDrainer</c> <see cref="Microsoft.Extensions.Hosting.IHostedService"/>;
    /// hosts that want deterministic shutdown can call directly. After
    /// this method returns, every parked
    /// <see cref="PartitionTracker.AcquireAsync"/> caller dispatched
    /// through this writer has surfaced a typed
    /// <see cref="TimeoutException"/> naming
    /// <see cref="LatticeOptions.WalDrainBudget"/> and the writer
    /// refuses new dispatches with <see cref="InvalidOperationException"/>.
    /// In-flight dispatches that successfully acquired a slot before
    /// the drain are not interrupted - they complete or fail through
    /// the existing dispatch-deadline path.
    /// </para>
    /// </summary>
    /// <param name="cancellationToken">
    /// Accepted for signature and caller-convenience compatibility, but
    /// intentionally not observed: the drain is the shutdown-safety path that
    /// releases parked admission-semaphore callers, and the host stop token is
    /// frequently already cancelled by the time the stop stage fires (Ctrl-C /
    /// SIGTERM). Honouring it here would skip the drain exactly when it is most
    /// needed and surface an <see cref="OperationCanceledException"/> that
    /// crashes the host on shutdown. The transition is synchronous and
    /// non-blocking, so there is nothing to time out.
    /// </param>
    public Task DrainAsync(CancellationToken cancellationToken = default)
    {
        _ = cancellationToken;
        _isDraining = true;
        // Cancel asynchronously: CancelAsync (.NET 8+) queues every
        // registered callback's continuation to the threadpool rather
        // than running them synchronously on the canceller's thread.
        // That keeps DrainAsync from observing a synchronous re-entry
        // of AcquireAsync's catch handler, which would tangle the call
        // stack between the drain caller and the parked callers being
        // released. The fire-and-forget shape is safe because every
        // parked caller's continuation is independent (their faulting
        // writes to per-Task state) and DrainAsync has no completion
        // contract beyond "the flag is set and the CTS will cancel".
        try { _ = _drainCts.CancelAsync(); }
        catch (ObjectDisposedException) { /* defensive: nobody disposes _drainCts but cheap to guard */ }
        return Task.CompletedTask;
    }
    /// <inheritdoc />
    public Task<long> AppendAsync(WalRecord entry, CancellationToken cancellationToken = default) =>
        AppendCoreAsync(entry, fence: null, WalRoutingStamp.None, cancellationToken);

    /// <inheritdoc />
    public Task<long> AppendAsync(WalRecord entry, ILeafAppendFence fence, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fence);
        return AppendCoreAsync(entry, fence, WalRoutingStamp.None, cancellationToken);
    }

    /// <inheritdoc />
    public Task<long> AppendAsync(WalRecord entry, ILeafAppendFence fence, WalRoutingStamp routing, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fence);
        return AppendCoreAsync(entry, fence, routing, cancellationToken);
    }

    private async Task<long> AppendCoreAsync(WalRecord entry, ILeafAppendFence? fence, WalRoutingStamp routing, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        // Grain-context-resuming awaits below: this singleton helper is
        // invoked from a grain turn (BPlusLeafGrain, AtomicWriteGrain, ...).
        // Internal awaits must NOT silently drop the grain context - only
        // the deliberate wedge-attribution outbound shard-RPC awaits do
        // (each annotated inline with why ConfigureAwait(false) is required).
        var (stamped, partition, walPartitions, perTree) = await RouteAsync(entry);
        var grain = ShardGrain(stamped.TreeId, partition);

        // Mode-B wedge attribution: record a per-partition pending stamp
        // that the StallWatchdog reads from a heap snapshot when the
        // silo wedges. The stamp's Stage walks Enqueued -> SentToShard
        // -> Acked / Failed, and an out-of-process [wal-append] line
        // names the dominant stuck stage per partition. See
        // WalAppendStage and PendingAppend for the lifecycle details.
        var tracker = GetTracker(stamped.TreeId, partition);
        var treeTagWriter = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, optionsResolver.GetMetricTreeId(stamped.TreeId));
        var tenantTagWriter = LatticeTenantLabel.ForTree(stamped.TreeId);
        var partitionTagWriter = new KeyValuePair<string, object?>(LatticeMetrics.TagPartition, partition);

        // Pre-admission saturation gate. Refuses fast with
        // LatticeSaturatedException when the per-tree signal stays
        // Saturated past WalAdmissionSaturationWaitBudget so a
        // caller observes the back-pressure in budget time instead
        // of parking on the admission semaphore for
        // WalAppendDispatchTimeout. No-op when no signal is registered
        // or the budget is Zero.
        // Terminal records release prepared writes and their durable floor.
        // They must not wait on the saturation that those writes can cause.
        if (stamped.Op is not (MutationKind.TxCommit or MutationKind.TxAbort))
        {
            await GateOnSaturationAsync(stamped.TreeId, partition, perTree.WalAdmissionSaturationWaitBudget, perTree.WalAdmissionSaturationCallBudget, perTree.WalSaturationAcuteOnly, cancellationToken, _drainCts.Token);

            // Local-path Throttled pacing. Gives the drain-lag back-pressure
            // teeth on the single-silo write path by applying a bounded
            // per-append delay while this partition is Throttled. Pure
            // back-off: never throws. No-op when no signal is registered, the
            // pace is Zero, or the partition is not Throttled.
            await PaceOnThrottleAsync(stamped.TreeId, partition, perTree.WalThrottledAdmissionPace, cancellationToken, _drainCts.Token);
        }

        // Writer-side admission: cap PartitionTracker._inFlight at
        // WalMaxPendingBatches so the writer back-pressures honestly
        // when the downstream shard cannot drain. The acquire bound is
        // the same WalAppendDispatchTimeout that bounds the shard RPC
        // below - a single deadline covers admission + dispatch, so a
        // wedged downstream surfaces a typed TimeoutException to the
        // caller in bounded time rather than silently absorbing into
        // an unbounded writer queue.
        double admissionWaitMs;
        try
        {
            admissionWaitMs = await tracker.AcquireAsync(perTree.WalMaxPendingBatches, perTree.WalAppendDispatchTimeout, cancellationToken, _drainCts.Token);
        }
        catch (TimeoutException ex)
        {
            // Distinguish the two TimeoutException sources AcquireAsync
            // can raise: a genuine WalAppendDispatchTimeout deadline
            // trip (the silo is healthy but offered load exceeded the
            // drain rate) versus a drain release (the silo is shutting
            // down and the parked caller was released by the writer-side
            // drain). The drain-release path is its own metric
            // (WalAppendDrainReleases, emitted inside
            // PartitionTracker.AcquireAsync) and must NOT count toward
            // the admission-timeout counter, because operators
            // dashboarding the admission counter want to see
            // "saturated steady-state" not "clean shutdown".
            // The discriminator is the exception message: only the
            // drain-release path names WalDrainBudget.
            var isDrainRelease = ex.Message.Contains(nameof(LatticeOptions.WalDrainBudget), StringComparison.Ordinal);
            if (!isDrainRelease)
            {
                System.Console.WriteLine($"[wal-admission-timeout] tree={stamped.TreeId} partition={partition} entries=1 cap={perTree.WalMaxPendingBatches} timeout={perTree.WalAppendDispatchTimeout}");
                LatticeMetrics.WalAppendAdmissionTimeouts.Add(1, treeTagWriter, partitionTagWriter, tenantTagWriter);
                throw AdmissionTimeoutRefusal(stamped.TreeId, ex);
            }
            // Surface the drain-release path as
            // LatticeShuttingDownException so caller-side detection
            // is a single `is` check instead of a TimeoutException
            // catch followed by a WalDrainBudget message substring
            // check. The original TimeoutException is preserved as
            // the inner exception for log diagnostics.
            throw new LatticeShuttingDownException(ex.Message, ex);
        }
        LatticeMetrics.WalAppendAdmissionWait.Record(admissionWaitMs, treeTagWriter, partitionTagWriter, tenantTagWriter);

        var pending = new PendingAppend(stamped.TreeId, partition, entryCount: 1, batchBytes: 0);
        var preDepth = tracker.LinkReturningPreDepth(pending);
        LatticeMetrics.WalAppendDispatched.Add(1, treeTagWriter, partitionTagWriter, tenantTagWriter);
        LatticeMetrics.WalAppendPendingDispatches.Record(preDepth, treeTagWriter, partitionTagWriter, tenantTagWriter);

        // A2 cross-grain dispatch attribution: clock the awaited grain
        // RPC on the caller side so the Orleans turn-queue wait at the
        // target WalShardGrain activation becomes visible. Subtracting
        // WalAppendTurnWait (the WAL grain's own self-clock) from this
        // histogram isolates the scheduling tax on the single WAL
        // activation per partition - the dominant cost under the
        // legacy WalPartitions = 1 shape.
        var dispatchStartTicks = Stopwatch.GetTimestamp();
        try
        {
            // Writer-side dispatch deadline. The outbound
            // IWalShardGrain RPC is the outermost observable seam on the
            // write pipeline; without a writer-side bound a wedged shard
            // activation holds every caller's dispatch parked until the
            // Orleans response timeout (30 seconds by default) expires.
            //
            // The bound is enforced via a deadline-CTS linked to the
            // caller's token, and that linked token is passed INTO the
            // grain RPC (so Orleans' own request-cancellation pipeline
            // observes the deadline) AND observed on the caller's wait
            // (so the wait abandons regardless of whether the callee
            // honours the token). A prior implementation used
            // Task.WaitAsync(TimeSpan) instead, but a 2026-06-03 cohort
            // observed that pattern fail to fire after 116 seconds of
            // parked dispatches against a 30-second deadline (timer
            // thread alive, threadpool idle, vanilla Task<T> source);
            // the linked-CTS shape uses the same threadpool timer queue
            // but exposes cancellation as an OperationCanceledException
            // on a registered callback path that does not depend on
            // WaitAsync(TimeSpan)'s internal timer-task plumbing.
            var dispatchTimeout = perTree.WalAppendDispatchTimeout;
            var batched = perTree.WalBatchedSingleEntryAppends;
            if (dispatchTimeout == Timeout.InfiniteTimeSpan)
            {
                pending.AdvanceTo(WalAppendStage.SentToShard);
                try
                {
                    // Wedge-attribution exception: route the catch off the
                    // (possibly wedged) caller grain context onto the
                    // threadpool, so the writer-side diagnostic counter and
                    // log line fire even when the grain scheduler is parked.
                    // See WalAppendStage / StallWatchdog for the lifecycle.
                    var offsetInf = fence is null
                        ? await DispatchPointAppendAsync(grain, stamped, batched, cancellationToken).ConfigureAwait(false)
                        : await WalFencedAppendDispatch.AppendPointAsync(grain, stamped, batched, partition, fence, routing, waitForDeadline: false, cancellationToken).ConfigureAwait(false);
                    pending.AdvanceTo(WalAppendStage.Acked);
                    RecordAppend(stamped.TreeId, partition, offsetInf, DateTime.UtcNow.Ticks);
                    return offsetInf;
                }
                catch (Exception ex)
                {
                    // Provider-failure counter feed for the silo-scoped
                    // saturation sampler. The infinite-timeout branch
                    // cannot surface a dispatch-deadline trip so every
                    // non-excluded exception that escapes the await
                    // is a downstream provider failure (the canonical
                    // shape on the Azure-Tables-single-account
                    // 409-Conflict regime). Caller-driven cancellation
                    // and shutdown-back-pressure shapes are excluded
                    // so neither a healthy caller-side abandonment
                    // nor a peer-silo drain release inflates the
                    // saturation signal.
                    if (!IsExcludedFromProviderFailureCount(ex))
                    {
                        IncrementProviderFailureCount(stamped.TreeId, partition);
                    }
                    NoteUnallocatedRefusal(fence, ex, sliceEntries: 1);
                    pending.AdvanceTo(WalAppendStage.Failed);
                    throw;
                }
            }
            using var deadlineCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            deadlineCts.CancelAfter(dispatchTimeout);
            pending.AdvanceTo(WalAppendStage.SentToShard);
            var grainCall = fence is null ? DispatchPointAppendAsync(grain, stamped, batched, deadlineCts.Token) : null;
            try
            {
                // Wedge-attribution exception: same rationale as the
                // infinite-timeout branch above - the catch must land on the
                // threadpool so the dispatch-timeout diagnostic is emitted
                // even when the caller's grain context is wedged. A fenced
                // append (epic #5605) bounds each shard call by the same
                // deadline inside its pooled dispatch, so it adds no task here.
                var offset = grainCall is not null
                    ? await grainCall.WaitAsync(deadlineCts.Token).ConfigureAwait(false)
                    : await WalFencedAppendDispatch.AppendPointAsync(grain, stamped, batched, partition, fence!, routing, waitForDeadline: true, deadlineCts.Token).ConfigureAwait(false);
                pending.AdvanceTo(WalAppendStage.Acked);
                RecordAppend(stamped.TreeId, partition, offset, DateTime.UtcNow.Ticks);
                return offset;
            }
            catch (OperationCanceledException) when (deadlineCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                // Empirical diagnostic (paired with the metric below):
                // distinguishes "catch never entered" (line absent from
                // silo log) from "counter silently dropped" (line present,
                // counter still 0). New prefix `-cts` so a single grep
                // separates the Option-B linked-CTS path from the earlier
                // WaitAsync(TimeSpan) path. Loud prefix matches the
                // existing [silo] / [stall-watchdog] log conventions on
                // the azure-throughput silo.
                System.Console.WriteLine($"[wal-dispatch-timeout-cts] tree={stamped.TreeId} shard={partition} entries=1 timeout={dispatchTimeout}");
                LatticeMetrics.WalAppendDispatchTimeouts.Add(
                    1,
                    new KeyValuePair<string, object?>(LatticeMetrics.TagTree, optionsResolver.GetMetricTreeId(stamped.TreeId)),
                    new KeyValuePair<string, object?>(LatticeMetrics.TagShard, partition),
                    LatticeTenantLabel.ForTree(stamped.TreeId));
                // Per-(tree, shard) cumulative trip count consumed by
                // the silo-scoped saturation sampler (IWalSaturationSignal).
                // AddOrUpdate runs under the dictionary's internal
                // striped-lock so concurrent dispatches from peer call
                // sites cannot drop an increment.
                _dispatchTimeoutCounts.AddOrUpdate(
                    (stamped.TreeId, partition),
                    static _ => 1L,
                    static (_, prior) => prior + 1L);
                pending.AdvanceTo(WalAppendStage.Failed);
                throw DispatchDeadlineRefusal(stamped.TreeId, new TimeoutException(
                    $"WAL append dispatch to shard {partition} of tree '{stamped.TreeId}' exceeded the {dispatchTimeout} dispatch deadline ({nameof(LatticeOptions.WalAppendDispatchTimeout)}); the target WalShardGrain activation did not return within the deadline, indicating a wedged shard."));
            }
            catch (Exception ex)
            {
                // Any other path that escapes the awaits (cancellation,
                // shard exception) is a Failed terminus from the writer's
                // perspective so the heap-snapshot stamp is correct
                // before the unlink in the finally below.
                //
                // Provider-failure counter feed for the silo-scoped
                // saturation sampler. The dispatch-deadline path is
                // caught above (its own counter); any non-excluded
                // exception that reaches this branch is a downstream
                // provider failure (the canonical shape on the
                // Azure-Tables-single-account 409-Conflict regime,
                // SDK retry-exhausted failures, or any other terminal
                // provider error that surfaces within the dispatch
                // deadline). Caller-driven cancellation and
                // shutdown-back-pressure shapes are excluded so
                // neither a healthy caller-side abandonment nor a
                // peer-silo drain release inflates the saturation
                // signal.
                if (!IsExcludedFromProviderFailureCount(ex))
                {
                    IncrementProviderFailureCount(stamped.TreeId, partition);
                }
                NoteUnallocatedRefusal(fence, ex, sliceEntries: 1);
                pending.AdvanceTo(WalAppendStage.Failed);
                throw;
            }
        }
        finally
        {
            tracker.Unlink(pending);
            tracker.ReleaseAdmission();
            RecordDispatchOutcome(stamped.TreeId, partition, walPartitions, perTree, entryCount: 1, dispatchStartTicks);
        }
    }

    /// <summary>
    /// Tells a leaf's fence that its single-partition append call was refused without
    /// allocating anything, so the leaf releases the append it counted (#5708).
    /// </summary>
    private static void NoteUnallocatedRefusal(ILeafAppendFence? fence, Exception exception, int sliceEntries)
    {
        if (fence is not null && WalFencedAppendDispatch.IsUnallocatedRefusal(exception, sliceEntries))
        {
            fence.OnRefusedUnallocated();
        }
    }

    /// <summary>
    /// As <see cref="NoteUnallocatedRefusal"/>, for a batch fanned out across partitions:
    /// the call allocated nothing only when every partition's slice failed with a
    /// definite refusal. Otherwise the parts that were stored are in the log, and the leaf
    /// applies none of them (issue #7075). Every task has completed when <c>Task.WhenAll</c>
    /// throws. Used as an exception filter, so it always returns <see langword="false"/> and
    /// lets the failure propagate unchanged.
    /// </summary>
    private static bool NoteUnallocatedBatchRefusal(
        ILeafAppendFence fence,
        Task<KeyValuePair<string, IReadOnlyList<long>>>[] tasks,
        Dictionary<string, WalPartitionBatch> partitions)
    {
        var t = 0;
        var allocated = false;
        foreach (var batch in partitions.Values)
        {
            var task = tasks[t++];
            allocated |= !task.IsFaulted
                || task.Exception!.InnerExceptions.Count != 1
                || !WalFencedAppendDispatch.IsUnallocatedRefusal(task.Exception.InnerExceptions[0], batch.Records.Count);
            if (task.IsCompletedSuccessfully)
                fence.NoteUnappliedAppend(batch.Partition);
        }

        if (!allocated)
            fence.OnRefusedUnallocated();
        return false;
    }

    // Selects the grain overload a point append dispatches to (#812).
    // IWalShardGrain.AppendAsync takes an exclusive grain turn and awaits
    // its own provider ack inside it, so a partition admits one point
    // append per provider round trip and WalMaxPendingBatches pipelining,
    // WalAppendCoalescingInFlightThreshold coalescing and the batch packer
    // never engage. The [AlwaysInterleave] AppendBatchAsync overload
    // assigns the offset under the same state gate and runs the same
    // fences, sticky-failure and quiesce checks, so a one-entry batch is
    // semantically the same append without the serialisation. The
    // non-batched branch returns the grain task directly so the off-switch
    // costs no extra state machine. A fenced append (epic #5605) does not come
    // here: WalFencedAppendDispatch stamps it with the leaf's claimed epoch.
    private static Task<long> DispatchPointAppendAsync(
        IWalShardGrain grain,
        WalRecord stamped,
        bool batched,
        CancellationToken cancellationToken)
    {
        return batched
            ? DispatchBatchedPointAppendAsync(grain, stamped, cancellationToken)
            : grain.AppendAsync(stamped, cancellationToken);

        static async Task<long> DispatchBatchedPointAppendAsync(
            IWalShardGrain grain,
            WalRecord stamped,
            CancellationToken cancellationToken)
        {
            // One single-element array per point append: not measurable
            // against the provider round trip the exclusive turn held,
            // the same trade AppendManyAsync already makes for count == 1.
            // Wedge-attribution exception: this await sits inside the
            // outbound shard-RPC dispatch, so its continuation must not be
            // queued back onto a possibly-wedged caller grain context, or
            // the infinite-deadline branch's diagnostic catch never runs.
            var offsets = await grain.AppendBatchAsync(new[] { stamped }, cancellationToken).ConfigureAwait(false);
            return offsets[0];
        }
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<long>> AppendManyAsync(IReadOnlyList<WalRecord> entries, CancellationToken cancellationToken = default) =>
        AppendManyCoreAsync(entries, fence: null, WalRoutingStamp.None, cancellationToken);

    /// <inheritdoc />
    public Task<IReadOnlyList<long>> AppendManyAsync(IReadOnlyList<WalRecord> entries, ILeafAppendFence fence, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fence);
        return AppendManyCoreAsync(entries, fence, WalRoutingStamp.None, cancellationToken);
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<long>> AppendManyAsync(IReadOnlyList<WalRecord> entries, ILeafAppendFence fence, WalRoutingStamp routing, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fence);
        return AppendManyCoreAsync(entries, fence, routing, cancellationToken);
    }

    private async Task<IReadOnlyList<long>> AppendManyCoreAsync(IReadOnlyList<WalRecord> entries, ILeafAppendFence? fence, WalRoutingStamp routing, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(entries);
        cancellationToken.ThrowIfCancellationRequested();

        var count = entries.Count;
        if (count == 0)
        {
            return Array.Empty<long>();
        }

        if (fence is null && AwaitDiagnostics.Enabled)
        {
            // #6166: an append with no fence at all goes unstamped.
            AwaitDiagnostics.Count(entries[0].IsMerge ? "wal.dispatch.unstamped.unfenced.merge" : "wal.dispatch.unstamped.unfenced.write");
        }

        // Single entry historically collapsed to the per-entry overload so
        // the per-call allocation cost matched AppendAsync for the dominant
        // SetMany([single]) case. That overload takes an exclusive grain
        // turn, which serialises the whole partition behind one provider
        // round trip under a wide fan-out, so
        // WalBatchedSingleEntryAppends routes it through the interleaving
        // batched path instead. The saving being given up is one small list
        // per append, which is not measurable against the round trip the
        // exclusive turn was holding.
        if (count == 1 && !options.Get(entries[0].TreeId).WalBatchedSingleEntryAppends)
        {
            var offset = await AppendCoreAsync(entries[0], fence, routing, cancellationToken);
            return new[] { offset };
        }

        // Group by (treeId, partition) while preserving the caller's
        // input order via per-entry reverse-indexes. Most batches
        // share a single treeId, but the grouping key includes it so
        // a hand-constructed cross-tree batch still routes correctly.
        //
        // One map, one bucket object: the entries, the reverse-index list
        // and the dispatch-histogram metadata (A2 tags the tree id /
        // partition / WalPartitions / WalMaxPendingBatches without
        // re-resolving the options on the metric path) all hang off the same
        // bucket, so a batch entry costs one hash probe rather than the two
        // that three parallel maps keyed by the same string demanded. The
        // last-routed partition is memoised as well, so the dominant
        // single-partition batch formats and hashes its grain key exactly
        // once instead of once per entry.
        var partitions = new Dictionary<string, WalPartitionBatch>(StringComparer.Ordinal);
        string? lastTreeId = null;
        var lastPartition = -1;
        WalPartitionBatch? lastBatch = null;
        var terminalsOnly = true;
        for (var i = 0; i < count; i++)
        {
            var (stamped, partition, walPartitions, perTree) = await RouteAsync(entries[i]);
            terminalsOnly &= stamped.Op is MutationKind.TxCommit or MutationKind.TxAbort;
            WalPartitionBatch batch;
            if (lastBatch is not null
                && lastPartition == partition
                && string.Equals(lastTreeId, stamped.TreeId, StringComparison.Ordinal))
            {
                batch = lastBatch;
            }
            else
            {
                var grainKey = $"{stamped.TreeId}/{partition}";
                if (!partitions.TryGetValue(grainKey, out var existing))
                {
                    // Shard-fair presize: a batch of `count` entries spread over
                    // `walPartitions` partitions puts about count/walPartitions
                    // in each, and the summed capacity stays bounded by the
                    // batch size. The dominant single-partition batch therefore
                    // sizes exactly once instead of walking the geometric
                    // 0->4->8->...->count grow chain twice (entries and
                    // reverse-indexes).
                    var bucketCapacity = Math.Max(4, count / Math.Max(1, walPartitions));
                    existing = new WalPartitionBatch(
                        grainKey, stamped.TreeId, partition, walPartitions, perTree, bucketCapacity);
                    partitions[grainKey] = existing;
                }

                batch = existing;
                lastTreeId = stamped.TreeId;
                lastPartition = partition;
                lastBatch = existing;
            }

            batch.Records.Add(stamped);
            batch.Reverse.Add(i);
        }

        var offsets = new long[count];
        // Dispatch every partition's batch in parallel; per-partition
        // ordering inside each grain call is preserved by AppendBatchAsync's
        // contract. Using Task.WhenAll keeps the cross-partition fan-out
        // independent so a slow partition does not serialise the others.
        var tasks = new Task<KeyValuePair<string, IReadOnlyList<long>>>[partitions.Count];
        var t = 0;
        foreach (var batch in partitions.Values)
        {
            var grain = ShardGrain(batch.TreeId, batch.Partition);
            tasks[t++] = AppendForPartitionAsync(batch.GrainKey, grain, batch.Records, batch.TreeId, batch.Partition, batch.WalPartitions, batch.PerTree, terminalsOnly, fence, routing, cancellationToken);
        }
        KeyValuePair<string, IReadOnlyList<long>>[] partitionResults;
        try
        {
            partitionResults = await Task.WhenAll(tasks);
        }
        catch (Exception) when (fence is not null && NoteUnallocatedBatchRefusal(fence, tasks, partitions))
        {
            throw;
        }

        // Stitch the per-partition offsets back into the caller's
        // input order.
        foreach (var kv in partitionResults)
        {
            var indexes = partitions[kv.Key].Reverse;
            var partitionOffsets = kv.Value;
            for (var i = 0; i < indexes.Count; i++)
            {
                offsets[indexes[i]] = partitionOffsets[i];
            }
        }
        return offsets;
    }

    /// <summary>
    /// One partition's slice of an <see cref="AppendManyAsync(IReadOnlyList{WalRecord}, CancellationToken)"/> batch: its
    /// stamped records, the caller-order indexes those records came from, and
    /// the routing metadata the dispatch histogram tags with.
    /// </summary>
    private sealed class WalPartitionBatch(
        string grainKey,
        string treeId,
        int partition,
        int walPartitions,
        LatticeOptions perTree,
        int capacity)
    {
        public string GrainKey { get; } = grainKey;

        public string TreeId { get; } = treeId;

        public int Partition { get; } = partition;

        public int WalPartitions { get; } = walPartitions;

        public LatticeOptions PerTree { get; } = perTree;

        // Deliberately not named 'Entries': that identifier is a metric
        // instrument name elsewhere in the tree, and the tenant-dimension
        // hygiene scanner reads any `Entries.Add(` in a file that mentions
        // Metrics as an untagged metric emission site.
        public List<WalRecord> Records { get; } = new(capacity);

        public List<int> Reverse { get; } = new(capacity);
    }

    private async Task<KeyValuePair<string, IReadOnlyList<long>>> AppendForPartitionAsync(
        string grainKey,
        IWalShardGrain grain,
        IReadOnlyList<WalRecord> entries,
        string treeId,
        int partition,
        int walPartitions,
        LatticeOptions perTree,
        bool terminalsOnly,
        ILeafAppendFence? fence,
        WalRoutingStamp routing,
        CancellationToken cancellationToken)
    {
        // A2 cross-grain dispatch attribution on the batched path:
        // mirrors the single-entry overload so AppendBatchAsync's
        // per-partition fan-out is attributable too. Each partition
        // gets one observation per AppendManyAsync call.
        var dispatchStartTicks = Stopwatch.GetTimestamp();
        // Mode-B wedge attribution (batched path): mirror the single-
        // entry stamp/unlink so a wedged batched dispatch is visible in
        // the StallWatchdog [wal-append] output too.
        var tracker = GetTracker(treeId, partition);
        var treeTag = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, optionsResolver.GetMetricTreeId(treeId));
        var tenantTag = LatticeTenantLabel.ForTree(treeId);
        var partitionTag = new KeyValuePair<string, object?>(LatticeMetrics.TagPartition, partition);

        // #6166: a bulk seed's WAL append split by phase, per partition it dispatches to.
        var seedPhase = fence is BulkSeedAppendFence && AwaitDiagnostics.Enabled ? dispatchStartTicks : 0L;

        // Pre-admission saturation gate (batched path).
        // Same shape as the single-entry overload above.
        // Classify the caller's whole batch, not each partition bucket: a
        // terminal beside ordinary data cannot make any part of it ungated.
        if (!terminalsOnly)
        {
            await GateOnSaturationAsync(treeId, partition, perTree.WalAdmissionSaturationWaitBudget, perTree.WalAdmissionSaturationCallBudget, perTree.WalSaturationAcuteOnly, cancellationToken, _drainCts.Token);

            // Local-path Throttled pacing (batched path); same shape as the
            // single-entry overload above.
            await PaceOnThrottleAsync(treeId, partition, perTree.WalThrottledAdmissionPace, cancellationToken, _drainCts.Token);
        }

        seedPhase = AwaitDiagnostics.MarkPhaseMicroseconds("wal.seed.saturation-gate.us", seedPhase);

        // Writer-side admission (batched path): same shape as the
        // single-entry overload above. The acquire bound is the same
        // WalAppendDispatchTimeout that bounds the shard RPC below.
        //
        // (WalMergeConcurrentDispatches) When every slot is in use, the
        // dispatch boards the partition's waiting carrier instead of queueing
        // for a slot alone. The carrier's one slot and one grain call then carry
        // it with the other dispatches aboard, so the cap still counts grain
        // calls while each call carries more entries. The wait has the same
        // deadline and failures as a wait for a slot of its own.
        var seat = perTree.WalMergeConcurrentDispatches
            ? tracker.TryBoard(this, perTree.WalMaxPendingBatches, walPartitions, _drainCts.Token)
            : null;
        double admissionWaitMs;
        try
        {
            admissionWaitMs = seat is null
                ? await tracker.AcquireAsync(perTree.WalMaxPendingBatches, perTree.WalAppendDispatchTimeout, cancellationToken, _drainCts.Token)
                : await seat.WaitForAdmissionAsync(perTree.WalAppendDispatchTimeout, cancellationToken);
        }
        catch (TimeoutException ex)
        {
            // Same drain-vs-deadline disambiguation as the single-entry
            // overload above: the drain-release path has its own metric
            // (WalAppendDrainReleases) and must not be counted toward
            // WalAppendAdmissionTimeouts.
            var isDrainRelease = ex.Message.Contains(nameof(LatticeOptions.WalDrainBudget), StringComparison.Ordinal);
            if (!isDrainRelease)
            {
                System.Console.WriteLine($"[wal-admission-timeout] tree={treeId} partition={partition} entries={entries.Count} cap={perTree.WalMaxPendingBatches} timeout={perTree.WalAppendDispatchTimeout}");
                LatticeMetrics.WalAppendAdmissionTimeouts.Add(1, treeTag, partitionTag, tenantTag);
                throw AdmissionTimeoutRefusal(treeId, ex);
            }
            // Surface the drain-release path as
            // LatticeShuttingDownException (see the single-entry
            // overload above for the rationale).
            throw new LatticeShuttingDownException(ex.Message, ex);
        }
        LatticeMetrics.WalAppendAdmissionWait.Record(admissionWaitMs, treeTag, partitionTag, tenantTag);
        seedPhase = AwaitDiagnostics.MarkPhaseMicroseconds("wal.seed.admission.us", seedPhase);

        // The pending stamp and the dispatched counter are per grain call, so a
        // carrier links and counts its own; a dispatch aboard one does neither.
        PendingAppend? pending = null;
        if (seat is null)
        {
            pending = new PendingAppend(treeId, partition, entryCount: entries.Count, batchBytes: 0);
            var preDepth = tracker.LinkReturningPreDepth(pending);
            LatticeMetrics.WalAppendDispatched.Add(1, treeTag, partitionTag, tenantTag);
            LatticeMetrics.WalAppendPendingDispatches.Record(preDepth, treeTag, partitionTag, tenantTag);
        }

        try
        {
            // Writer-side dispatch deadline (batched path); see
            // AppendAsync above for the rationale, including why the
            // linked-CTS shape replaces the prior WaitAsync(TimeSpan).
            // Held on the per-tree perTree.WalAppendDispatchTimeout so
            // per-tree overrides apply uniformly to the single-entry
            // and batched dispatches.
            var dispatchTimeout = perTree.WalAppendDispatchTimeout;
            IReadOnlyList<long> offsets;
            if (dispatchTimeout == Timeout.InfiniteTimeSpan)
            {
                pending?.AdvanceTo(WalAppendStage.SentToShard);
                try
                {
                    // Wedge-attribution exception (batched path); see
                    // AppendAsync's single-entry branch above for the full
                    // rationale: catch must land off the grain context so the
                    // dispatch-timeout diagnostic still fires under a wedge.
                    // A dispatch aboard a carrier hands its call to the seat.
                    offsets = fence is null
                        ? await (seat?.AppendBatchAsync(grain, entries, cancellationToken) ?? grain.AppendBatchAsync(entries, cancellationToken)).ConfigureAwait(false)
                        : await WalFencedAppendDispatch.AppendBatchAsync(grain, entries, partition, fence, routing, waitForDeadline: false, cancellationToken, seat).ConfigureAwait(false);
                    pending?.AdvanceTo(WalAppendStage.Acked);
                }
                catch (Exception ex)
                {
                    // Provider-failure counter feed (batched path); see
                    // the single-entry infinite-timeout branch above for
                    // the rationale. Caller-cancellation and shutdown
                    // shapes are excluded so neither a healthy caller-
                    // side abandonment nor a peer-silo drain release
                    // inflates the saturation signal.
                    if (!IsExcludedFromProviderFailureCount(ex))
                    {
                        IncrementProviderFailureCount(treeId, partition);
                    }
                    pending?.AdvanceTo(WalAppendStage.Failed);
                    throw;
                }
            }
            else
            {
                using var deadlineCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                deadlineCts.CancelAfter(dispatchTimeout);
                pending?.AdvanceTo(WalAppendStage.SentToShard);
                var grainCall = fence is null
                    ? seat?.AppendBatchAsync(grain, entries, deadlineCts.Token) ?? grain.AppendBatchAsync(entries, deadlineCts.Token)
                    : null;
                try
                {
                    // Wedge-attribution exception (batched path); see the
                    // single-entry WaitAsync site above for the rationale,
                    // including why a fenced append adds no task here.
                    offsets = grainCall is not null
                        ? await grainCall.WaitAsync(deadlineCts.Token).ConfigureAwait(false)
                        : await WalFencedAppendDispatch.AppendBatchAsync(grain, entries, partition, fence!, routing, waitForDeadline: true, deadlineCts.Token, seat).ConfigureAwait(false);
                    pending?.AdvanceTo(WalAppendStage.Acked);
                }
                catch (OperationCanceledException) when (deadlineCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
                {
                    // Empirical diagnostic: see the single-entry catch above.
                    System.Console.WriteLine($"[wal-dispatch-timeout-cts] tree={treeId} shard={partition} entries={entries.Count} timeout={dispatchTimeout}");
                    LatticeMetrics.WalAppendDispatchTimeouts.Add(
                        1,
                        new KeyValuePair<string, object?>(LatticeMetrics.TagTree, optionsResolver.GetMetricTreeId(treeId)),
                        new KeyValuePair<string, object?>(LatticeMetrics.TagShard, partition),
                        LatticeTenantLabel.ForTree(treeId));
                    // Per-(tree, shard) cumulative trip count consumed
                    // by the silo-scoped saturation sampler
                    // (IWalSaturationSignal). See the single-entry catch
                    // above for the rationale.
                    _dispatchTimeoutCounts.AddOrUpdate(
                        (treeId, partition),
                        static _ => 1L,
                        static (_, prior) => prior + 1L);
                    pending?.AdvanceTo(WalAppendStage.Failed);
                    throw DispatchDeadlineRefusal(treeId, new TimeoutException(
                        $"WAL append-batch dispatch to shard {partition} of tree '{treeId}' ({entries.Count} entries) exceeded the {dispatchTimeout} dispatch deadline ({nameof(LatticeOptions.WalAppendDispatchTimeout)}); the target WalShardGrain activation did not return within the deadline, indicating a wedged shard."));
                }
                catch (Exception ex)
                {
                    // Provider-failure counter feed (batched, bounded-
                    // deadline path); see the single-entry bounded
                    // branch above for the rationale.
                    if (!IsExcludedFromProviderFailureCount(ex))
                    {
                        IncrementProviderFailureCount(treeId, partition);
                    }
                    pending?.AdvanceTo(WalAppendStage.Failed);
                    throw;
                }
            }
            if (seedPhase != 0L)
            {
                AwaitDiagnostics.MarkPhaseMicroseconds("wal.seed.shard.us", seedPhase);
                AwaitDiagnostics.Count("wal.seed.dispatch");
                AwaitDiagnostics.Add("wal.seed.dispatch.entries", entries.Count);
            }

            var appendedAt = DateTime.UtcNow.Ticks;
            for (var i = 0; i < offsets.Count; i++)
                RecordAppend(treeId, partition, offsets[i], appendedAt);
            return new KeyValuePair<string, IReadOnlyList<long>>(grainKey, offsets);
        }
        finally
        {
            if (seat is null)
            {
                tracker.Unlink(pending!);
                tracker.ReleaseAdmission();
            }
            else
            {
                seat.Finish();
            }

            RecordDispatchOutcome(treeId, partition, walPartitions, perTree, entryCount: seat is null ? entries.Count : null, dispatchStartTicks);
        }
    }

    /// <param name="entryCount">
    /// The entries the dispatch handed to its grain call, or <see langword="null"/>
    /// when a <see cref="WalDispatchCarrier"/> made the call and recorded the entries
    /// it carried itself (<see cref="RecordDispatchEntries"/>).
    /// </param>
    private void RecordDispatchOutcome(string treeId, int partition, int walPartitions, LatticeOptions perTree, int? entryCount, long startTicks)
    {
        var elapsedMs = Stopwatch.GetElapsedTime(startTicks).TotalMilliseconds;
        var treeTag = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, optionsResolver.GetMetricTreeId(treeId));
        var tenantTag = LatticeTenantLabel.ForTree(treeId);
        var shardTag = new KeyValuePair<string, object?>(LatticeMetrics.TagShard, partition);
        // walPartitions tag must reflect the tree-registry pinned value
        // (routing-truth) rather than the live IOptionsMonitor value,
        // so the metric attribution matches the writer-side routing
        // shape exactly.
        var walPartitionsTag = new KeyValuePair<string, object?>(LatticeMetrics.TagWalPartitions, walPartitions);
        var walMaxPendingTag = new KeyValuePair<string, object?>(LatticeMetrics.TagWalMaxPendingBatches, perTree.WalMaxPendingBatches);
        LatticeMetrics.WalShardDispatchDuration.Record(
            elapsedMs,
            new System.Diagnostics.TagList
            {
                treeTag,
                shardTag,
                walPartitionsTag,
                walMaxPendingTag,
                tenantTag,
            });
        if (entryCount is { } entries)
        {
            RecordDispatchEntries(optionsResolver.GetMetricTreeId(treeId), treeId, partition, walPartitions, perTree.WalMaxPendingBatches, entries);
        }
    }

    /// <summary>
    /// Records <paramref name="entryCount"/> on the per-dispatch entry histogram
    /// (<c>wal.shard.dispatch.entries</c>): the entries one grain call handed to the
    /// partition, whether one dispatch's or a merged dispatch's.
    /// </summary>
    internal static void RecordDispatchEntries(string metricTreeId, string treeId, int partition, int walPartitions, int walMaxPendingBatches, int entryCount)
    {
        LatticeMetrics.WalShardDispatchEntries.Record(
            entryCount,
            new System.Diagnostics.TagList
            {
                new KeyValuePair<string, object?>(LatticeMetrics.TagTree, metricTreeId),
                new KeyValuePair<string, object?>(LatticeMetrics.TagShard, partition),
                new KeyValuePair<string, object?>(LatticeMetrics.TagWalPartitions, walPartitions),
                new KeyValuePair<string, object?>(LatticeMetrics.TagWalMaxPendingBatches, walMaxPendingBatches),
                LatticeTenantLabel.ForTree(treeId),
            });
    }

    /// <summary>
    /// Stamps the producer-side <see cref="WalRecord.Mode"/> and
    /// fallback <see cref="WalRecord.OriginClusterId"/> on
    /// <paramref name="entry"/> and computes the WAL partition the
    /// entry lands on. Pulled out so the single-entry and batched
    /// overloads share the same routing semantics by construction; the
    /// saga-terminal shard-index-in-key contract therefore applies
    /// identically to both paths. Returns the resolved per-tree
    /// options alongside the routed entry so the cross-grain dispatch
    /// histogram (A2 attribution) can tag <c>WalPartitions</c> /
    /// <c>WalMaxPendingBatches</c> without a second
    /// <c>IOptionsMonitor.Get</c> on the metric path.
    /// <para>
    /// <see cref="LatticeOptions.WalPartitions"/> is sourced from the
    /// tree-registry pin via <see cref="Orleans.Lattice.BPlusTree.LatticeOptionsResolver"/>, not
    /// from <see cref="IOptionsMonitor{TOptions}"/>, so the writer-side
    /// routing and the activation-time materialiser always agree on
    /// the partition fan-out shape for the lifetime of the tree -
    /// flipping the silo's live <see cref="LatticeOptions.WalPartitions"/>
    /// value after the tree has accepted writes cannot silently
    /// re-route new writes into partitions the materialiser is not
    /// configured to read from.
    /// </para>
    /// <para>
    /// Returns <see cref="ValueTask{TResult}"/> rather than
    /// <see cref="Task{TResult}"/> because the resolver's
    /// <c>GetWalPartitionsAsync</c> completes synchronously on every cache
    /// hit - which is every append after a tree's first - and on the
    /// system-tree branch. Declared as <c>async Task&lt;T&gt;</c> the method
    /// still allocated a <c>Task&lt;ValueTuple&lt;...&gt;&gt;</c> per call even
    /// though it never suspended, and <see cref="AppendManyAsync(IReadOnlyList{WalRecord}, CancellationToken)"/> awaits it
    /// once per entry, so a batch of N paid N such allocations on the
    /// foreground commit path. The split fast/slow shape below mirrors
    /// <c>ShardRootGrain.GetRoutingTableSnapshotAsync</c> and
    /// <c>LatticeGrain.GetRoutingAsync</c>: the synchronous path allocates
    /// neither a task nor an async state-machine box, and the cold-tree
    /// first-hit path keeps the awaiting shape unchanged. The method is
    /// private, so this is not a public-surface change.
    /// </para>
    /// </summary>
    private ValueTask<(WalRecord Entry, int Partition, int WalPartitions, LatticeOptions PerTree)> RouteAsync(WalRecord entry)
    {
        // Resolve WalPartitions through the resolver's per-tree fast-path
        // cache so the foreground commit path does not pay a
        // ILatticeRegistry grain RPC per append. The pin is established
        // at first RegisterAsync and is tree-immutable thereafter, so
        // the cache is correct by construction (see the resolver's
        // GetWalPartitionsAsync docstring); the resolver's
        // GetWalPartitionsAsync returns a synchronously-completed
        // ValueTask on a cache hit and falls back to the registry only
        // on a cold tree's first hit.
        var partitionsTask = optionsResolver.GetWalPartitionsAsync(entry.TreeId);
        if (partitionsTask.IsCompletedSuccessfully)
        {
            return new ValueTask<(WalRecord, int, int, LatticeOptions)>(
                RouteCore(entry, partitionsTask.Result));
        }

        return RouteSlowAsync(entry, partitionsTask);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private async ValueTask<(WalRecord Entry, int Partition, int WalPartitions, LatticeOptions PerTree)> RouteSlowAsync(
        WalRecord entry,
        ValueTask<int> partitionsTask)
    {
        return RouteCore(entry, await partitionsTask);
    }

    /// <summary>
    /// Synchronous body of <see cref="RouteAsync"/>, sharing one implementation
    /// between its fast and slow paths so the routing semantics cannot diverge.
    /// </summary>
    private (WalRecord Entry, int Partition, int WalPartitions, LatticeOptions PerTree) RouteCore(
        WalRecord entry, int partitions)
    {
        // Per-tree options not covered by the registry pin
        // (WalMaxPendingBatches and friends used by the dispatch
        // histogram below) are still read from the live IOptionsMonitor
        // here - they are dynamic-tunable by design.
        var perTree = options.Get(entry.TreeId);

        // Prefer the mode the producer already stamped onto the record.
        // The leaf-side CRDT delta-apply builder (WalRecordBuilder.
        // ForCrdtDelta) sets the authored merge mode (OrSet, PnCounter,
        // ...) directly on the record; re-resolving it from the resolver
        // here would discard it, because the resolver returns null ->
        // LwwRegister for every tree it does not know (every tree on a
        // single-cluster host, and any replicated-host tree absent from
        // the configured replicated set). That clobbered a delta-only
        // CRDT record's mode to LwwRegister on the WAL, so a cold replay
        // skipped the fold and silently emptied the key (issue #926).
        // Plain LWW Set/Delete records leave Mode at the enum default, so
        // for them we still consult the resolver - that is the seam a
        // replicated tree relies on to stamp its configured convergence
        // mode onto every foreground write for cross-cluster typing. It
        // resolves under the logical tree (issue #5306): a derived physical
        // copy's records carry the tree's declared mode, exactly as its leaf
        // resolves it, so the copy's replay reconstructs the leaf's fold state.
        var resolvedMode = entry.Mode != LatticeMergeMode.LwwRegister
            ? entry.Mode
            : modeResolver.Resolve(optionsResolver.GetMetricTreeId(entry.TreeId)) ?? LatticeMergeMode.LwwRegister;

        // The origin resolves under the logical tree (issue #5313): a per-tree
        // ClusterId override is configured under the logical name, and the
        // tree's shipper ships only records carrying it, so a derived copy's
        // record stamped with the cluster-wide id would never ship.
        var resolvedOrigin = string.IsNullOrEmpty(entry.OriginClusterId)
            ? clusterIdResolver.Resolve(optionsResolver.GetMetricTreeId(entry.TreeId))
            : entry.OriginClusterId;

        // Defensive snapshot of the producer-side frontier - the
        // historical WalRecordConverter.ToWalRecord cloned here so a
        // post-emit advance of the leaf-side VersionVector reference
        // could not mutate the captured WAL entry. Clone once and alias
        // it into both VectorClock and DependencySummary so receivers
        // that read either slot observe the same frontier (matches the
        // pre-builder wire shape produced by the converter).
        var capturedFrontier = entry.VectorClock?.Clone();

        var stamped = entry with
        {
            Key = entry.Key ?? string.Empty,
            Mode = resolvedMode,
            OriginClusterId = resolvedOrigin,
            VectorClock = capturedFrontier,
            DependencySummary = capturedFrontier,
            // Issue #4586: a stamp taken from an HLC override names a write that
            // was already appended (a shadow-forward, a prepared-bucket sweep, a
            // replicated apply), unless the override was minted for this
            // operation - a range delete's issue stamp or an idempotency key.
            IsCarriedStamp = entry.IsCarriedStamp
                || (LatticeHlcOverrideContext.Current is not null && !LatticeFreshStampContext.IsActive),
        };

        // Record the live WAL head wall clock for the drain-lag signal. Done
        // here, at the single route chokepoint for both the single-entry and
        // batched append paths, so the saturation sampler sees a write spike
        // the instant it is offered. RecordWalHead is a monotonic max and
        // ignores HLC.Zero (range-delete) entries.
        WalCommitLogWriter.RecordWalHead(stamped.TreeId, stamped.Timestamp.WallClockTicks);

        int partition;
        if (stamped.Op is MutationKind.TxCommit or MutationKind.TxAbort)
        {
            if (!int.TryParse(stamped.Key, NumberStyles.Integer, CultureInfo.InvariantCulture, out var shardIndex))
            {
                throw new InvalidOperationException(
                    $"Saga terminal entry must carry the shard index in entry.Key as a base-10 integer; got '{stamped.Key}'.");
            }
            if (shardIndex < 0)
            {
                throw new InvalidOperationException(
                    $"Saga terminal entry shard index {shardIndex} is negative for tree '{stamped.TreeId}'.");
            }
            partition = shardIndex % partitions;
        }
        else
        {
            partition = WalPartitionHash.Compute(stamped.Key, partitions);
        }
        return (stamped, partition, partitions, perTree);
    }

    /// <summary>
    /// Lifecycle stage of a single <see cref="PendingAppend"/> stamp.
    /// Mirrors the shape of <c>WalShardGrain.WalFlushStage</c> one layer
    /// up so the same out-of-process <c>StallWatchdog</c> ClrMD walk can
    /// read it as a raw byte and label the stuck stage by name. Stable
    /// ordinal layout - do not renumber.
    /// </summary>
    internal enum WalAppendStage : byte
    {
        /// <summary>Pending stamp linked into the partition tracker; the caller has begun the dispatch but not yet started the shard RPC.</summary>
        Enqueued = 0,

        /// <summary>Reserved for a future batcher loop. The current direct-dispatch implementation skips straight from Enqueued to SentToShard; observing this stage in the watchdog log under the current writer would indicate a future code change introduced a dequeue step.</summary>
        DequeuedForBatch = 1,

        /// <summary>Shard-grain <c>AppendAsync</c> / <c>AppendBatchAsync</c> RPC has been invoked; the await on the grain call is the current parking point if a wedge holds at this stage.</summary>
        SentToShard = 2,

        /// <summary>Shard acked the offsets; the await has returned successfully and the pending stamp is about to be unlinked.</summary>
        Acked = 3,

        /// <summary>Shard threw (including the writer-side dispatch-timeout); the pending stamp is about to be unlinked on the failure path.</summary>
        Failed = 4,
    }

    /// <summary>
    /// Per-dispatch pending-append stamp held in the partition tracker's
    /// chain while the underlying <see cref="IWalShardGrain.AppendAsync"/>
    /// / <see cref="IWalShardGrain.AppendBatchAsync"/> call is in flight.
    /// Stamps are linked at <see cref="WalAppendStage.Enqueued"/>,
    /// mutated at every milestone, and unlinked at
    /// <see cref="WalAppendStage.Acked"/> or
    /// <see cref="WalAppendStage.Failed"/>.
    /// <para>
    /// Field shape is intentionally watchdog-readable: <c>Stage</c> +
    /// <c>StageStartedTicks</c> are plain public fields detected by
    /// field-signature match in <c>StallWatchdog.EmitWalAppendLifecycle</c>
    /// (the 2026-06-03 cohort confirmed literal nested-type-name match
    /// is fragile across ClrMD versions; field signatures are not).
    /// </para>
    /// </summary>
    internal sealed class PendingAppend
    {
        /// <summary>Tree id this dispatch belongs to.</summary>
        public string TreeId;

        /// <summary>Writer partition this dispatch targets.</summary>
        public int Partition;

        /// <summary>Number of WAL entries in this dispatch (1 for the single-entry path).</summary>
        public int EntryCount;

        /// <summary>Approximate byte size of the dispatched batch. The single-entry path leaves this at 0; the batched path may also leave it at 0 since computing entry sizes adds overhead and the watchdog uses EntryCount as the dominant volume signal.</summary>
        public int BatchBytes;

        /// <summary>Current lifecycle stage. Read as a raw byte by <c>StallWatchdog</c>; do not change the field type.</summary>
        public WalAppendStage Stage;

        /// <summary>Stopwatch ticks when <see cref="Stage"/> was last assigned. Read as a raw long by <c>StallWatchdog</c>; do not change the field type.</summary>
        public long StageStartedTicks;

        public PendingAppend(string treeId, int partition, int entryCount, int batchBytes)
        {
            TreeId = treeId;
            Partition = partition;
            EntryCount = entryCount;
            BatchBytes = batchBytes;
            Stage = WalAppendStage.Enqueued;
            StageStartedTicks = Stopwatch.GetTimestamp();
        }

        /// <summary>
        /// Mutates <see cref="Stage"/> and refreshes
        /// <see cref="StageStartedTicks"/>. Field writes are plain (no
        /// volatile / interlocked) because the watchdog walks a heap
        /// snapshot, not the live heap: a torn read picks up either the
        /// old or new stage value but never a frankenstein of both
        /// fields, and either is a valid attribution of the wedge
        /// instant.
        /// </summary>
        public void AdvanceTo(WalAppendStage stage)
        {
            Stage = stage;
            StageStartedTicks = Stopwatch.GetTimestamp();
        }
    }

    /// <summary>
    /// Per-(tree, partition) tracker holding the chain of in-flight
    /// <see cref="PendingAppend"/> stamps for one writer partition. The
    /// chain is a <see cref="LinkedList{T}"/> so the watchdog's
    /// node-by-node walk shape matches the shard-grain tracker exactly
    /// (the same walker helpers apply). The internal lock serialises
    /// link / unlink across concurrent dispatches; metric emission
    /// happens outside the lock to keep the critical section small.
    /// <para>
    /// Also owns the per-partition admission semaphore that caps
    /// <see cref="_inFlight"/> depth at
    /// <see cref="LatticeOptions.WalMaxPendingBatches"/>, mirroring the
    /// shard-side ceiling so the writer back-pressures honestly when
    /// the downstream shard cannot drain. The semaphore is initialised
    /// lazily at first dispatch with the first per-tree options
    /// snapshot the partition observes; per-tree
    /// <see cref="LatticeOptions.WalMaxPendingBatches"/> changes after
    /// first activation do not retune the cap (matches the existing
    /// per-tree-immutable convention for the shard-side ceiling and
    /// keeps the cap stable across the lifetime of one
    /// <see cref="PartitionTracker"/> so attribution of admission
    /// timeouts to a single configured cap is unambiguous).
    /// </para>
    /// </summary>
    internal sealed class PartitionTracker
    {
        public readonly string TreeId;
        private readonly LatticeOptionsResolver? _optionsResolver;
        internal string MetricTreeId => _optionsResolver?.GetMetricTreeId(TreeId) ?? TreeId;
        public readonly int Partition;
        public readonly LinkedList<PendingAppend> _inFlight = new();
        private readonly object _gate = new();
        // Semaphore initialised on first AcquireAsync call; null
        // when the per-tree options resolved at that moment opted
        // out via WalMaxPendingBatches <= 0 (the unbounded shape,
        // for parity with the historical pre-cap writer). Once
        // initialised, the cap is stable for the tracker's lifetime;
        // subsequent option changes do not re-tune the semaphore.
        private SemaphoreSlim? _admission;
        private int _admissionCap;

        // The carrier waiting for a slot that later dispatches board
        // (WalMergeConcurrentDispatches); null when none is waiting.
        // Guarded by _gate.
        private WalDispatchCarrier? _boarding;

        // Environment.TickCount64 before which dispatches take slots of their own:
        // set when a partition hosted by an earlier build refused a merged call.
        private long _mergeSuspendedUntil;

        /// <summary>How long dispatches stop merging after a partition refused a merged call because its silo runs an earlier build.</summary>
        internal static readonly TimeSpan MergeSuspension = TimeSpan.FromSeconds(30);

        public PartitionTracker(string treeId, int partition, LatticeOptionsResolver? optionsResolver = null)
        {
            TreeId = treeId;
            _optionsResolver = optionsResolver;
            Partition = partition;
        }

        /// <summary>
        /// Acquires a per-partition admission slot, bounding writer-side
        /// pending-dispatch depth at the per-tree
        /// <see cref="LatticeOptions.WalMaxPendingBatches"/> ceiling.
        /// Returns the wall-clock ms spent waiting (zero on the uncontended
        /// fast path; non-zero when the partition was at the cap and the
        /// caller had to wait for a peer dispatch to release its slot).
        /// Throws <see cref="TimeoutException"/> on
        /// <paramref name="timeout"/> expiry; the catch site is responsible
        /// for recording <see cref="LatticeMetrics.WalAppendAdmissionTimeouts"/>
        /// with the appropriate tags before re-throwing.
        /// <para>
        /// Throws <see cref="TimeoutException"/> naming
        /// <see cref="LatticeOptions.WalDrainBudget"/> when the owning
        /// <see cref="WalCommitLogWriter"/>'s drain token cancels while
        /// the caller is parked on the admission semaphore - parked
        /// callers release within bounded time of drain entry with an
        /// attributable exception. The drain token lives on the writer
        /// instance, not on this tracker, so a writer's drain cannot
        /// poison a tracker that a sibling (or successor) writer would
        /// resolve from the same shared map.
        /// </para>
        /// </summary>
        /// <param name="maxPending">Per-partition admission cap; opt-out / unbounded shape when &lt;= 0.</param>
        /// <param name="timeout">Per-call admission deadline; <see cref="System.Threading.Timeout.InfiniteTimeSpan"/> waits indefinitely.</param>
        /// <param name="cancellationToken">Caller-supplied cancellation token (typically <see cref="CancellationToken.None"/> from the foreground commit path).</param>
        /// <param name="drainToken">Writer-supplied drain token; cancelling it surfaces a typed <see cref="TimeoutException"/> naming <see cref="LatticeOptions.WalDrainBudget"/> to every parked caller without mutating any tracker state.</param>
        public async Task<double> AcquireAsync(int maxPending, TimeSpan timeout, CancellationToken cancellationToken, CancellationToken drainToken)
        {
            // Lazy first-use initialisation of the semaphore under the
            // tracker gate so the cap is set at most once even under
            // concurrent first dispatches. WalMaxPendingBatches <= 0 is
            // treated as the opt-out / unbounded shape; the semaphore
            // stays null and every dispatch admits immediately. Drain
            // state is NOT on the tracker - see the writer's _drainCts.
            EnsureAdmission(maxPending);
            if (_admission is null)
            {
                return 0d; // opt-out / unbounded path
            }

            // Fast path: if the semaphore is uncontended, WaitAsync
            // completes synchronously and the elapsed measurement is
            // sub-microsecond. Only the contended path pays the await
            // suspension cost.
            //
            // The drain-token must be observed alongside the caller's
            // CT, but only allocate a linked CTS when the caller's token
            // is genuinely cancellable. The dominant hot-path caller is
            // the leaf grain's foreground commit path, which typically
            // passes CancellationToken.None - linking unconditionally
            // would cost one CTS allocation per dispatch on every
            // append. When the caller's token cannot be cancelled, pass
            // drainToken directly; when both tokens are live, build the
            // link and dispose it in the finally.
            var startTicks = Stopwatch.GetTimestamp();
            CancellationTokenSource? linkedCts = null;
            CancellationToken waitToken;
            if (cancellationToken.CanBeCanceled)
            {
                linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, drainToken);
                waitToken = linkedCts.Token;
            }
            else
            {
                waitToken = drainToken;
            }
            try
            {
                bool acquired;
                if (timeout == Timeout.InfiniteTimeSpan)
                {
                    await _admission.WaitAsync(waitToken);
                    acquired = true;
                }
                else
                {
                    acquired = await _admission.WaitAsync(timeout, waitToken);
                }
                if (!acquired)
                {
                    throw AdmissionTimeout(timeout);
                }
                // Acquired a slot, but a drain that arrived between
                // the WaitAsync returning and us re-checking should
                // still fault the caller rather than letting it dispatch.
                // Release the slot we just took so the writer's drain
                // accounting does not see it as an undrained in-flight.
                if (drainToken.IsCancellationRequested)
                {
                    _admission.Release();
                    LatticeMetrics.WalAppendDrainReleases.Add(
                        1,
                        new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                        new KeyValuePair<string, object?>(LatticeMetrics.TagPartition, Partition),
                        LatticeTenantLabel.ForTree(TreeId));
                    throw new TimeoutException(
                        $"WAL append admission to writer partition {Partition} of tree '{TreeId}' was released by the owning WalCommitLogWriter's drain ({nameof(LatticeOptions.WalDrainBudget)}) before the dispatch could proceed; the silo is shutting down.");
                }
                return Stopwatch.GetElapsedTime(startTicks).TotalMilliseconds;
            }
            catch (OperationCanceledException) when (drainToken.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                // The drain signal fired while we were parked on the
                // semaphore. Convert to a typed TimeoutException so the
                // caller's catch site can attribute the trip to the
                // silo-drain path without source-walking, and record a
                // metric sample for dashboard observability.
                LatticeMetrics.WalAppendDrainReleases.Add(
                    1,
                    new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                    new KeyValuePair<string, object?>(LatticeMetrics.TagPartition, Partition),
                    LatticeTenantLabel.ForTree(TreeId));
                throw new TimeoutException(
                    $"WAL append admission to writer partition {Partition} of tree '{TreeId}' was released by the owning WalCommitLogWriter's drain ({nameof(LatticeOptions.WalDrainBudget)}) while parked on the admission semaphore; the silo is shutting down.");
            }
            finally
            {
                // Dispose the linked CTS only when we actually allocated
                // one (the cancellable-caller-token branch above). The
                // uncancellable-caller branch passes drainToken directly
                // and has no per-call allocation to release.
                linkedCts?.Dispose();
            }
        }

        /// <summary>
        /// Releases a previously-acquired admission slot. Safe to call
        /// even when the semaphore was opted-out (no-op).
        /// </summary>
        public void ReleaseAdmission()
        {
            _admission?.Release();
        }

        /// <summary>
        /// Initialises the admission semaphore on first use with
        /// <paramref name="maxPending"/> slots; the opt-out shape
        /// (<paramref name="maxPending"/> &lt;= 0) leaves it null.
        /// </summary>
        private void EnsureAdmission(int maxPending)
        {
            if (_admission is null && maxPending > 0)
            {
                lock (_gate)
                {
                    if (_admission is null)
                    {
                        _admissionCap = maxPending;
                        _admission = new SemaphoreSlim(initialCount: maxPending, maxCount: maxPending);
                    }
                }
            }
        }

        /// <summary>
        /// The <see cref="TimeoutException"/> a dispatch receives when no admission
        /// slot freed within <paramref name="timeout"/>, whether it waited for a slot
        /// of its own or aboard a <see cref="WalDispatchCarrier"/>.
        /// </summary>
        internal TimeoutException AdmissionTimeout(TimeSpan timeout) => new(
            $"WAL append admission to writer partition {Partition} of tree '{TreeId}' exceeded the {timeout} admission deadline ({nameof(LatticeOptions.WalAppendDispatchTimeout)}); the partition's pending-append tracker was saturated at cap={_admissionCap} ({nameof(LatticeOptions.WalMaxPendingBatches)}) and no slot freed within the deadline, indicating a wedged downstream shard.");

        /// <summary>
        /// Boards the partition's waiting <see cref="WalDispatchCarrier"/>, or starts
        /// one, when every admission slot is in use
        /// (<see cref="LatticeOptions.WalMergeConcurrentDispatches"/>). Returns
        /// <see langword="null"/> when the caller should take a slot of its own
        /// through <see cref="AcquireAsync"/>: a slot is free, the cap is opted out,
        /// the writer is draining, or merging is suspended.
        /// </summary>
        /// <param name="writer">
        /// The caller's writer. Silos of two clusters in one process share this tracker if they have a tree of the same name,
        /// and a carrier's calls all go to one log: it takes the dispatches of one writer only.
        /// </param>
        /// <param name="maxPending">The partition's admission cap.</param>
        /// <param name="walPartitions">The tree's WAL partition count, for the dispatch histogram's tags.</param>
        /// <param name="drainToken">The owning writer's drain token.</param>
        internal WalDispatchSeat? TryBoard(WalCommitLogWriter writer, int maxPending, int walPartitions, CancellationToken drainToken)
        {
            if (maxPending <= 0 || drainToken.IsCancellationRequested || IsMergeSuspended)
            {
                return null;
            }

            EnsureAdmission(maxPending);
            WalDispatchCarrier carrier;
            var start = false;
            lock (_gate)
            {
                var waiting = _boarding;
                if (waiting is not null && ReferenceEquals(waiting.Writer, writer) && waiting.TryBoard())
                {
                    carrier = waiting;
                }
                else
                {
                    if (_admission!.CurrentCount > 0)
                    {
                        return null;
                    }

                    carrier = new WalDispatchCarrier(this, writer, _admissionCap, walPartitions);
                    carrier.TryBoard();
                    _boarding = carrier;
                    start = true;
                }
            }

            if (start)
            {
                carrier.Start(drainToken);
            }

            return new WalDispatchSeat(carrier);
        }

        /// <summary>Stops <paramref name="carrier"/> taking boarders, once it holds a slot or has been abandoned.</summary>
        internal void CloseBoarding(WalDispatchCarrier carrier)
        {
            lock (_gate)
            {
                if (ReferenceEquals(_boarding, carrier))
                {
                    _boarding = null;
                }
            }
        }

        /// <summary>The number of dispatches aboard the carrier waiting for a slot; zero when none is waiting.</summary>
        internal int WaitingAboard
        {
            get
            {
                lock (_gate)
                {
                    return _boarding?.Aboard ?? 0;
                }
            }
        }

        /// <summary>Whether dispatches currently take slots of their own because a merged call was refused.</summary>
        internal bool IsMergeSuspended => Environment.TickCount64 < Volatile.Read(ref _mergeSuspendedUntil);

        /// <summary>Stops merging for <see cref="MergeSuspension"/>: the partition's silo runs an earlier build.</summary>
        internal void SuspendMerge() =>
            Volatile.Write(ref _mergeSuspendedUntil, Environment.TickCount64 + (long)MergeSuspension.TotalMilliseconds);

        /// <summary>Counts one parked caller released by a drain.</summary>
        internal void CountDrainRelease() =>
            LatticeMetrics.WalAppendDrainReleases.Add(
                1,
                new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                new KeyValuePair<string, object?>(LatticeMetrics.TagPartition, Partition),
                LatticeTenantLabel.ForTree(TreeId));

        /// <summary>Records a carrier's grain dispatch starting, as a dispatch of its own records it once admitted.</summary>
        /// <param name="preDepth">The partition's pending-dispatch depth before the carrier's stamp was linked.</param>
        internal void RecordCarrierDispatched(int preDepth)
        {
            // Named apart from the writer's own tag locals: the metric-priming analyser
            // reads a tag variable by name across the file, and a name bound to two
            // different expressions is unreadable to it.
            var carrierTreeTag = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId);
            var carrierPartitionTag = new KeyValuePair<string, object?>(LatticeMetrics.TagPartition, Partition);
            var carrierTenantTag = LatticeTenantLabel.ForTree(TreeId);
            LatticeMetrics.WalAppendDispatched.Add(1, carrierTreeTag, carrierPartitionTag, carrierTenantTag);
            LatticeMetrics.WalAppendPendingDispatches.Record(preDepth, carrierTreeTag, carrierPartitionTag, carrierTenantTag);
        }

        /// <summary>Records the entries a carrier's grain dispatch carries, on the per-dispatch entry histogram.</summary>
        internal void RecordCarrierEntries(int walPartitions, int walMaxPendingBatches, int entryCount) =>
            RecordDispatchEntries(MetricTreeId, TreeId, Partition, walPartitions, walMaxPendingBatches, entryCount);

        /// <summary>
        /// Returns the pre-link depth (the count callers would observe
        /// in the partition's pending-append histogram for this enqueue)
        /// and links <paramref name="pending"/> at the tail.
        /// </summary>
        public int LinkReturningPreDepth(PendingAppend pending)
        {
            lock (_gate)
            {
                var pre = _inFlight.Count;
                _inFlight.AddLast(pending);
                return pre;
            }
        }

        public void Unlink(PendingAppend pending)
        {
            lock (_gate)
            {
                // LinkedList.Remove(T) is O(n) on the value walker. We
                // ALWAYS hold an exclusive reference to the same instance
                // we linked, so use the reference-based Remove via a
                // cached node would require a refactor; instead, the
                // hot-path cost is bounded by the partition's in-flight
                // depth which the WalMaxPendingBatches ceiling caps at a
                // small value (default 16). For a wedged partition the
                // unlink never runs (the await never returns), so the
                // O(n) cost never compounds.
                _inFlight.Remove(pending);
            }
        }

        /// <summary>
        /// Snapshot read used by the silo-scoped saturation sampler
        /// that backs <see cref="Orleans.Lattice.IWalSaturationSignal"/>.
        /// Returns the partition's current in-flight depth, the
        /// admission cap (<c>0</c> when the semaphore is in the
        /// opt-out / unbounded shape), and a heuristic indicating
        /// whether the admission semaphore has any parked callers
        /// (depth at-or-above cap with cap &gt; 0).
        /// <para>
        /// Reads <see cref="_inFlight"/>.Count under the same lock the
        /// link / unlink paths use so the snapshot cannot tear; the
        /// cap and parked-callers heuristic are derived from the
        /// already-snapshotted depth so the result is internally
        /// consistent. The sampler invokes this every
        /// <see cref="LatticeOptions.WalSaturationSampleInterval"/>
        /// across every live partition tracker, so the snapshot must
        /// be allocation-free; the returned value type satisfies that.
        /// </para>
        /// </summary>
        internal PartitionDepthSnapshot SnapshotDepth()
        {
            int depth;
            lock (_gate)
            {
                depth = _inFlight.Count;
            }
            var cap = _admissionCap;
            // Parked callers heuristic: when the cap is in effect
            // (cap > 0) and the tracker's in-flight depth has reached
            // the cap, AcquireAsync callers parked on the semaphore
            // are blocked waiting for a peer dispatch to release a
            // slot. We do not have an exact wait-queue count from
            // SemaphoreSlim, but the depth-at-cap condition is the
            // condition the public surface AC#3 names for the
            // Saturated state ("semaphore at cap with non-empty wait
            // queue"); the wait-queue side is implied by any caller
            // that arrived after the cap was reached.
            var hasParkedCallers = cap > 0 && depth >= cap;
            return new PartitionDepthSnapshot(TreeId, Partition, depth, cap, hasParkedCallers);
        }
    }

    /// <summary>
    /// Allocation-free snapshot of a single
    /// <see cref="PartitionTracker"/>'s current admission state.
    /// Consumed by the silo-scoped saturation sampler that backs
    /// <see cref="Orleans.Lattice.IWalSaturationSignal"/>.
    /// </summary>
    /// <param name="TreeId">The tree id owning this partition tracker.</param>
    /// <param name="Partition">The partition index within the tree.</param>
    /// <param name="InFlightDepth">Current count of in-flight dispatches linked into the partition's chain.</param>
    /// <param name="AdmissionCap">The per-partition admission cap (the <see cref="LatticeOptions.WalMaxPendingBatches"/> value snapshotted at first use). <c>0</c> when the semaphore is in the opt-out / unbounded shape.</param>
    /// <param name="HasParkedCallers">Heuristic: <c>true</c> when the admission semaphore is at cap and any further <c>AcquireAsync</c> caller is parked.</param>
    internal readonly record struct PartitionDepthSnapshot(
        string TreeId,
        int Partition,
        int InFlightDepth,
        int AdmissionCap,
        bool HasParkedCallers);
}
