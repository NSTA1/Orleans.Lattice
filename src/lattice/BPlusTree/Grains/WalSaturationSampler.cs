using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Diagnostics;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Silo-scoped hosted service that ticks at
/// <see cref="LatticeOptions.WalSaturationSampleInterval"/>, reads the
/// writer-side admission-gate state and the per-(tree, shard)
/// dispatch-timeout trip deltas from <see cref="WalCommitLogWriter"/>,
/// recomputes the per-tree saturation classification, and writes the
/// result through to <see cref="WalSaturationSignal"/>. Transitions
/// fire the <see cref="LatticeMetrics.WalSaturationTransitions"/>
/// counter and dispatch fan-out through
/// <see cref="WalSaturationObserverDispatcher"/>.
/// <para>
/// Single-threaded by construction: each tick awaits the previous
/// tick's observer fan-out before scheduling the next, so an observer
/// that takes longer than the sample interval back-pressures the
/// sampler rather than overlapping ticks. Cancellation: the loop
/// exits cleanly when <see cref="StopAsync"/> fires.
/// </para>
/// <para>
/// Idle cost: when no partition tracker exists (an idle silo with no
/// tree traffic) the loop's per-tick work is a no-op - the
/// dictionary enumeration is empty and the dispatch-timeout snapshot
/// is empty. When traffic exists, per-tick work is one
/// <see cref="System.Collections.Concurrent.ConcurrentDictionary{TKey, TValue}"/>
/// enumeration plus per-tree state arithmetic, never a grain call.
/// </para>
/// </summary>
internal sealed class WalSaturationSampler : IHostedService, IDisposable
{
    /// <summary>Benchmark census: consumers the drain-lag pass visited, summed over ticks (#6166).</summary>
    internal const string DrainLagScanVisitedCensus = "wal.sampler.drain-lag.visited";

    /// <summary>Benchmark census: microseconds the drain-lag pass spent visiting, summed over ticks (#6166).</summary>
    internal const string DrainLagScanMicrosCensus = "wal.sampler.drain-lag.us";

    /// <summary>
    /// The drain-lag buffer's length kept across ticks however few consumers the last pass
    /// copied; a longer buffer is cut back once a pass uses under a quarter of it.
    /// </summary>
    private const int DrainLagBufferRetainedLength = 1024;

    private readonly WalSaturationSignal _signal;

    /// <summary>
    /// The fresh consumers the in-memory registry copies out for one tree's drain-lag pass,
    /// reused across trees and ticks (#6166). Only the sample loop touches it.
    /// </summary>
    private WalCursorSnapshot[] _drainLagBuffer = [];
    private readonly WalSaturationObserverDispatcher _dispatcher;
    private readonly IWalCursorRegistry _cursors;
    private readonly IOptionsMonitor<LatticeOptions> _options;
    private readonly ILogger<WalSaturationSampler> _logger;
    private readonly TimeProvider _time;

    // Per-(tree, shard) prior reading of the cumulative dispatch-
    // timeout trip counter; the per-tick delta is the source signal
    // for the dispatch-timeout half of the Saturated classification.
    // First-tick deltas are skipped (the prior reading initialises to
    // the live value) so a silo that starts after a long-running wedge
    // does not double-count the historical trips it inherited from the
    // static counter.
    private readonly ConcurrentDictionary<(string TreeId, int Shard), long> _priorDispatchTimeoutCounts
        = new();

    // Per-(tree, shard) prior reading of the cumulative provider-
    // failure counter; same per-tick delta-from-prior pattern as the
    // dispatch-timeout counter above. Feeds the third Saturated branch
    // (provider-side commit failure rate, e.g. the Azure-Tables-
    // single-account 409-Conflict burst), which the dispatch-timeout
    // counter cannot reach because terminal provider failures surface
    // well within the dispatch deadline. First-tick deltas are skipped
    // for the same reason (no double-counting of historical failures
    // inherited from the static counter on a late-starting silo).
    private readonly ConcurrentDictionary<(string TreeId, int Shard), long> _priorProviderFailureCounts
        = new();

    // Per-(tree, shard) prior reading of the cumulative flush-latency
    // trip counter; same per-tick delta-from-prior pattern as the
    // dispatch-timeout / provider-failure counters above. Feeds the
    // fourth Saturated branch (sustained slow flushes on small-batch
    // workloads where the indirect HasParkedCallers signal is too
    // thin). First-tick deltas are skipped for the same baseline
    // reason - no double-counting of historical trips inherited from
    // the static counter on a late-starting silo.
    private readonly ConcurrentDictionary<(string TreeId, int Shard), long> _priorFlushLatencyTripCounts
        = new();
    private bool _priorInitialised;

    // Per-tree wall-clock of the most recent tick at which the
    // classifier observed Saturated. The classifier consults this
    // on every tick to upgrade a transient Healthy classification to
    // Throttled while the recovery window is still open, so the
    // advisory regime persists across bursty per-partition WAL drain
    // cycles instead of flapping at the sampler cadence. Single-
    // threaded (sampler thread only); no concurrency primitives
    // needed. Grows monotonically with the set of trees ever observed,
    // matching the bounded cardinality of the underlying
    // WalSaturationSignal._states dictionary.
    private readonly Dictionary<string, DateTimeOffset> _lastSaturatedTickUtc
        = new(StringComparer.Ordinal);

    // Per-tree consecutive-window counter for the flush-latency
    // classifier input. Incremented on every sampler tick
    // whose per-window flush-latency trip delta is non-zero for the
    // tree and reset to zero on every tick whose delta is zero. The
    // classifier escalates the tree to Saturated via the flush-latency
    // branch when the counter reaches
    // LatticeOptions.WalSaturationFlushLatencySampleWindows. Single-
    // threaded (sampler thread only); no concurrency primitives
    // needed. Grows monotonically with the set of trees ever observed
    // with the flush-latency input enabled, matching the bounded
    // cardinality of the underlying WalSaturationSignal._states
    // dictionary.
    private readonly Dictionary<string, int> _consecutiveFlushLatencyWindows
        = new(StringComparer.Ordinal);

    // Per-tree consecutive-window counter for the drain-lag classifier
    // input. Incremented on every sampler tick whose freshly-computed drain-lag
    // is over the threshold and reset to zero on every tick whose fresh lag is
    // at/under it. The classifier holds the tree at Throttled via the drain-lag
    // branch when the counter reaches
    // LatticeOptions.WalSaturationMaterialiserLagSampleWindows. Drain lag is a
    // sustained-pressure signal, so it drives Throttled (a pure back-off) rather
    // than Saturated - it never engages the admission gate's
    // LatticeSaturatedException fast-fail.
    private readonly Dictionary<string, int> _consecutiveMaterialiserDrainLagWindows
        = new(StringComparer.Ordinal);

    // Monotonic timestamps, bounded by currently over-threshold trees.
    private readonly Dictionary<string, long> _lastDrainLagHolderLogTimestamp
        = new(StringComparer.Ordinal);
    private readonly Dictionary<string, long> _lastUnknownDrainLagLogTimestamp
        = new(StringComparer.Ordinal);
    private bool _warnedUnavailableCursorTreeDiscovery;

    // Per-(tree, shard) prior reading of the cumulative durable pin-write
    // latency-trip counter maintained caller-side by
    // WalMaterialiserPinPressure. Same per-tick delta-from-prior pattern as the
    // dispatch-timeout / provider-failure / flush-latency counters above, with
    // the same first-tick baseline skip.
    //
    // This is the sampler's ONLY input that observes the DURABLE WAL retention
    // floor. Every other input, drain lag included, reads in-memory progress:
    // the drain-lag input measures the gap between the WAL head and the
    // in-memory cursor registry, which keeps advancing perfectly well while the
    // durable pin store is stalled. The floor the WAL GC actually trims against
    // is the durable one, so a stalled pin store is invisible to every other
    // input and the signal reads Healthy while the tree's retained WAL is
    // permanently unreleasable. Do not read that condition off the footprint:
    // a tree only grows while it is being written to, so a stalled tree is flat
    // the rest of the time and its bytes stay unreleasable either way.
    // That is issue #2015, and this counter is what closes it.
    private readonly ConcurrentDictionary<(string TreeId, int Shard), long> _priorPinLatencyTripCounts
        = new();

    // Per-tree consecutive-window counter for the durable pin-latency
    // classifier input, mirroring _consecutiveFlushLatencyWindows. Reaching
    // LatticeOptions.WalSaturationMaterialiserPinLatencySampleWindows holds the
    // tree at Throttled.
    //
    // Throttled, deliberately, and NOT Saturated: a stalled pin store is a
    // retention-floor maintenance problem, not an acute inability to accept
    // writes. Escalating it to Saturated would engage the writer admission
    // gate's LatticeSaturatedException fast-fail and convert slow WAL trimming
    // into user-visible write failures - which, in the incident that motivated
    // this input, would have made the outage strictly worse. Slowing producers
    // is the correct response: it gives the pin store room to drain.
    private readonly Dictionary<string, int> _consecutiveMaterialiserPinLatencyWindows
        = new(StringComparer.Ordinal);

    // Reusable per-tick accumulator map and a small free-list of accumulator
    // objects. The sampler is single-threaded (each tick awaits the previous
    // tick's fan-out before the next is scheduled), so the map and the pooled
    // accumulators can be reused across ticks instead of allocating a fresh
    // Dictionary plus one TreeAccumulator per active tree on every 200 ms tick.
    // Both are bounded by the per-tick live-tree cardinality. Single-threaded
    // access only - no concurrency primitives needed.
    private readonly Dictionary<string, TreeAccumulator> _perTree
        = new(StringComparer.Ordinal);
    private readonly Stack<TreeAccumulator> _accumulatorPool = new();

    // Rents a zeroed accumulator for the tree from the pool (or allocates one
    // when the pool is empty) and stores it in the reusable per-tick map.
    private TreeAccumulator RentAccumulator(string treeId)
    {
        var acc = _accumulatorPool.Count > 0 ? _accumulatorPool.Pop() : new TreeAccumulator();
        acc.Reset(treeId);
        _perTree[treeId] = acc;
        return acc;
    }

    // Each ranked holder gets a structured line under one timestamped observation.
    private void LogDrainLagHolder(
        string treeId,
        long lagTicks,
        int laggingConsumers,
        int unclaimedConsumers,
        in WalCursorSnapshot minHolder,
        DateTimeOffset observedAt,
        Guid observationId,
        int holderRank,
        int holderCount)
    {
        double? positionAgeSeconds = minHolder.CursorAdvancedAtTicks is { } advancedAt && advancedAt > 0
            ? TimeSpan.FromTicks(observedAt.UtcTicks - advancedAt).TotalSeconds
            : null;

        _logger.LogWarning(
            "Materialiser drain lag for tree {TreeId} is over the threshold at {DrainLagSeconds:F1}s across {LaggingConsumers} lagging consumer(s), {UnclaimedConsumers} consumer(s) with no checkpoint claim not counted. Holder {HolderRank}/{HolderCount}: {ConsumerId} at cursor {Cursor}; last report {ReportAgeSeconds:F1}s ago, position last advanced {PositionAgeSeconds}s ago (null when not observed since registration). Observation {ObservationId} at {ObservedAtUtc:O}.",
            treeId,
            TimeSpan.FromTicks(lagTicks).TotalSeconds,
            laggingConsumers,
            unclaimedConsumers,
            holderRank,
            holderCount,
            minHolder.ConsumerId,
            minHolder.Cursor,
            TimeSpan.FromTicks(observedAt.UtcTicks - minHolder.LastReportedAtTicks).TotalSeconds,
            positionAgeSeconds,
            observationId,
            observedAt);
    }

    private CancellationTokenSource? _loopCts;
    private Task? _loopTask;

    // Epic #6907 (#6911): the partitions whose own acute input crossed its
    // Saturated threshold, for estate load shedding to attribute to the account
    // each one is placed on. Null when the host registers no ledger; inert until
    // the ledger is enabled.
    private readonly WalAcutePartitionLedger? _acutePartitions;

    // Per-(tree, shard) run of consecutive ticks with a flush-latency trip, for
    // the partition-local half of the flush-latency input. Holds only the
    // partitions whose run the latest tick extended: every other entry is
    // dropped at the end of the flush-latency loop. Only extended while the
    // ledger is enabled.
    private readonly Dictionary<(string TreeId, int Shard), (int Run, long Tick)> _partitionFlushLatencyRuns = new();
    private long _sampleTick;

    /// <summary>The ledger this sampler notes acute partitions into, or <see langword="null"/>. Test seam.</summary>
    internal WalAcutePartitionLedger? AcutePartitions => _acutePartitions;

    /// <summary>Partitions with a live flush-latency run. Test seam for the map's bound.</summary>
    internal int PartitionFlushLatencyRunCount => _partitionFlushLatencyRuns.Count;

    public WalSaturationSampler(
        WalSaturationSignal signal,
        WalSaturationObserverDispatcher dispatcher,
        IOptionsMonitor<LatticeOptions> options,
        ILogger<WalSaturationSampler> logger,
        IWalCursorRegistry cursors,
        WalAcutePartitionLedger? acutePartitions = null)
        : this(signal, dispatcher, options, logger, TimeProvider.System, cursors, acutePartitions)
    {
    }

    /// <summary>
    /// Test constructor accepting a custom <see cref="TimeProvider"/>
    /// so unit tests can drive the sampler deterministically through a
    /// <c>FakeTimeProvider</c>.
    /// </summary>
    internal WalSaturationSampler(
        WalSaturationSignal signal,
        WalSaturationObserverDispatcher dispatcher,
        IOptionsMonitor<LatticeOptions> options,
        ILogger<WalSaturationSampler> logger,
        TimeProvider time,
        IWalCursorRegistry cursors,
        WalAcutePartitionLedger? acutePartitions = null)
    {
        ArgumentNullException.ThrowIfNull(signal);
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(time);
        ArgumentNullException.ThrowIfNull(cursors);
        _signal = signal;
        _dispatcher = dispatcher;
        _cursors = cursors;
        _options = options;
        _logger = logger;
        _time = time;
        _acutePartitions = acutePartitions;
    }

    /// <inheritdoc />
    public Task StartAsync(CancellationToken cancellationToken)
    {
        var interval = _options.Get(string.Empty).WalSaturationSampleInterval;
        if (interval == Timeout.InfiniteTimeSpan)
        {
            // Operator explicitly disabled the sampler. Leave the loop
            // dormant - every tree's signal stays Healthy forever, and
            // the polling getters / observable gauge reflect that.
            _logger.LogDebug(
                "WAL saturation sampler disabled via WalSaturationSampleInterval = Infinite; signal pinned to Healthy.");
            return Task.CompletedTask;
        }

        _loopCts = new CancellationTokenSource();
        _loopTask = Task.Run(() => SampleLoopAsync(_loopCts.Token), CancellationToken.None);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_loopCts is null) return;
        try
        {
            _loopCts.Cancel();
        }
        catch (ObjectDisposedException) { /* defensive */ }
        if (_loopTask is not null)
        {
            try
            {
                await _loopTask.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { /* host shutdown bound exhausted */ }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "WAL saturation sampler loop faulted during shutdown.");
            }
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        _loopCts?.Dispose();
    }

    private async Task SampleLoopAsync(CancellationToken cancellationToken)
    {
        // The sample interval is a silo-global option (read off the empty-key
        // default), so it is hoisted out of the loop and read once: re-reading
        // it on every tick bought nothing but an IOptionsMonitor.Get per tick.
        // A change to the cadence takes effect on the next silo start, matching
        // the Infinite-disables guard already applied once in StartAsync.
        var interval = _options.Get(string.Empty).WalSaturationSampleInterval;

        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await SampleOnceAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                // Defensive: the sampler must never crash the silo. Log
                // and continue; the next tick re-reads the signal from
                // scratch.
                _logger.LogWarning(ex, "WAL saturation sampler tick threw; continuing on next tick.");
            }

            try
            {
                if (interval == Timeout.InfiniteTimeSpan)
                {
                    break;
                }
                await Task.Delay(interval, _time, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
        }
    }

    /// <summary>
    /// Performs a single sampler pass. Exposed as <c>internal</c> so
    /// unit tests can drive the sampler one tick at a time without
    /// wiring up the host's <see cref="IHostedService"/> lifecycle.
    /// </summary>
    internal async ValueTask SampleOnceAsync(CancellationToken cancellationToken)
    {
        var opts = _options.Get(string.Empty);

        // Epic #6907 (#6911): each partition whose OWN acute counter crosses its
        // Saturated threshold below is noted for estate load shedding, which
        // attributes it to the storage account the partition is placed on. Only
        // while a consumer drains the ledger.
        var acutePartitions = _acutePartitions is { IsEnabled: true } ledger ? ledger : null;
        _sampleTick++;

        // Snapshot every live partition tracker's depth + cap once per
        // tick. The tracker map is concurrent and the snapshot is
        // allocation-bounded by the live (tree, partition) cardinality.
        // We aggregate into a small per-tree accumulator to derive each
        // tree's worst-case depth ratio + parked-callers flag.
        // Reclaim the previous tick's accumulators into the free-list and clear
        // the reusable per-tick map. Done at the START of the tick (not in a
        // finally) so every early-return path below leaves the map populated for
        // inspection yet still gets cleaned up before the next tick reuses it.
        // The sampler is single-threaded, so no instance can be in flight here.
        foreach (var pooled in _perTree.Values)
        {
            _accumulatorPool.Push(pooled);
        }
        _perTree.Clear();
        var perTree = _perTree;
        foreach (var kv in WalCommitLogWriter._trackers)
        {
            var snap = kv.Value.SnapshotDepth();
            if (!perTree.TryGetValue(snap.TreeId, out var acc))
            {
                acc = RentAccumulator(snap.TreeId);
            }
            // Ratio is 0 when the semaphore is in the unbounded shape
            // (cap == 0); a tree using opt-out admission cannot be
            // throttled / saturated via the admission path. The
            // dispatch-timeout path (below) still applies.
            double ratio = snap.AdmissionCap > 0
                ? (double)snap.InFlightDepth / snap.AdmissionCap
                : 0.0;
            if (ratio > acc.MaxDepthRatio)
            {
                acc.MaxDepthRatio = ratio;
                acc.AttributedPartition = snap.Partition;
            }
            if (snap.HasParkedCallers)
            {
                acc.HasParkedCallers = true;
                // Record the partition for attribution if we did not
                // already get a partition from the depth-ratio path.
                acc.AttributedPartition ??= snap.Partition;
            }

            // (#3348) Retain this partition's own reading so the
            // classifier can be re-run per partition below. The roll-up
            // above is what every tree-wide consumer sees; this is what
            // the writer's own admission gate consults.
            acc.Partitions.Add((snap.Partition, ratio, snap.HasParkedCallers));
        }

        // Snapshot the per-(tree, shard) cumulative dispatch-timeout
        // trip counts and compute the per-window delta from the
        // previous reading. First tick initialises the prior baseline
        // without firing any transitions, so a silo that comes up after
        // a long-running wedge does not double-count historical trips.
        foreach (var kv in WalCommitLogWriter._dispatchTimeoutCounts)
        {
            var (treeId, shard) = kv.Key;
            var current = kv.Value;
            var prior = _priorDispatchTimeoutCounts.TryGetValue(kv.Key, out var p) ? p : 0L;
            _priorDispatchTimeoutCounts[kv.Key] = current;
            if (!_priorInitialised) continue;

            var delta = current - prior;
            if (delta <= 0) continue;

            if (acutePartitions is not null && delta >= opts.WalSaturationDispatchTimeoutThreshold)
            {
                acutePartitions.Note(treeId, shard, WalSaturationCause.DispatchTimeouts);
            }

            if (!perTree.TryGetValue(treeId, out var acc))
            {
                acc = RentAccumulator(treeId);
            }
            acc.DispatchTimeoutDeltaInWindow += delta;
            acc.AttributedShard ??= shard;
        }

        // Snapshot the per-(tree, shard) cumulative provider-failure
        // counts and compute the per-window delta from the previous
        // reading. Mirrors the dispatch-timeout loop above by
        // construction so a peer call site that increments either
        // counter from a writer broad catch is observed on the next
        // sampler tick with the same first-tick-baseline semantics.
        // Feeds the third Saturated branch in Classify.
        foreach (var kv in WalCommitLogWriter._providerFailureCounts)
        {
            var (treeId, shard) = kv.Key;
            var current = kv.Value;
            var prior = _priorProviderFailureCounts.TryGetValue(kv.Key, out var p) ? p : 0L;
            _priorProviderFailureCounts[kv.Key] = current;
            if (!_priorInitialised) continue;

            var delta = current - prior;
            if (delta <= 0) continue;

            if (acutePartitions is not null
                && opts.WalSaturationProviderFailureRateThreshold > 0
                && delta >= opts.WalSaturationProviderFailureRateThreshold)
            {
                acutePartitions.Note(treeId, shard, WalSaturationCause.ProviderFailures);
            }

            if (!perTree.TryGetValue(treeId, out var acc))
            {
                acc = RentAccumulator(treeId);
            }
            acc.ProviderFailureDeltaInWindow += delta;
            acc.AttributedShard ??= shard;
        }

        // Snapshot the per-(tree, shard) cumulative flush-latency trip
        // counts and compute the per-window delta from the previous
        // reading. Mirrors the dispatch-timeout / provider-failure
        // loops above by construction; the writer-side increment site
        // (WalShardGrain after WalAppendProviderDuration.Record) is
        // gated on LatticeOptions.WalSaturationFlushLatencyThreshold
        // being non-null, so when the input is disabled the map stays
        // empty and this loop is a no-op. Feeds the fourth Saturated
        // branch in Classify via the per-tree consecutive-window
        // counter on _consecutiveFlushLatencyWindows.
        foreach (var kv in WalCommitLogWriter._flushLatencyTripCounts)
        {
            var (treeId, shard) = kv.Key;
            var current = kv.Value;
            var prior = _priorFlushLatencyTripCounts.TryGetValue(kv.Key, out var p) ? p : 0L;
            _priorFlushLatencyTripCounts[kv.Key] = current;
            if (!_priorInitialised) continue;

            var delta = current - prior;
            if (delta <= 0) continue;

            if (acutePartitions is not null && opts.WalSaturationFlushLatencyThreshold is not null)
            {
                // The partition's own run of consecutive tripping ticks. Every
                // entry left in the map was extended on the previous tick (the
                // rest are dropped below), so a tick without a trip ends a run.
                var run = _partitionFlushLatencyRuns.TryGetValue(kv.Key, out var last) ? last.Run + 1 : 1;
                _partitionFlushLatencyRuns[kv.Key] = (run, _sampleTick);
                if (run >= opts.WalSaturationFlushLatencySampleWindows)
                {
                    acutePartitions.Note(treeId, shard, WalSaturationCause.FlushLatency);
                }
            }

            if (!perTree.TryGetValue(treeId, out var acc))
            {
                acc = RentAccumulator(treeId);
            }
            acc.FlushLatencyTripDeltaInWindow += delta;
            acc.AttributedShard ??= shard;
        }

        // No tick, no run: drop every partition run this tick did not extend, so
        // the map holds only partitions tripping now, never a deleted or idle
        // tree's. Removal during enumeration is supported and allocates nothing.
        if (_partitionFlushLatencyRuns.Count > 0)
        {
            foreach (var (key, entry) in _partitionFlushLatencyRuns)
            {
                if (entry.Tick != _sampleTick)
                {
                    _partitionFlushLatencyRuns.Remove(key);
                }
            }
        }

        // Snapshot the per-(tree, shard) cumulative durable pin-write
        // latency-trip counts. Mirrors the flush-latency loop above exactly.
        // The increment site (LeafCursorReporter, caller-side, via
        // WalMaterialiserPinPressure) is gated on
        // LatticeOptions.WalSaturationMaterialiserPinLatencyThreshold being
        // non-null, so when the input is disabled the map stays empty and this
        // loop is a no-op.
        //
        // The counter is incremented by the CALLER rather than by the pin grain
        // because the sampler reads process-wide statics: the pin activation for
        // a shard lives on exactly one silo, so a grain-side increment would be
        // invisible to every sampler but that silo's. Reporting leaves are
        // cluster-wide, so measuring the write from the caller's side puts the
        // reading in every process that could act on it.
        foreach (var kv in WalMaterialiserPinPressure._latencyTrips)
        {
            var (treeId, shard) = kv.Key;
            var current = kv.Value;
            var prior = _priorPinLatencyTripCounts.TryGetValue(kv.Key, out var pp) ? pp : 0L;
            _priorPinLatencyTripCounts[kv.Key] = current;
            if (!_priorInitialised) continue;

            var delta = current - prior;
            if (delta <= 0) continue;

            if (!perTree.TryGetValue(treeId, out var acc))
            {
                acc = RentAccumulator(treeId);
            }
            acc.MaterialiserPinLatencyTripDeltaInWindow += delta;
            acc.AttributedShard ??= shard;
        }

        _priorInitialised = true;

        var dispatchThreshold = opts.WalSaturationDispatchTimeoutThreshold;
        var providerFailureThreshold = opts.WalSaturationProviderFailureRateThreshold;
        var throttledRatio = opts.WalSaturationThrottledRatio;
        var recoveryWindow = opts.WalSaturationRecoveryWindow;
        // (#3348) Whether an admission semaphore merely at its cap is an acute
        // (Saturated) input or a back-pressure (Throttled) one. See
        // LatticeOptions.WalSaturationAcuteOnly.
        var parkedCallersSaturate = !opts.WalSaturationAcuteOnly;
        // (#3402) How many parked admission-gate callers a single tick may
        // release once a partition reads Healthy. Paces the recovery so the
        // released herd cannot instantly re-saturate the partition it was
        // just admitted into.
        var recoveryReleaseBatch = opts.WalSaturationRecoveryReleaseBatch;
        var flushLatencyEnabled = opts.WalSaturationFlushLatencyThreshold is not null;
        var flushLatencySampleWindows = opts.WalSaturationFlushLatencySampleWindows;
        var drainLagEnabled = opts.WalSaturationMaterialiserLagThreshold is not null;
        var drainLagSampleWindows = opts.WalSaturationMaterialiserLagSampleWindows;
        var drainLagThreshold = opts.WalSaturationMaterialiserLagThreshold;
        var drainLagConsumerFreshness = opts.WalDrainLagConsumerFreshness;
        var pinLatencyEnabled = opts.WalSaturationMaterialiserPinLatencyThreshold is not null;
        var pinLatencySampleWindows = opts.WalSaturationMaterialiserPinLatencySampleWindows;
        var observedAt = _time.GetUtcNow();
        var drainLagReportedAtOrAfterTicks = drainLagConsumerFreshness == TimeSpan.Zero
            ? long.MinValue
            : observedAt.UtcTicks - drainLagConsumerFreshness.Ticks;

        // Measure the oldest unread append, not a range-scoped applied HLC.
        // These checkpoints are advisory only; GC's HLC, vector and block-pin
        // meets remain independent. Missing local append history is reported
        // explicitly, with only a known lower bound used for pacing.
        if (drainLagEnabled && drainLagThreshold is { } lagThreshold)
        {
            var trees = new HashSet<string>(WalCommitLogWriter._walAppendTimes.Keys, StringComparer.Ordinal);
            trees.UnionWith(WalCommitLogWriter._walHeadWallClockTicks.Keys);
            var registeredTrees = await _cursors.GetRegisteredTreeNamesAsync(cancellationToken).ConfigureAwait(false);
            if (registeredTrees is not null)
                trees.UnionWith(registeredTrees);
            else if (!_warnedUnavailableCursorTreeDiscovery)
            {
                _logger.LogWarning(
                    "The WAL cursor registry cannot enumerate registered trees. Drain age is unavailable for trees without observed local WAL activity; mutation HLCs are never substituted.");
                _warnedUnavailableCursorTreeDiscovery = true;
            }
            foreach (var treeId in trees)
            {
                WalCommitLogWriter._walAppendTimes.TryGetValue(treeId, out var appendTimes);
                await _signal.InitializeMetricTreeAsync(treeId).ConfigureAwait(false);
                // Only consumers that reported inside the freshness window can be
                // eligible, so the in-memory registry copies out only those, newest
                // first, and the pass measures them after its lock is released
                // (#6166). A large tree keeps a consumer per leaf per partition on
                // every silo its leaves have lived on; copying all of them every tick
                // to find the fresh ones was the dominant cost of a large tree's silo,
                // and measuring them under the lock every cursor report takes blocked
                // the reporting leaves' threads for most of each tick.
                var scan = new DrainLagScan(appendTimes, drainLagReportedAtOrAfterTicks, observedAt.UtcTicks, lagThreshold.Ticks);
                var scanStarted = AwaitDiagnostics.Enabled ? Stopwatch.GetTimestamp() : 0L;
                int visited;
                if (_cursors is InMemoryWalCursorRegistry inMemory)
                {
                    visited = inMemory.CopyReportedSince(treeId, drainLagReportedAtOrAfterTicks, ref _drainLagBuffer);
                    for (var index = 0; index < visited; index++)
                    {
                        scan.Visit(in _drainLagBuffer[index]);
                    }

                    ReleaseDrainLagBuffer(visited);
                }
                else
                {
                    var snapshot = await _cursors.SnapshotAsync(treeId, cancellationToken).ConfigureAwait(false);
                    for (var index = 0; index < snapshot.Count; index++)
                    {
                        scan.Visit(snapshot[index]);
                    }

                    visited = snapshot.Count;
                }

                if (scanStarted != 0L)
                {
                    AwaitDiagnostics.Add(DrainLagScanVisitedCensus, visited);
                    AwaitDiagnostics.Add(DrainLagScanMicrosCensus, (long)Stopwatch.GetElapsedTime(scanStarted).TotalMicroseconds);
                }

                var lagTicks = scan.LagTicks;
                var lagging = scan.Lagging;
                var unclaimed = scan.Unclaimed;
                var incomplete = scan.Incomplete;
                var measured = scan.Measured;
                var eligible = scan.Eligible;
                var first = scan.First;
                var second = scan.Second;
                var third = scan.Third;
                if (incomplete && (!_lastUnknownDrainLagLogTimestamp.TryGetValue(treeId, out var lastUnknown)
                    || _time.GetElapsedTime(lastUnknown) >= TimeSpan.FromMinutes(10)))
                {
                    _logger.LogWarning(
                        "Offset-based drain age for tree {TreeId} has incomplete local append history or checkpoint reports. Only observed unread append ages can contribute a lower bound; unknown ages are not recorded as zero and mutation HLCs are never substituted.",
                        treeId);
                    _lastUnknownDrainLagLogTimestamp[treeId] = _time.GetTimestamp();
                }
                if (measured || !eligible)
                {
                    LatticeMetrics.MaterialiserDrainLag.Record(
                        TimeSpan.FromTicks(lagTicks).TotalMilliseconds,
                        new KeyValuePair<string, object?>(LatticeMetrics.TagTree, _signal.MetricTreeId(treeId)),
                        LatticeTenantLabel.ForTree(treeId));
                }
                if (!perTree.TryGetValue(treeId, out var acc))
                {
                    acc = RentAccumulator(treeId);
                }
                if (lagTicks > lagThreshold.Ticks)
                {
                    acc.MaterialiserDrainLagOverThreshold = true;

                    var logDue = _logger.IsEnabled(LogLevel.Warning)
                        && (!_consecutiveMaterialiserDrainLagWindows.TryGetValue(treeId, out var priorWindows)
                            || priorWindows == 0
                            || (opts.WalDrainLagHolderLogInterval is { } logInterval
                                && (!_lastDrainLagHolderLogTimestamp.TryGetValue(treeId, out var lastLogged)
                                    || _time.GetElapsedTime(lastLogged) >= logInterval)));
                    LatticeMetrics.MaterialiserLaggingConsumers.Record(
                        lagging,
                        new KeyValuePair<string, object?>(LatticeMetrics.TagTree, _signal.MetricTreeId(treeId)),
                        LatticeTenantLabel.ForTree(treeId));

                    if (logDue && first is { } minimum)
                    {
                        var observationId = Guid.NewGuid();
                        var holderCount = third.HasValue ? 3 : second.HasValue ? 2 : 1;
                        LogDrainLagHolder(treeId, lagTicks, lagging, unclaimed, minimum.Entry, observedAt, observationId, 1, holderCount);
                        if (second is { } runnerUp)
                        {
                            LogDrainLagHolder(treeId, lagTicks, lagging, unclaimed, runnerUp.Entry, observedAt, observationId, 2, holderCount);
                        }
                        if (third is { } thirdHolder)
                        {
                            LogDrainLagHolder(treeId, lagTicks, lagging, unclaimed, thirdHolder.Entry, observedAt, observationId, 3, holderCount);
                        }
                        _lastDrainLagHolderLogTimestamp[treeId] = _time.GetTimestamp();
                    }
                }
            }
        }

        // Dictionary removal during enumeration is supported; no cleanup list per tick.
        foreach (var treeId in _lastDrainLagHolderLogTimestamp.Keys)
        {
            if (!drainLagEnabled || !perTree.TryGetValue(treeId, out var acc) || !acc.MaterialiserDrainLagOverThreshold)
            {
                _lastDrainLagHolderLogTimestamp.Remove(treeId);
            }
        }

        // Reset the per-tree consecutive-window counter for every tree
        // whose flush-latency delta this tick was zero, so the
        // classifier's escalation requires CONSECUTIVE non-zero
        // windows. Iterates a snapshot of the keys so the in-loop
        // mutations are safe; the counter dictionary is bounded by the
        // tree cardinality. Skipped entirely when the flush-latency
        // input is disabled (the dictionary stays empty by
        // construction in that case because the writer-side increment
        // site is also gated).
        if (flushLatencyEnabled && _consecutiveFlushLatencyWindows.Count > 0)
        {
            // Snapshot keys to avoid mutation-during-enumeration.
            var staleKeys = default(List<string>);
            foreach (var treeId in _consecutiveFlushLatencyWindows.Keys)
            {
                if (!perTree.TryGetValue(treeId, out var acc) || acc.FlushLatencyTripDeltaInWindow == 0)
                {
                    staleKeys ??= new List<string>();
                    staleKeys.Add(treeId);
                }
            }
            if (staleKeys is not null)
            {
                foreach (var treeId in staleKeys)
                {
                    _consecutiveFlushLatencyWindows[treeId] = 0;
                }
            }
        }

        // Same stale-reset sweep for the drain-lag consecutive-window counter.
        if (drainLagEnabled && _consecutiveMaterialiserDrainLagWindows.Count > 0)
        {
            var staleKeys = default(List<string>);
            foreach (var treeId in _consecutiveMaterialiserDrainLagWindows.Keys)
            {
                if (!perTree.TryGetValue(treeId, out var acc) || !acc.MaterialiserDrainLagOverThreshold)
                {
                    staleKeys ??= new List<string>();
                    staleKeys.Add(treeId);
                }
            }
            if (staleKeys is not null)
            {
                foreach (var treeId in staleKeys)
                {
                    _consecutiveMaterialiserDrainLagWindows[treeId] = 0;
                }
            }
        }

        // Same stale-reset sweep for the durable pin-latency consecutive-window
        // counter.
        //
        // This input needs one thing the other inputs do not. Every other input
        // is derived from WAL writer activity, so a tree under any of them
        // necessarily has a tracker and therefore an accumulator on every tick,
        // and the classify loop below always re-publishes its state. Durable pin
        // pressure is not WAL writer activity: a tree can escalate purely on pin
        // latency and then, once the trips stop, have no accumulator at all - in
        // which case the classify loop would skip it and the tree would stay
        // held at Throttled indefinitely, long after the pin store recovered.
        // Renting an accumulator for exactly those trees keeps the back-off
        // self-clearing, which is the property the whole signal rests on.
        if (pinLatencyEnabled && _consecutiveMaterialiserPinLatencyWindows.Count > 0)
        {
            var staleKeys = default(List<string>);
            var orphanedKeys = default(List<string>);
            foreach (var (treeId, windows) in _consecutiveMaterialiserPinLatencyWindows)
            {
                if (!perTree.TryGetValue(treeId, out var acc))
                {
                    staleKeys ??= new List<string>();
                    staleKeys.Add(treeId);
                    if (windows > 0)
                    {
                        orphanedKeys ??= new List<string>();
                        orphanedKeys.Add(treeId);
                    }

                    continue;
                }

                if (acc.MaterialiserPinLatencyTripDeltaInWindow == 0)
                {
                    staleKeys ??= new List<string>();
                    staleKeys.Add(treeId);
                }
            }
            if (staleKeys is not null)
            {
                foreach (var treeId in staleKeys)
                {
                    _consecutiveMaterialiserPinLatencyWindows[treeId] = 0;
                }
            }
            if (orphanedKeys is not null)
            {
                foreach (var treeId in orphanedKeys)
                {
                    // Reset above, so the rented accumulator classifies Healthy
                    // unless some other input independently says otherwise.
                    RentAccumulator(treeId);
                }
            }
        }

        if (perTree.Count == 0) return;

        foreach (var acc in perTree.Values)
        {
            await _signal.InitializeMetricTreeAsync(acc.TreeId).ConfigureAwait(false);
            // Maintain the per-tree consecutive-window counter for the
            // flush-latency input. Increment on every tick whose per-
            // window flush-latency trip delta is non-zero; the stale-
            // tree reset sweep above already handled trees whose
            // delta was zero this tick (counter reset to 0) or whose
            // delta was missing entirely (no perTree entry). The
            // counter is read by Classify and gates the fourth
            // Saturated branch.
            if (flushLatencyEnabled && acc.FlushLatencyTripDeltaInWindow > 0)
            {
                var prior = _consecutiveFlushLatencyWindows.TryGetValue(acc.TreeId, out var c) ? c : 0;
                _consecutiveFlushLatencyWindows[acc.TreeId] = prior + 1;
            }
            var flushLatencyConsecutiveWindows = flushLatencyEnabled
                && _consecutiveFlushLatencyWindows.TryGetValue(acc.TreeId, out var cw)
                ? cw
                : 0;

            // Maintain the per-tree drain-lag consecutive-window counter. The
            // input is a standing LEVEL: increment on every tick whose fresh
            // observation is over the threshold; the stale-reset sweep above
            // already zeroed trees whose fresh level was at/under the threshold
            // this tick or whose observation went stale.
            if (drainLagEnabled && acc.MaterialiserDrainLagOverThreshold)
            {
                var prior = _consecutiveMaterialiserDrainLagWindows.TryGetValue(acc.TreeId, out var d) ? d : 0;
                _consecutiveMaterialiserDrainLagWindows[acc.TreeId] = prior + 1;
            }
            var drainLagConsecutiveWindows = drainLagEnabled
                && _consecutiveMaterialiserDrainLagWindows.TryGetValue(acc.TreeId, out var dw)
                ? dw
                : 0;

            // Maintain the per-tree durable pin-latency consecutive-window
            // counter, mirroring the flush-latency counter above.
            if (pinLatencyEnabled && acc.MaterialiserPinLatencyTripDeltaInWindow > 0)
            {
                var prior = _consecutiveMaterialiserPinLatencyWindows.TryGetValue(acc.TreeId, out var pl) ? pl : 0;
                _consecutiveMaterialiserPinLatencyWindows[acc.TreeId] = prior + 1;
            }
            var pinLatencyConsecutiveWindows = pinLatencyEnabled
                && _consecutiveMaterialiserPinLatencyWindows.TryGetValue(acc.TreeId, out var pw)
                ? pw
                : 0;

            var newState = Classify(
                acc,
                throttledRatio,
                dispatchThreshold,
                providerFailureThreshold,
                flushLatencyConsecutiveWindows,
                flushLatencyEnabled ? flushLatencySampleWindows : 0,
                drainLagConsecutiveWindows,
                drainLagEnabled ? drainLagSampleWindows : 0,
                pinLatencyConsecutiveWindows,
                pinLatencyEnabled ? pinLatencySampleWindows : 0,
                parkedCallersSaturate);

            var cause = AttributeCause(
                acc,
                newState,
                throttledRatio,
                dispatchThreshold,
                providerFailureThreshold,
                flushLatencyConsecutiveWindows,
                flushLatencyEnabled ? flushLatencySampleWindows : 0,
                drainLagConsecutiveWindows,
                drainLagEnabled ? drainLagSampleWindows : 0,
                pinLatencyConsecutiveWindows,
                pinLatencyEnabled ? pinLatencySampleWindows : 0);

            // Apply the recovery-window upgrade. When the current-
            // tick classification is Healthy but the tree was observed
            // Saturated within the configured recovery window, hold it
            // at Throttled instead. This defends against the bursty
            // per-partition WAL drain pattern where one partition fills
            // to cap and drains entirely within a sampler period, so
            // the per-tick max(depth_ratio) across partitions
            // oscillates ~1.0 <-> ~0.0 and the classifier would
            // otherwise flap Healthy <-> Saturated at the sampler
            // cadence with Throttled never observed as a stable
            // state.
            //
            // Bookkeeping rules:
            // - Saturated observation: refresh the per-tree timestamp
            //   so the recovery window restarts on every Saturated
            //   tick. This handles the regime where Saturated fires
            //   repeatedly across a long episode.
            // - Throttled observation: do NOT refresh the timestamp.
            //   Throttled is the pure depth-ratio signal; using it to
            //   extend the recovery window would conflate "we've been
            //   above the throttled threshold" with "we've recently
            //   been at cap", losing the distinction the regime
            //   classifies.
            // - Healthy classification + window not yet elapsed:
            //   upgrade to Throttled. The upgrade is silent (no extra
            //   bookkeeping) since it happens deterministically from
            //   the timestamp on every tick.
            // - InfiniteTimeSpan recovery window: once Saturated has
            //   been observed, every subsequent Healthy tick upgrades
            //   to Throttled forever (useful for tests, defensive).
            // - Zero recovery window: the upgrade never fires; the
            //   classifier behaves as the pre-recovery-window shape
            //   did (per-tick classification drives the regime
            //   directly).
            var throttledByRecoveryWindow = false;
            if (newState == WalSaturationState.Saturated)
            {
                _lastSaturatedTickUtc[acc.TreeId] = observedAt;
            }
            else if (newState == WalSaturationState.Healthy
                && recoveryWindow != TimeSpan.Zero
                && _lastSaturatedTickUtc.TryGetValue(acc.TreeId, out var lastSat)
                && (recoveryWindow == Timeout.InfiniteTimeSpan
                    || (observedAt - lastSat) < recoveryWindow))
            {
                newState = WalSaturationState.Throttled;
                throttledByRecoveryWindow = true;
            }

            // (#3348) Publish a per-partition verdict alongside the
            // tree-wide roll-up. Re-runs the same classifier once per
            // observed partition with that partition's own admission
            // depth and parked-caller reading substituted for the
            // tree-wide worst case, so every genuinely tree-wide cause
            // (dispatch timeouts, provider failures, flush latency,
            // drain lag, pin latency) still lands on every partition
            // while the admission-depth inputs become partition-local.
            //
            // Done BEFORE the UpdateState / `continue` below, which
            // short-circuits on an unchanged tree verdict: a partition
            // can transition while the tree-wide max does not.
            //
            // The accumulator's roll-up fields are restored afterwards
            // because the pooled instance is reused and AttributeCause
            // has already read them. The sampler is single-threaded per
            // tick, so the temporary substitution is not observable.
            if (acc.Partitions.Count > 0)
            {
                var savedRatio = acc.MaxDepthRatio;
                var savedParked = acc.HasParkedCallers;
                foreach (var (partition, ratio, parked) in acc.Partitions)
                {
                    acc.MaxDepthRatio = ratio;
                    acc.HasParkedCallers = parked;
                    var partitionState = Classify(
                        acc,
                        throttledRatio,
                        dispatchThreshold,
                        providerFailureThreshold,
                        flushLatencyConsecutiveWindows,
                        flushLatencyEnabled ? flushLatencySampleWindows : 0,
                        drainLagConsecutiveWindows,
                        drainLagEnabled ? drainLagSampleWindows : 0,
                        pinLatencyConsecutiveWindows,
                        pinLatencyEnabled ? pinLatencySampleWindows : 0,
                        parkedCallersSaturate);

                    // A partition never reads healthier than a tree the
                    // *recovery window* is holding at Throttled: that
                    // hysteresis exists to stop the regime flapping at
                    // the sampler cadence, and it is a genuinely
                    // tree-wide cause, so it belongs on every partition.
                    //
                    // It is deliberately NOT applied when the tree reads
                    // Throttled because `Classify` said so, because the
                    // only input that can do that is `acc.MaxDepthRatio`
                    // - the max across partitions - which is precisely
                    // the #3348 coupling. Flooring on it would hand every
                    // idle partition the busiest partition's verdict and
                    // re-create the defect one layer down.
                    //
                    // The distinction is load-bearing rather than
                    // cosmetic: Throttled is not free. PaceOnThrottleAsync
                    // charges WalThrottledAdmissionPace per append on the
                    // strength of this verdict, so a floor applied to the
                    // depth-driven case taxes every append to every idle
                    // partition because one partition is busy. An earlier
                    // revision justified the unconditional floor as "a
                    // pure back-off that does not engage the admission
                    // gate's refusal" - true, but refusal is not the only
                    // cost, and the pacing cost is the one that scales
                    // with fan-out.
                    if (throttledByRecoveryWindow
                        && partitionState == WalSaturationState.Healthy)
                    {
                        partitionState = WalSaturationState.Throttled;
                    }

                    _signal.UpdatePartitionState(acc.TreeId, partition, partitionState, recoveryReleaseBatch);
                }
                acc.MaxDepthRatio = savedRatio;
                acc.HasParkedCallers = savedParked;
            }

            var previousState = _signal.UpdateState(acc.TreeId, newState, recoveryReleaseBatch);
            if (previousState == newState) continue;

            // Record the transition counter with the appropriate
            // attribution tags. The state tag value is lowercased to
            // match the WalSaturationSignal gauge's spelling.
            var newStateTag = WalSaturationSignal.StateTagValue(newState);
            var previousStateTag = WalSaturationSignal.StateTagValue(previousState);
            var tags = new List<KeyValuePair<string, object?>>(capacity: 7)
            {
                new(LatticeMetrics.TagTree, _signal.MetricTreeId(acc.TreeId)),
                LatticeTenantLabel.ForTree(acc.TreeId),
                new(LatticeMetrics.TagWalSaturationState, newStateTag),
                new(LatticeMetrics.TagWalSaturationPreviousState, previousStateTag),
                new(LatticeMetrics.TagWalSaturationCause, CauseTagValue(cause)),
            };
            if (acc.AttributedPartition is int p)
            {
                tags.Add(new(LatticeMetrics.TagPartition, p));
            }
            if (acc.AttributedShard is int s)
            {
                tags.Add(new(LatticeMetrics.TagShard, s));
            }
            LatticeMetrics.WalSaturationTransitions.Add(1, tags.ToArray());

            if (_dispatcher.HasObservers)
            {
                var change = new WalSaturationStateChange
                {
                    TreeId = acc.TreeId,
                    PreviousState = previousState,
                    NewState = newState,
                    AttributedPartition = acc.AttributedPartition,
                    AttributedShard = acc.AttributedShard,
                    ObservedAt = observedAt,
                    Cause = cause,
                };
                await _dispatcher.PublishAsync(change, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Classifies a tree's per-tick accumulator into the three-state
    /// <see cref="WalSaturationState"/> regime. Saturated wins over
    /// Throttled which wins over Healthy. Saturated is triggered by
    /// any of four independent acute signals (in the order they are
    /// evaluated, but the choice is symmetric):
    /// dispatch-timeout-rate, provider-failure-rate, sustained
    /// flush-latency, or admission semaphore at-cap with parked
    /// callers. The provider-failure-rate trigger is disabled when
    /// <paramref name="providerFailureThreshold"/> is zero (the
    /// documented sentinel); the flush-latency trigger is disabled
    /// when <paramref name="flushLatencySampleWindows"/> is zero (the
    /// internal sentinel used when
    /// <see cref="LatticeOptions.WalSaturationFlushLatencyThreshold"/>
    /// is <c>null</c>).
    /// <para>
    /// The drain-lag input is deliberately NOT a Saturated trigger. A
    /// materialiser falling behind the WAL head is a sustained-pressure
    /// condition the system should ride out by slowing producers, not an
    /// acute storage fault the admission gate should fast-fail. It therefore
    /// drives <see cref="WalSaturationState.Throttled"/> (a pure back-off),
    /// so it never engages the writer admission gate's
    /// <c>LatticeSaturatedException</c> path. The drain-lag trigger is
    /// disabled when <paramref name="drainLagSampleWindows"/> is zero (the
    /// internal sentinel used when
    /// <see cref="LatticeOptions.WalSaturationMaterialiserLagThreshold"/> is
    /// <c>null</c>).
    /// </para>
    /// <para>
    /// The durable pin-latency input is likewise NOT a Saturated trigger, for a
    /// sharper version of the same reason. A stalled materialiser-pin store
    /// stops the WAL retention floor advancing, so the WAL grows - but the
    /// system is still perfectly able to accept writes. Escalating to Saturated
    /// would engage the admission gate's <c>LatticeSaturatedException</c>
    /// fast-fail and convert a retention-floor maintenance problem into
    /// user-visible write failures, making the very incident it detects worse.
    /// It therefore drives <see cref="WalSaturationState.Throttled"/>, which
    /// slows producers and gives the pin store room to drain. The trigger is
    /// disabled when <paramref name="pinLatencySampleWindows"/> is zero (the
    /// internal sentinel used when
    /// <see cref="LatticeOptions.WalSaturationMaterialiserPinLatencyThreshold"/>
    /// is <c>null</c>).
    /// </para>
    /// <para>
    /// (#3348) The admission-semaphore-at-cap input is an acute trigger only
    /// when <paramref name="parkedCallersSaturate"/> is <see langword="true"/>
    /// (<see cref="LatticeOptions.WalSaturationAcuteOnly"/> disabled). When the
    /// option is enabled (the default) it is cleared, and a partition at its cap falls through to the depth-ratio
    /// test below and reads Throttled: the semaphore already applies that
    /// back-pressure itself, so treating ordinary pipelining at the cap as a
    /// fault only closes the admission gate on healthy traffic.
    /// </para>
    /// </summary>
    private static WalSaturationState Classify(
        TreeAccumulator acc,
        double throttledRatio,
        int dispatchThreshold,
        int providerFailureThreshold,
        int flushLatencyConsecutiveWindows,
        int flushLatencySampleWindows,
        int drainLagConsecutiveWindows,
        int drainLagSampleWindows,
        int pinLatencyConsecutiveWindows,
        int pinLatencySampleWindows,
        bool parkedCallersSaturate = true)
    {
        // Saturated wins: dispatch-timeout threshold crossed OR
        // provider-failure threshold crossed (when enabled) OR
        // flush-latency consecutive-window threshold crossed (when
        // enabled) OR semaphore at cap with parked callers.
        if (acc.DispatchTimeoutDeltaInWindow >= dispatchThreshold
            || (providerFailureThreshold > 0 && acc.ProviderFailureDeltaInWindow >= providerFailureThreshold)
            || (flushLatencySampleWindows > 0 && flushLatencyConsecutiveWindows >= flushLatencySampleWindows)
            || (parkedCallersSaturate && acc.HasParkedCallers))
        {
            return WalSaturationState.Saturated;
        }
        // Throttled: depth ratio at-or-above the throttled threshold OR a
        // sustained drain-lag consecutive-window run OR a sustained durable
        // pin-latency run (each when enabled). All three are back-off signals,
        // not faults, so they stop here rather than escalating.
        if (acc.MaxDepthRatio >= throttledRatio
            || (drainLagSampleWindows > 0 && drainLagConsecutiveWindows >= drainLagSampleWindows)
            || (pinLatencySampleWindows > 0 && pinLatencyConsecutiveWindows >= pinLatencySampleWindows))
        {
            return WalSaturationState.Throttled;
        }
        return WalSaturationState.Healthy;
    }

    /// <summary>
    /// Names the single input a classification is attributed to, evaluated in
    /// the same order <see cref="Classify"/> tests them so the attribution can
    /// never disagree with the state it accompanies. Returns
    /// <see cref="WalSaturationCause.None"/> for
    /// <see cref="WalSaturationState.Healthy"/>, and for a
    /// <see cref="WalSaturationState.Throttled"/> reached only by the
    /// recovery-window upgrade (which has no fresh input behind it).
    /// </summary>
    private static WalSaturationCause AttributeCause(
        TreeAccumulator acc,
        WalSaturationState state,
        double throttledRatio,
        int dispatchThreshold,
        int providerFailureThreshold,
        int flushLatencyConsecutiveWindows,
        int flushLatencySampleWindows,
        int drainLagConsecutiveWindows,
        int drainLagSampleWindows,
        int pinLatencyConsecutiveWindows,
        int pinLatencySampleWindows)
    {
        if (state == WalSaturationState.Saturated)
        {
            if (acc.DispatchTimeoutDeltaInWindow >= dispatchThreshold)
            {
                return WalSaturationCause.DispatchTimeouts;
            }
            if (providerFailureThreshold > 0 && acc.ProviderFailureDeltaInWindow >= providerFailureThreshold)
            {
                return WalSaturationCause.ProviderFailures;
            }
            if (flushLatencySampleWindows > 0 && flushLatencyConsecutiveWindows >= flushLatencySampleWindows)
            {
                return WalSaturationCause.FlushLatency;
            }
            return WalSaturationCause.AdmissionDepth;
        }

        if (state == WalSaturationState.Throttled)
        {
            if (acc.MaxDepthRatio >= throttledRatio)
            {
                return WalSaturationCause.AdmissionDepth;
            }
            if (drainLagSampleWindows > 0 && drainLagConsecutiveWindows >= drainLagSampleWindows)
            {
                return WalSaturationCause.MaterialiserDrainLag;
            }
            if (pinLatencySampleWindows > 0 && pinLatencyConsecutiveWindows >= pinLatencySampleWindows)
            {
                return WalSaturationCause.MaterialiserPinLatency;
            }
        }

        return WalSaturationCause.None;
    }

    /// <summary>
    /// Lowercased metric-tag spelling of a cause, matching the convention
    /// <see cref="WalSaturationSignal.StateTagValue"/> uses for states.
    /// </summary>
    internal static string CauseTagValue(WalSaturationCause cause) => cause switch
    {
        WalSaturationCause.DispatchTimeouts => "dispatch_timeouts",
        WalSaturationCause.ProviderFailures => "provider_failures",
        WalSaturationCause.FlushLatency => "flush_latency",
        WalSaturationCause.AdmissionDepth => "admission_depth",
        WalSaturationCause.MaterialiserDrainLag => "materialiser_drain_lag",
        WalSaturationCause.MaterialiserPinLatency => "materialiser_pin_latency",
        _ => "none",
    };

    private sealed class TreeAccumulator
    {
        public string TreeId = string.Empty;
        public double MaxDepthRatio;
        public bool HasParkedCallers;
        public long DispatchTimeoutDeltaInWindow;
        public long ProviderFailureDeltaInWindow;
        public long FlushLatencyTripDeltaInWindow;
        public bool MaterialiserDrainLagOverThreshold;
        public long MaterialiserPinLatencyTripDeltaInWindow;
        public int? AttributedPartition;
        public int? AttributedShard;

        // (#3348) Per-partition admission readings for this tick, kept
        // alongside the MaxDepthRatio roll-up above so the sampler can
        // publish a per-partition verdict without a second walk of the
        // tracker map. The list is reused across ticks with the pooled
        // accumulator.
        public readonly List<(int Partition, double Ratio, bool Parked)> Partitions = new();

        // Zeroes every field so a pooled instance carries no state from the
        // tick it was last used on. Must clear ALL fields - a missed field
        // would leak a prior tree's reading into the next tick's classification.
        public void Reset(string treeId)
        {
            TreeId = treeId;
            MaxDepthRatio = 0.0;
            HasParkedCallers = false;
            DispatchTimeoutDeltaInWindow = 0;
            ProviderFailureDeltaInWindow = 0;
            FlushLatencyTripDeltaInWindow = 0;
            MaterialiserDrainLagOverThreshold = false;
            MaterialiserPinLatencyTripDeltaInWindow = 0;
            AttributedPartition = null;
            AttributedShard = null;
            Partitions.Clear();
        }
    }

    /// <summary>
    /// Drops the references the last pass copied into <see cref="_drainLagBuffer"/>, so the
    /// checkpoint maps they hold are not kept alive between ticks, and cuts a buffer a burst
    /// grew back once a pass uses under a quarter of it.
    /// </summary>
    private void ReleaseDrainLagBuffer(int used)
    {
        Array.Clear(_drainLagBuffer, 0, used);
        if (_drainLagBuffer.Length > DrainLagBufferRetainedLength && used < _drainLagBuffer.Length / 4)
        {
            _drainLagBuffer = new WalCursorSnapshot[Math.Max(DrainLagBufferRetainedLength, used * 2)];
        }
    }

    /// <summary>
    /// One tree's drain-lag pass over its eligible consumers, accumulated in place over the
    /// consumers the registry copied out (#6166). The verdict is
    /// the one the pass computed over a snapshot before: the oldest unread append any eligible
    /// consumer owes, how many owe one past the threshold, the three that owe the most, and
    /// whether any history needed to measure it was missing.
    /// </summary>
    private struct DrainLagScan(
        ConcurrentDictionary<int, WalAppendTimeline>? appendTimes,
        long reportedAtOrAfterTicks,
        long observedAtTicks,
        long lagThresholdTicks)
    {
        public long LagTicks;
        public int Lagging;
        public int Unclaimed;
        public bool Incomplete;
        public bool Measured;
        public bool Eligible;
        public (WalCursorSnapshot Entry, long Lag)? First;
        public (WalCursorSnapshot Entry, long Lag)? Second;
        public (WalCursorSnapshot Entry, long Lag)? Third;

        public void Visit(in WalCursorSnapshot entry)
        {
            if (!WalDrainLagEligibility.IsEligible(entry, reportedAtOrAfterTicks))
                return;
            Eligible = true;
            if (entry.CheckpointOffsets is not { Count: > 0 } offsets)
            {
                // An empty map is a withdrawn claim (ClearCheckpointAsync, #5981):
                // a resident leaf the live advance moved. Only a null map - a
                // legacy HLC-only consumer - is unknown history.
                if (entry.CheckpointOffsets is null)
                {
                    Incomplete = true;
                }
                else
                {
                    Unclaimed++;
                }

                return;
            }

            long? age = null;
            var claims = false;
            if (offsets is ImmutableDictionary<int, long> registryOffsets)
            {
                // The registry's own map type: enumerated without boxing an enumerator.
                foreach (var offset in registryOffsets)
                {
                    AddPartitionAge(offset.Key, offset.Value, ref age, ref claims);
                }
            }
            else
            {
                foreach (var offset in offsets)
                {
                    AddPartitionAge(offset.Key, offset.Value, ref age, ref claims);
                }
            }

            // Unclaimed counts consumers, as lagging does: one with no claim at
            // any partition, like one that withdrew its claim above.
            if (!claims)
            {
                Unclaimed++;
                return;
            }

            if (age is not { } consumerLag)
                return;
            Measured = true;
            LagTicks = Math.Max(LagTicks, consumerLag);
            if (consumerLag > lagThresholdTicks)
                Lagging++;
            if (First is null || consumerLag > First.Value.Lag)
            {
                Third = Second;
                Second = First;
                First = (entry, consumerLag);
            }
            else if (Second is null || consumerLag > Second.Value.Lag)
            {
                Third = Second;
                Second = (entry, consumerLag);
            }
            else if (Third is null || consumerLag > Third.Value.Lag)
            {
                Third = (entry, consumerLag);
            }
        }

        private void AddPartitionAge(int partition, long checkpoint, ref long? age, ref bool claims)
        {
            // A negative checkpoint is "no claim": a leaf born with no
            // checkpoint at the partition (its donor had no replay
            // frontier there, #5757/#5769) or one that has applied nothing
            // yet. It is its own case - neither lag from the partition's
            // first append, which would count every freshly built leaf
            // (#5969), nor incomplete history, which would warn on every
            // fresh resize.
            if (checkpoint < 0)
            {
                return;
            }

            claims = true;
            if (appendTimes is null || !appendTimes.TryGetValue(partition, out var timeline))
            {
                Incomplete = true;
                return;
            }

            var partitionAge = timeline.GetLagTicks(checkpoint, observedAtTicks, out var missingHistory);
            Incomplete |= missingHistory;
            if (partitionAge is { } knownAge)
                age = Math.Max(age ?? 0, knownAge);
        }
    }
}
