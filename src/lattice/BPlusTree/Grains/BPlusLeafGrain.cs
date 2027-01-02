using System.Buffers;
using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Leaf node grain implementation. Stores key -> <see cref="Orleans.Lattice.Primitives.LwwValue{T}"/> entries
/// in a sorted dictionary. Splits when the entry count exceeds the leaf-sizing
/// pin in the tree registry.
/// </summary>
internal sealed partial class BPlusLeafGrain(
    IGrainContext context,
    [PersistentState(TopologySeedPersist.LeafStateName, LatticeOptions.StorageProviderName)] IPersistentState<LeafNodeState> state,
    IGrainFactory grainFactory,
    LatticeOptionsResolver optionsResolver,
    MutationObserverDispatcher mutationObservers,
    ILatticeOriginClusterIdResolver originClusterIdResolver) : IBPlusLeafGrain, ILeafProjection, IGrainBase
{
    IGrainContext IGrainBase.GrainContext => context;

    /// <summary>
    /// When this activation was constructed, for the benchmark census (#6166): the span to
    /// <see cref="IGrainBase.OnActivateAsync"/> is Orleans' own activation work - the leaf's
    /// state load and lifecycle - before any of the leaf's. 0 when the diagnostic is off.
    /// </summary>
    private readonly long _constructedAt = AwaitDiagnostics.StartedAt();

    /// <summary>
    /// The origin a row rebuilt from a WAL record stores (issue #5524): the
    /// record's own-write stamp becomes <see langword="null"/>, as a live own
    /// write stores it, and a peer's id is kept. Resolved under the logical
    /// tree, as <c>WalCommitLogWriter</c> stamped it.
    /// </summary>
    private string? RowOrigin(string? recordOrigin) =>
        string.IsNullOrEmpty(recordOrigin)
            ? null
            : LatticeRowOrigin.FromRecord(recordOrigin, originClusterIdResolver.Resolve(MetricTreeId));

    /// <summary>The tree's own resolved origin, for a snapshot fold this leaf builds.</summary>
    private string LocalOrigin => originClusterIdResolver.Resolve(MetricTreeId);

#if LATTICE_DIAG
    /// <summary>
    /// Cached cluster id of the silo hosting this leaf activation, used to
    /// disambiguate Site A vs Site B emissions in the shared file-based
    /// <see cref="DiagSink"/> log. Resolved lazily because <c>state.State.TreeId</c>
    /// is null until activation completes; the resolver is keyed by tree id
    /// only because the replication package's per-tree options map may carry
    /// distinct cluster ids per tree (the common case is a single host-wide id).
    /// </summary>
    private string? _diagSiloTag;

    private string DiagSiloTag => _diagSiloTag
        ??= (originClusterIdResolver.Resolve(state.State.TreeId ?? string.Empty) is { Length: > 0 } id ? id : "(local)");
#endif

    /// <summary>
    /// Synchronously flushes any pending projection-checkpoint advance
    /// to durable storage on graceful deactivation so a clean shutdown
    /// does not lose an unflushed checkpoint that the materialiser has
    /// already issued. Crash deactivations bypass this hook by design -
    /// the persisted offset bounds replay cost in that case.
    /// <para>
    /// Also records the once-per-deactivation checkpoint observation
    /// (<see cref="LatticeMetrics.LeafDeactivationCheckpointDelta"/>, issue
    /// #2280). Because crash teardowns bypass this hook, and because Orleans
    /// does not run it at all when <c>OnActivateAsync</c> throws, that
    /// observation is a LOWER BOUND and is documented as one on the
    /// instrument itself.
    /// </para>
    /// </summary>
    async Task IGrainBase.OnDeactivateAsync(DeactivationReason reason, CancellationToken cancellationToken)
    {
        // First, before anything is awaited: Orleans stops waiting for this hook when its time
        // is up, and the leaf can then open on another silo while the work below goes on here. A
        // cache on this silo that still found a revision would take its old picture for the
        // newest. The entry goes with the activation, so the registry stays bounded by the live
        // leaves, and its last value goes into the ticket source, so the next activation here
        // seeds strictly above it. While there is no entry, a cache falls back to its TTL gate;
        // the next activation publishes again in OnActivateAsync (issue #2151).
        RemoveLeafRevision();

        // Sampled BEFORE any flush below so the pair brackets exactly the work
        // this hook performs (issue #2280). Read from the per-partition state
        // array rather than resolved options so the observation adds no await
        // and no new failure mode to the teardown path.
        var checkpointAtEntry = SumPersistedCheckpointsAcrossPartitions();
        if (AwaitDiagnostics.Enabled)
        {
            // #6166: why leaves deactivate, so warm activations under a read load can be
            // told apart from first touches.
            AwaitDiagnostics.Count(string.Concat("leaf.deactivate.", reason.ReasonCode.ToString()));
            if (IsOwingReportedBoundCatchUp())
            {
                // The owed catch-up is held only in memory: the next activation pays it.
                AwaitDiagnostics.Count(string.Concat("leaf.deactivate.owing-catch-up.", reason.ReasonCode.ToString()));
            }

            // #6917: whether this activation ends with a coverage-lag drive the estate
            // load gate deferred, so a benchmark can join it to the next activation's replay.
            AwaitDiagnostics.Event(
                "leaf.deactivate",
                context.GrainId,
                string.Create(
                    System.Globalization.CultureInfo.InvariantCulture,
                    $"tree={state.State.TreeId ?? "-"} reason={reason.ReasonCode} shedDeferrals={_diagShedDeferralsThisActivation} owedDeferredDrive={(_coverageLagDriveDeferredSince is null ? 0 : 1)} owingCatchUp={(IsOwingReportedBoundCatchUp() ? 1 : 0)} lastShedArm={_diagLastShedArm ?? "-"}"));
        }

        // Stop the coverage-lag bound before any teardown work. The
        // deactivation capture below supersedes it for this activation, and a
        // tick landing mid-teardown would race the final capture for the
        // in-flight latch. Disposal is unconditional and needs no null check.
        var coverageLagTimer = System.Threading.Interlocked.Exchange(ref _coverageLagTimer, null);
        coverageLagTimer?.Dispose();
        System.Threading.Interlocked.Exchange(ref _interleavedTimerDrive, null)?.Dispose();
        _divisionPlace?.Dispose();

        // Issue #3643: the frontier_pin barrier may elide only against a pin
        // acknowledged IN THIS deactivation, so any record left from an earlier
        // one (there is none in practice; an activation deactivates once) is
        // discarded before the teardown persist's tail can write a fresh one.
        ResetDeactivationPinAcknowledgement();

        // Each barrier below is contained INDEPENDENTLY (issue #3366). They
        // previously shared a single try with a single anonymous bare catch
        // that had no logger, ordered most-fragile-first, so a fault in an
        // early barrier silently cancelled every later one: a checkpoint-flush
        // failure also skipped the snapshot capture AND the durable frontier
        // pin, and the whole teardown emitted nothing whatsoever. That made
        // three materially different failures - an early barrier throwing, the
        // capture's uninstrumented early return, and this hook never running -
        // render as byte-identical silence, while each demands a different
        // remedy. Per-barrier containment preserves the original ordering and
        // the original "a storage failure on shutdown must never block
        // deactivation" guarantee, and additionally makes each fault
        // attributable rather than merely survivable.
        //
        // The metric is deliberately NOT zero-primed: a tree that never faults
        // exports no series, so a reader must not read absence as a proven
        // zero. What it buys is the converse - a NON-zero reading names the
        // barrier, which is what no signal previously did.
        //
        // Every barrier is also TIMED (issue #3628). The failure counter says
        // which barrier did not complete, but nothing said which one a drain
        // spends its time in, so a per-activation drain cost that rose about
        // 4x could not be decomposed. The tags are resolved once here, while
        // the activation is still valid, so a barrier that tears the
        // activation down cannot cost the measurement of its own duration.
        var durationTreeTag = TryResolveDeactivationBarrierTag(LeafTreeTag, LatticeMetrics.TagTree);
        var durationTenantTag = TryResolveDeactivationBarrierTag(
            LeafTenantTag, LatticeTenantLabel.ForTree(null).Key);

        async Task RunBarrierAsync(
            KeyValuePair<string, object?> barrier,
            Func<CancellationToken, Task> barrierAction)
        {
            var barrierStartedAt = Stopwatch.GetTimestamp();
            try
            {
                await barrierAction(cancellationToken);
            }
            catch (Exception ex)
            {
                try
                {
                    // Tags are resolved defensively and INDIVIDUALLY, before
                    // the Add. Both helpers read grain state, which throws
                    // "Attempt to access an invalid activation" once the
                    // activation has been invalidated - and a deactivation hook
                    // is precisely where that is reachable. Resolving them as
                    // arguments to Add meant a throwing tag lookup suppressed
                    // the measurement entirely via the outer guard below, so
                    // the barrier failure this catch exists to report was
                    // itself reported as nothing. Telemetry must never decide
                    // whether a fault is observable (the #2312 rule, applied to
                    // this path).
                    var treeTag = TryResolveDeactivationBarrierTag(LeafTreeTag, LatticeMetrics.TagTree);
                    var tenantTag = TryResolveDeactivationBarrierTag(
                        LeafTenantTag, LatticeTenantLabel.ForTree(null).Key);

                    LatticeMetrics.LeafDeactivationBarrierFailures.Add(
                        1,
                        treeTag,
                        barrier,
                        tenantTag);

                    ResolveLogger()?.LogWarning(
                        ex,
                        "Graceful-deactivation barrier '{Barrier}' faulted for leaf '{LeafId}' of tree "
                        + "'{TreeId}'. The barriers ordered after it STILL RUN (issue #3366); before that "
                        + "fix a fault here silently cancelled every remaining durability barrier and "
                        + "emitted no signal of any kind.",
                        barrier.Value,
                        context.GrainId.ToString(),
                        treeTag.Value);
                }
                catch (Exception)
                {
                    // Observability must never fail a deactivation.
                }
            }
            finally
            {
                RecordDeactivationBarrierDuration(barrier, barrierStartedAt, durationTreeTag, durationTenantTag);
            }
        }

        try
        {
            // Whether a coalesced digest publish is pending, read HERE because
            // this is where the digest_publish barrier used to evaluate it
            // before the reorder below (issue #3393): the teardown persist marks
            // the digest dirty itself, so a later read cannot tell a pending
            // coalesced publish from the persist's own delta.
            var coalescedDigestPendingAtEntry = HasPendingCoalescedDigestPublish;

            // Durability work runs FIRST (issue #3393). The upward digest
            // publish used to lead this hook, and it is the slow step: in the
            // recorded drain it consumed the deactivation deadline, so by the
            // time the durable barriers below ran the activation had already
            // been torn down and every one of them faulted with "Attempt to
            // access an invalid activation" - the final checkpoint's pin never
            // landed. The order is now: persist the checkpoint and publish its
            // pin, capture the snapshot, republish the pin, and only then
            // publish the digest, which is staleness-tolerant by design.
            //
            // The final persist's own pin is published from INSIDE this barrier,
            // by the teardown persist's tail (see
            // FlushPendingCheckpointOnDeactivateAsync), so it no longer depends
            // on the trailing frontier-pin barrier surviving to run. The tail
            // publishes before its snapshot recheck and republishes after it
            // when a capture landed (issue #3599), so a recheck that overruns
            // cannot cost the pin and a capture it lands is reflected in the
            // pin rather than left at the pre-capture coverage.
            await RunBarrierAsync(
                LatticeMetrics.DeactivationBarrierCheckpointFlush,
                async ct => await FlushPendingCheckpointOnDeactivateAsync(ct));

            // Liveness barrier (issue #1537): before the durable pin flush,
            // capture a snapshot for any checkpointed-but-uncovered partition
            // so a short-lived bursty activation that never reached the
            // periodic snapshot cadence still leaves durable coverage behind.
            // Without this the leaf's Zero block pin (the safe side of #1535's
            // coverage gate) would retain the shared WAL forever. Ordered
            // before the frontier-pin barrier so the pin resolves to the
            // now-covered frontier and the WAL GC can trim the prefix;
            // best-effort, so a capture failure simply leaves the block pin in
            // place (retained, never trimmed ahead of coverage). Skips, rather
            // than faults, once the deadline has torn the activation down.
            await RunBarrierAsync(
                LatticeMetrics.DeactivationBarrierSnapshotCapture,
                async ct => await TryCaptureSnapshotOnDeactivateAsync(ct));

            // Retention barrier: AWAIT a durable write of this leaf's
            // coverage-gated checkpoint frontier into the cluster-wide pin
            // store so a leaf can never go dormant on a graceful shutdown and
            // then have the shared WAL trimmed past its durable checkpoint
            // across a restart (the "fall off the log" wedge). It runs even when
            // the teardown persist's tail already published (issue #3393):
            // the capture above can raise coverage, and so the pin, after that
            // publish, and the pin store's monotonic-max merge makes the repeat
            // idempotent. It is also the only publisher for a deactivation with
            // no pending advance, where nothing is persisted and no tail runs.
            // It resolves the pin exactly as before and then ELIDES the pin-store
            // call when every partition's resolved pin is dominated, on both
            // axes, by what the tail's publishes in THIS deactivation had
            // acknowledged (issue #3643): the merge would have been a no-op.
            // Skips, rather than faults, once the deadline has torn the
            // activation down; the tail's publish already stands by then.
            await RunBarrierAsync(
                LatticeMetrics.DeactivationBarrierFrontierPin,
                async ct => await FlushDurableMaterialiserFrontierOnDeactivateAsync(ct));

            if (_deactivationInlineDigestDeferred)
            {
                // The teardown persist's inline upward digest publish, deferred
                // behind the durability barriers above (issue #3393). Attributed
                // to the checkpoint-flush tail exactly as it was when it ran
                // inside the tail, so LeafCheckpointFlushTailFailures keeps its
                // meaning. It supersedes the coalesced drain below: both publish
                // the same dirty digest, and a slow parent must not be hit twice
                // inside one deadline. When a coalesced publish was pending at
                // entry this publish IS its drain, and is recorded as the
                // deactivation_flush it was before the reorder. Timed under the
                // digest_publish barrier (issue #3628): it is the same upward
                // publish that barrier runs, merely driven from the tail.
                var deferredDigestStartedAt = Stopwatch.GetTimestamp();
                try
                {
                    await PublishDeferredDeactivationDigestAsync(coalescedDigestPendingAtEntry, cancellationToken);
                }
                finally
                {
                    RecordDeactivationBarrierDuration(
                        LatticeMetrics.DeactivationBarrierDigestPublish,
                        deferredDigestStartedAt,
                        durationTreeTag,
                        durationTenantTag);
                }
            }
            else if (_digestCoalescingWindowMs > 0)
            {
                // c2-xxviii: drain any pending coalesced digest publish so a
                // graceful shutdown does not leave the parent's digest table
                // observing a stale snapshot. Crash deactivations bypass this
                // hook by design; the digest is staleness-tolerant and the next
                // mutation on reactivation will republish. Gated on the
                // coalescing window being active because the synchronous-publish
                // path (window=0) already publishes inline on every mutation -
                // running the drain in that case can re-publish a post-publish
                // state that races with materialiser-driven projection rebuilds
                // and changes the parent's observed hash. Note the DEFAULT window
                // is LatticeOptions.DefaultDigestCoalescingWindowMs (5), not 0,
                // so this arm is enabled unless a host opts out. Ordered LAST
                // (issue #3393): it is the slow, staleness-tolerant step.
                await RunBarrierAsync(
                    LatticeMetrics.DeactivationBarrierDigestPublish,
                    async ct => await FlushPendingDigestPublishAsync(ct));
            }
        }
        finally
        {
            // Once per deactivation, before the teardown bookkeeping below, so
            // a throw from either of those cannot suppress the observation.
            RecordDeactivationCheckpointDelta(reason, checkpointAtEntry);

            DisposeProjectionHasher();

            // Return this activation's bytes to the per-silo resident working
            // set (issue #2767). In the finally, beside the other teardown
            // bookkeeping, so a storage failure in the try above cannot leak a
            // registration: a leaked registration is permanent, consumes budget
            // no live leaf is using, and drives the silo to shed leaves that are
            // actually in use.
            ReleaseResidentFootprint();

            // Cancel any replay still in flight behind the gate (issue #2871).
            // The replay now outlives the activation hook, so nothing else would
            // stop it: without this it would carry on hydrating the cache of an
            // activation that is being torn down, holding a per-silo replay
            // permit the live leaves are queued for. In the finally with the rest
            // of the teardown bookkeeping, for the same reason as the footprint
            // release above - a storage failure in the try must not leak it.
            CancelReplayBarrier();
        }
    }

    /// <summary>
    /// Set by the teardown persist's tail
    /// (<see cref="CompleteDeactivationCheckpointFlushTailAsync"/>) when it
    /// defers its inline upward digest publish behind the durability barriers,
    /// and consumed by <c>OnDeactivateAsync</c>, which then publishes it last
    /// (issue #3393). Only ever set on the deactivation path.
    /// </summary>
    private bool _deactivationInlineDigestDeferred;

    /// <summary>
    /// Records that a graceful-deactivation barrier SKIPPED because the
    /// activation had already been torn down by the deactivation deadline
    /// (issue #3393), and never throws.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The skip is counted on
    /// <see cref="LatticeMetrics.LeafDeactivationBarrierFailures"/> under the
    /// barrier's EXISTING <c>reason</c> value, exactly as a fault of that
    /// barrier is counted, so the instrument's tag set and value set are
    /// unchanged: <c>reason</c> already names the barrier, and a barrier that
    /// could not do its work did not do its work whether it threw or declined.
    /// What differs is the log line, which says the activation was already torn
    /// down rather than reporting an unexplained fault.
    /// </para>
    /// <para>
    /// Tags are resolved defensively and individually, for the reason the
    /// barrier fault path gives: the very condition being reported makes a
    /// grain-state read throw "Attempt to access an invalid activation".
    /// </para>
    /// </remarks>
    /// <param name="barrier">The barrier's existing reason tag.</param>
    /// <param name="fault">
    /// The invalid-activation fault the barrier caught, or <see langword="null"/>
    /// when it skipped on the cancelled token before reading any state.
    /// </param>
    private void RecordDeactivationBarrierSkip(KeyValuePair<string, object?> barrier, Exception? fault)
    {
        try
        {
            var treeTag = TryResolveDeactivationBarrierTag(LeafTreeTag, LatticeMetrics.TagTree);
            var tenantTag = TryResolveDeactivationBarrierTag(
                LeafTenantTag, LatticeTenantLabel.ForTree(null).Key);

            LatticeMetrics.LeafDeactivationBarrierFailures.Add(1, treeTag, barrier, tenantTag);

            ResolveLogger()?.LogWarning(
                fault,
                "Graceful-deactivation barrier '{Barrier}' skipped for leaf '{LeafId}' of tree '{TreeId}': "
                + "the deactivation deadline had already expired and the activation was already torn down. "
                + "The pin published by this activation's last persist stands (the teardown persist publishes "
                + "its own pin first, issue #3393); a pin that lags only retains more WAL.",
                barrier.Value,
                context.GrainId.ToString(),
                treeTag.Value);
        }
        catch (Exception)
        {
            // Observability must never fail a deactivation.
        }
    }

    /// <summary>
    /// Counts one <c>frontier_pin</c> barrier whose pin-store call was elided
    /// because the pin it resolved was already acknowledged in this
    /// deactivation (issue #3643), and never throws.
    /// </summary>
    /// <remarks>
    /// Tags are resolved defensively and individually, for the reason
    /// <see cref="RecordDeactivationBarrierSkip"/> gives. The barrier's duration
    /// is still recorded by the barrier runner, so an elided barrier contributes
    /// its (short) sample to <see cref="LatticeMetrics.LeafDeactivationBarrierDuration"/>.
    /// </remarks>
    private void RecordDeactivationBarrierElision()
    {
        try
        {
            var treeTag = TryResolveDeactivationBarrierTag(LeafTreeTag, LatticeMetrics.TagTree);
            var tenantTag = TryResolveDeactivationBarrierTag(
                LeafTenantTag, LatticeTenantLabel.ForTree(null).Key);

            LatticeMetrics.LeafDeactivationBarrierElided.Add(
                1, treeTag, LatticeMetrics.DeactivationBarrierFrontierPin, tenantTag);
        }
        catch (Exception)
        {
            // Observability must never fail a deactivation.
        }
    }

    /// <summary>
    /// Records how long one graceful-deactivation barrier took, and never
    /// throws (issue #3628).
    /// </summary>
    /// <remarks>
    /// Recorded for every outcome - completed, faulted or skipped - because
    /// the question the instrument answers is where a drain spends its time,
    /// and a barrier that faulted after consuming the deadline spent it just
    /// the same.
    /// </remarks>
    private static void RecordDeactivationBarrierDuration(
        KeyValuePair<string, object?> barrier,
        long startedAtTimestamp,
        KeyValuePair<string, object?> treeTag,
        KeyValuePair<string, object?> tenantTag)
    {
        try
        {
            LatticeMetrics.LeafDeactivationBarrierDuration.Record(
                Stopwatch.GetElapsedTime(startedAtTimestamp).TotalMilliseconds,
                treeTag,
                barrier,
                tenantTag);
        }
        catch (Exception)
        {
            // Observability must never fail a deactivation.
        }
    }

    /// <summary>
    /// Resolves one deactivation-barrier tag without letting the lookup itself
    /// suppress the measurement it is meant to label. The empty value is what
    /// these instruments already record for a leaf whose tree is unregistered,
    /// so it adds no new tag value and no new cardinality.
    /// </summary>
    private static KeyValuePair<string, object?> TryResolveDeactivationBarrierTag(
        Func<KeyValuePair<string, object?>> resolve,
        string fallbackKey)
    {
        try
        {
            return resolve();
        }
        catch (InvalidOperationException)
        {
            return new KeyValuePair<string, object?>(fallbackKey, string.Empty);
        }
    }

    private static readonly Dictionary<string, LwwValue<byte[]>> EmptyEntries = new();

    /// <summary>
    /// Sums this leaf's <b>persisted</b> per-partition projection checkpoints,
    /// clamping the <c>-1</c> "nothing applied yet" sentinel to zero so the
    /// total is a monotone, non-negative quantity that can be differenced
    /// across the deactivation hook. Partition count comes from the persisted
    /// per-partition array (falling back to the legacy single-partition shape),
    /// so this stays synchronous and cannot fail.
    /// <para>
    /// It reads the <b>persisted</b> mark deliberately, not
    /// <c>GetCurrentCheckpointForPartition</c>. That accessor returns
    /// <c>max(persisted, pending)</c>, so an offset advanced in memory but not
    /// yet flushed is already included on entry to the hook - which is exactly
    /// the state a leaf with unflushed progress is in when it starts
    /// deactivating. Differencing it would report zero for every deactivation
    /// at every rate of occurrence, making the instrument a structural zero
    /// rather than a weak measurement. The durable mark is also the quantity
    /// the field evidence in issue #2280 is stated in.
    /// </para>
    /// </summary>
    private long SumPersistedCheckpointsAcrossPartitions()
    {
        var partitioned = state.State.ProjectionCheckpointOffsetsByPartition;
        var partitionCount = partitioned is { Length: > 0 } ? partitioned.Length : 1;

        long total = 0;
        for (var partition = 0; partition < partitionCount; partition++)
        {
            var checkpoint = GetPersistedCheckpointForPartition(partition);
            if (checkpoint > 0)
                total += checkpoint;
        }

        return total;
    }

    /// <summary>
    /// Records the once-per-deactivation checkpoint observation for issue
    /// #2280: how many projection-checkpoint offsets this activation banked
    /// while tearing down, tagged by tree, deactivation reason and activation
    /// temperature. Per-leaf detail goes to the accompanying debug log line -
    /// never to a tag, because the leaf population is unbounded.
    /// <para>
    /// Never throws. It runs first in the hook's <c>finally</c>, so a fault
    /// here would otherwise suppress the projection-hasher disposal and the
    /// revision-cookie removal that follow it.
    /// </para>
    /// </summary>
    private void RecordDeactivationCheckpointDelta(DeactivationReason reason, long checkpointAtEntry)
    {
        try
        {
            if (state.State.TreeId is not { Length: > 0 } treeId)
                return;

            var checkpointAtExit = SumPersistedCheckpointsAcrossPartitions();
            var delta = checkpointAtExit - checkpointAtEntry;
            if (delta < 0)
                delta = 0;

            var temperature = _activationWasCold
                ? LatticeMetrics.ActivationTemperatureCold
                : LatticeMetrics.ActivationTemperatureWarm;

            LatticeMetrics.LeafDeactivationCheckpointDelta.Record(
                delta,
                new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                new KeyValuePair<string, object?>(LatticeMetrics.TagDeactivationReason, reason.ReasonCode.ToString()),
                temperature,
                LatticeTenantLabel.ForTree(treeId));

            var logger = ResolveLogger();
            if (logger is null || !logger.IsEnabled(LogLevel.Debug))
                return;

            // Debug rather than Information: this fires once per leaf
            // deactivation and the live-leaf population is unbounded, so a
            // reactivation storm would otherwise flood the log with exactly
            // the lines an operator is least able to read.
            logger.LogDebug(
                "Leaf {GrainId} (tree '{TreeId}') deactivating: reason {Reason}, {Temperature} activation, "
                + "checkpoint total {CheckpointAtEntry} -> {CheckpointAtExit} (banked {Delta}), "
                + "{EntriesApplied} entries applied through the projection seam this activation. "
                + "A ZERO delta on a COLD activation is expected and is not by itself a fault: a cold replay "
                + "restarts from the -1 sentinel and the checkpoint is strictly monotonic, so nothing can be "
                + "banked until the applied offset passes the mark this activation started above. Progress "
                + "below that mark is not discarded, it is unrepresentable - read EntriesApplied to tell a "
                + "leaf that did no work from one that did a great deal below its existing mark. This line, "
                + "and the metric beside it, are a LOWER BOUND on deactivations: crash teardowns bypass this "
                + "hook by design, and an activation that THREW never reaches it at all (that population is "
                + "counted by the leaf activation-failure counter instead).",
                context.GrainId,
                treeId,
                reason.ReasonCode,
                _activationWasCold ? "cold" : "warm",
                checkpointAtEntry,
                checkpointAtExit,
                delta,
                _replayEntriesAppliedThisActivation);
        }
        catch
        {
            // Observation must never break deactivation, and must never
            // suppress the teardown steps sequenced after it.
        }
    }

    /// <summary>
    /// Process-wide singleton returned by <see cref="GetDeltaSinceAsync"/>
    /// on the cache-up-to-date fast path (caller's version dominates the
    /// leaf's, no pending split). Sharing the singleton elides three
    /// per-read allocations on the steady-state read path through
    /// <see cref="LeafCacheGrain.RefreshAsync"/>:
    /// <list type="bullet">
    ///   <item>The <see cref="StateDelta"/> record itself (~24 B).</item>
    ///   <item>The <see cref="VersionVector"/> wrapper (~24 B).</item>
    ///   <item>The wrapper's <c>Dictionary&lt;string, HybridLogicalClock&gt;</c>
    ///   (~80 B once the leaf has any writes).</item>
    /// </list>
    /// Safe to share because the only production callers of
    /// <see cref="GetDeltaSinceAsync"/> consume <c>delta.Version</c>
    /// exclusively through the pure static
    /// <see cref="VersionVector.Merge(VersionVector, VersionVector)"/>
    /// (see <see cref="LeafCacheGrain.RefreshAsync"/>) - no caller mutates
    /// the returned vector. The singleton's empty version is also
    /// correctness-equivalent on this branch: the dominate-or-equals
    /// precondition guarantees the caller already saw everything the leaf
    /// has, so merging an empty vector into the caller's vector is a no-op
    /// in observable state. The pre-allocated <see cref="EmptyDeltaTask"/>
    /// elides the <c>Task.FromResult</c> wrapper as well, leaving the
    /// fast-path return as a single static-field load.
    /// </summary>
    private static readonly StateDelta EmptyDelta = new()
    {
        Entries = EmptyEntries,
        Version = new VersionVector(),
        SplitKey = null,
        MovedAwaySlots = null,
        MovedAwayVsc = null,
    };

    private static readonly Task<StateDelta> EmptyDeltaTask = Task.FromResult(EmptyDelta);

    /// <summary>
    /// Cached <see cref="IGrainContext.GrainId"/> rendered as a <see cref="string"/>.
    /// The grain id is immutable for the lifetime of an activation, so this field
    /// is populated lazily on first <see cref="ReplicaId"/> access and reused for
    /// every subsequent read. Eliminates the per-call <see cref="object.ToString"/>
    /// allocation that the previous getter shape paid on every CRUD operation
    /// (8 hot-path call sites: 6 <see cref="VersionVector.Tick(string)"/> calls
    /// across <c>CommitSetAsync</c> / <c>CommitDeleteAsync</c> / <c>MergeAsync</c>
    /// / saga commit + 2 caller-clock reads inside <c>GetDeltaSinceAsync</c>).
    /// </summary>
    private string? _replicaId;

    private string ReplicaId => _replicaId ??= context.GrainId.ToString();
    private ResolvedLatticeOptions? _options;
    private ValueTask<ResolvedLatticeOptions> GetOptionsAsync() =>
        _options is not null
            ? new ValueTask<ResolvedLatticeOptions>(_options)
            : ResolveOptionsSlowAsync();

    private async ValueTask<ResolvedLatticeOptions> ResolveOptionsSlowAsync()
    {
        _options = await optionsResolver.ResolveAsync(state.State.TreeId ?? string.Empty);
        _maintainProjectionDigest = _options.MaintainProjectionDigest;
        // c2-xxviii: cache the coalescing window so the synchronous
        // PublishDigestUpwardAsync hot path can decide whether to
        // schedule the one-shot timer or fall through to inline
        // publish without re-resolving options. The resolver forces
        // the window to 0 when MaintainProjectionDigest is false (no
        // value in coalescing publishes that never happen).
        _digestCoalescingWindowMs = _maintainProjectionDigest
            ? _options.DigestCoalescingWindowMs
            : 0;
        return _options;
    }

    /// <summary>
    /// Cached projection-digest maintenance flag. Mirrors
    /// <see cref="LatticeOptions.MaintainProjectionDigest"/> from the
    /// activation-resolved <see cref="_options"/> so the synchronous
    /// digest funnels (<c>StoreEntry</c>, <c>RemoveEntry</c>,
    /// <c>PublishDigestUpwardAsync</c>) can elide their work without
    /// re-resolving options on every mutation. Defaults to <c>true</c>
    /// to preserve maintenance for unit-test code paths that instantiate
    /// the grain directly and never drive
    /// <see cref="ResolveOptionsSlowAsync"/>; production activations
    /// overwrite this from the resolver before the first mutation lands.
    /// </summary>
    private bool _maintainProjectionDigest = LatticeOptions.DefaultMaintainProjectionDigest;

    /// <summary>
    /// Advances the leaf's local <see cref="HybridLogicalClock"/> for a
    /// commit and returns the value to persist on the freshly-constructed
    /// <see cref="Orleans.Lattice.Primitives.LwwValue{T}"/>. When
    /// <see cref="LatticeHlcOverrideContext.Current"/> is <see langword="null"/>
    /// (the foreground-caller default), the local clock advances via
    /// <see cref="HybridLogicalClock.Tick"/>, for a prepare always to a new tick of the wall clock, and the same value is
    /// returned. When an override is present (the cross-cluster atomic
    /// apply path), the local clock advances via
    /// <see cref="HybridLogicalClock.Merge"/> so subsequent foreground
    /// ticks remain strictly greater than the override (preserving local
    /// monotonicity), but the <em>override</em> is returned verbatim so
    /// the persisted <see cref="Orleans.Lattice.Primitives.LwwValue{T}.Timestamp"/> matches the
    /// authoring cluster's HLC bit-identically - preserving the
    /// receiver-side LWW resolution invariant.
    /// </summary>
    private HybridLogicalClock AdvanceClockOrOverride()
    {
        var ovr = LatticeHlcOverrideContext.Current;
        if (ovr is { } sourceHlc)
        {
            state.State.Clock = HybridLogicalClock.Merge(state.State.Clock, sourceHlc);
            return sourceHlc;
        }

        var stamp = HybridLogicalClock.Tick(state.State.Clock);
        // A change of an older batch that ends later goes just above its own prepare and the row (StampOfChange), and has to stay below this prepare. While the
        // clock is ahead of the wall clock, stamps would differ in the counter only and leave no room for that. So a prepare begins the next tick then.
        if (LatticePreparedContext.Current && stamp.WallClockTicks == state.State.Clock.WallClockTicks)
            stamp = new() { WallClockTicks = stamp.WallClockTicks + 1 };
        state.State.Clock = stamp;
        return stamp;
    }

    /// <inheritdoc />
    public async Task<HybridLogicalClock> GetClockAsync()
    {
        await AwaitReplayBarrierAsync();
        return state.State.Clock;
    }

    /// <inheritdoc />
    public async Task<LeafClockPage> GetClockAndNextSiblingAsync()
    {
        await AwaitReplayBarrierAsync();
        // A range delete ends its search for the highest clock at the leaf whose range holds its end (issue #7087).
        await CompareEndWithNextLeafAsync();
        return new LeafClockPage { Clock = state.State.Clock, NextSibling = state.State.NextSibling, KeyRange = CurrentKeyRange() };
    }

    public async Task<byte[]?> GetAsync(string key)
    {
        await AwaitReplayBarrierAsync(refuseOnceWaitSpent: true);

        EnsureInternalOrigin(LatticeOperation.Read);
        // Moved-away seal: a slot recorded on this leaf as having
        // migrated to a sibling shard is invisible to every read
        // path, including the LeafCacheGrain pending-key delegation
        // that bypasses the shard front door. See IsKeyMovedAway for the rationale.
        if (IsKeyMovedAway(key))
        {
#if LATTICE_DIAG
            DiagSink.Write($"[DIAG read1-moved-away] gid={context.GrainId} key={key}");
#endif
            return null;
        }

        // Strict atomic-visibility: a key with a pending-tx entry
        // dials back through the per-tree TxRegistry - the
        // registry-recorded saga outcome is the single tree-wide
        // linearization point, so readers never observe a partial
        // commit / abort across leaves. The fast path (no pending
        // entry on this leaf) avoids the RPC entirely.
        if (TryFindPendingForKey(key, out var txid, out var pendingValue))
        {
            return await GetWithPendingAsync(key, txid, pendingValue);
        }

        var nowTicks = DateTimeOffset.UtcNow.Ticks;
        var found = Cache.TryGetRow(key, out var lww);
        if (found && !lww.IsTombstone && !lww.IsExpired(nowTicks))
        {
            // Migration-window shadow guard. A migrated entry on this
            // destination leaf carries the source's pre-saga snapshot
            // (IsMigrated=true). If the split coordinator installed a
            // shadow marker naming a saga that committed at the
            // registry but whose backstop terminal has not yet reached
            // this leaf, serving the migrated value here would split
            // observation against any sibling leaf whose backstop has
            // already landed. The slow path consults the registry and
            // raises StaleShardRoutingException for the Committed-no-
            // backstop case so the LatticeGrain deadline-bounded retry
            // loop re-fans under a fresh snapshot.
            if (TryGetMarkersAgainst(key, found, lww, out var sagas))
            {
                return await GetWithShadowedMigratedAsync(key, lww.Value, lww.Timestamp, sagas);
            }
#if LATTICE_DIAG
            // DIAG: single-key read-return path.
            DiagSink.Write($"[DIAG read1] gid={context.GrainId} key={key} valRound={DiagDecodeRound(lww.Value)} " +
                $"hlc={lww.Timestamp} isMig={lww.IsMigrated} origin={lww.OriginClusterId ?? "(local)"}");
#endif
            return lww.Value;
        }

#if LATTICE_DIAG
        // DIAG: single-key returning null.
        DiagSink.Write($"[DIAG read1-null] gid={context.GrainId} key={key}");
#endif
        if (!found && TryResolveMovedReadTarget(key, out _))
            return await GetMovedAsync(key);

        await ThrowIfCommittedValueIsMissingAsync(key, found, lww);
        return null;
    }

    /// <summary>
    /// Slow-path completion of <see cref="GetAsync"/> when the key
    /// would surface a migrated entry but carries a destination-side
    /// shadow marker. Resolves every shadowing saga through the
    /// registry and either passes the migrated value through
    /// (InFlight / Aborted, or a decided-or-indeterminate saga whose
    /// backstop terminal has already landed here) or raises
    /// <see cref="StaleShardRoutingException"/> with a sentinel
    /// <c>(-1, -1, -1)</c> tuple so the caller's deadline-bounded
    /// retry loop re-fans under a fresh snapshot.
    /// </summary>
    private async Task<byte[]?> GetWithShadowedMigratedAsync(string key, byte[]? migratedValue, HybridLogicalClock rowStamp, HashSet<Guid> sagas)
    {
        if (await IsShadowedReadSafeAsync(key, rowStamp, sagas))
        {
#if LATTICE_DIAG
            DiagSink.Write($"[DIAG read1-shadow-pass] gid={context.GrainId} key={key} valRound={DiagDecodeRound(migratedValue)}");
#endif
            return migratedValue;
        }
#if LATTICE_DIAG
        DiagSink.Write($"[DIAG read1-shadow-stale] gid={context.GrainId} key={key} sagas=[{string.Join(',', sagas)}]");
#endif
        throw new StaleShardRoutingException(-1, -1, -1);
    }

    private async Task<byte[]?> GetWithPendingAsync(string key, Guid txid, LwwValue<byte[]> pendingValue)
    {
        // More than one saga may have prepared this key; resolve against the one
        // that decides it (AtomicVisibilityGate.SelectDecidingPrepare).
        (txid, pendingValue, var status) = await DecidePendingForReadAsync(key, txid, pendingValue);
        var nowTicks = DateTimeOffset.UtcNow.Ticks;
        // Single-key visibility decision, delegated to the shared, dependency-free
        // AtomicVisibilityGate so the production read path and the Coyote
        // atomic-visibility model execute one identical rule (see #1585). The
        // orphan guard (IsRecentlyTerminal) and the strict-isolation fall-through
        // are encoded in the gate; the historical rationale lives on
        // AtomicVisibilityGate / PendingReadOutcome.
        switch (AtomicVisibilityGate.ResolveKey(status, IsRecentlyTerminal(txid), pendingValue.IsTombstone || pendingValue.IsExpired(nowTicks)))
        {
            case PendingReadOutcome.SurfacePrepared:
                return (await AsCommittedAsync(key, txid, pendingValue)).Value;
            case PendingReadOutcome.Hidden:
                return null;
            default:
                // FallThroughToPreSaga: InFlight, Aborted, or an already-terminal
                // orphan bucket - surface the pre-saga value from Entries. The bucket
                // stays here when a division moves the row, so the row may be elsewhere.
                if (!Cache.TryGetRow(key, out var lww))
                    return await GetMovedAsync(key);
                return !lww.IsTombstone && !lww.IsExpired(nowTicks) ? lww.Value : null;
        }
    }

    public async Task<VersionedValue> GetWithVersionAsync(string key)
    {
        await AwaitReplayBarrierAsync(refuseOnceWaitSpent: true);

        EnsureInternalOrigin(LatticeOperation.Read);
        // Moved-away seal. See GetAsync for the rationale.
        if (IsKeyMovedAway(key))
        {
            return new VersionedValue();
        }

        if (TryFindPendingForKey(key, out var txid, out var pendingValue))
        {
            return await GetWithVersionWithPendingAsync(key, txid, pendingValue);
        }

        var canStamp = CanStampOptimisticRead(key);
        var nowTicks = DateTimeOffset.UtcNow.Ticks;
        var found = Cache.TryGetRow(key, out var lww);
        if (found && !lww.IsTombstone && !lww.IsExpired(nowTicks))
        {
            // Shadowed migrated values need the serial read's registry check.
            if (TryGetMarkersAgainst(key, found, lww, out _))
            {
                canStamp = false;
                await ThrowIfCommittedValueIsMissingAsync(key, found, lww);
            }

            return new VersionedValue
            {
                Value = lww.Value,
                Version = lww.Timestamp,
                ExpiresAtTicks = lww.ExpiresAtTicks,
                MergeMode = Cache.GetMergeMode(key),
                LeafRoutingEpoch = canStamp ? _leafRoutingEpoch : default,
                LeafRoutingGeneration = canStamp ? _leafRoutingGeneration : 0,
            };
        }

        if (!found && await GetMovedWithVersionAsync(key) is { } moved)
        {
            return moved;
        }

        if (TryGetShadowedSagas(key, out _))
        {
            canStamp = false;
            await ThrowIfCommittedValueIsMissingAsync(key, found, lww);
        }

        return new VersionedValue
        {
            LeafRoutingEpoch = canStamp ? _leafRoutingEpoch : default,
            LeafRoutingGeneration = canStamp ? _leafRoutingGeneration : 0,
        };
    }

    private async Task<VersionedValue> GetWithVersionWithPendingAsync(string key, Guid txid, LwwValue<byte[]> pendingValue)
    {
        // More than one saga may have prepared this key; resolve against the one
        // that decides it (AtomicVisibilityGate.SelectDecidingPrepare).
        (txid, pendingValue, var status) = await DecidePendingForReadAsync(key, txid, pendingValue);
        var nowTicks = DateTimeOffset.UtcNow.Ticks;
        // Shared atomic-visibility gate (see GetWithPendingAsync / #1585).
        switch (AtomicVisibilityGate.ResolveKey(status, IsRecentlyTerminal(txid), pendingValue.IsTombstone || pendingValue.IsExpired(nowTicks)))
        {
            case PendingReadOutcome.SurfacePrepared:
                pendingValue = await AsCommittedAsync(key, txid, pendingValue);
                return new VersionedValue
                {
                    Value = pendingValue.Value,
                    Version = pendingValue.Timestamp,
                    ExpiresAtTicks = pendingValue.ExpiresAtTicks,
                    MergeMode = Cache.GetMergeMode(key),
                };
            case PendingReadOutcome.Hidden:
                return new VersionedValue();
            default:
                // FallThroughToPreSaga: InFlight, Aborted, or already-terminal orphan.
                if (!Cache.TryGetRow(key, out var lww))
                    return await GetMovedWithVersionAsync(key) ?? new VersionedValue();
                if (!lww.IsTombstone && !lww.IsExpired(nowTicks))
                    return new VersionedValue
                    {
                        Value = lww.Value,
                        Version = lww.Timestamp,
                        ExpiresAtTicks = lww.ExpiresAtTicks,
                        MergeMode = Cache.GetMergeMode(key),
                    };
                return new VersionedValue();
        }
    }

    public async Task<bool> ExistsAsync(string key)
    {
        await AwaitReplayBarrierAsync(refuseOnceWaitSpent: true);

        EnsureInternalOrigin(LatticeOperation.Read);
        // Moved-away seal. See GetAsync for the rationale.
        if (IsKeyMovedAway(key))
        {
            return false;
        }

        if (TryFindPendingForKey(key, out var txid, out var pendingValue))
        {
            return await ExistsWithPendingAsync(key, txid, pendingValue);
        }

        var nowTicks = DateTimeOffset.UtcNow.Ticks;
        var found = Cache.TryGetRow(key, out var lww);
        if (!found && TryResolveMovedReadTarget(key, out _))
            return await ExistsMovedAsync(key);

        var exists = found && !lww.IsTombstone && !lww.IsExpired(nowTicks);
        if (!exists || lww.IsMigrated)
            await ThrowIfCommittedValueIsMissingAsync(key, found, lww);
        return exists;
    }

    private async Task<bool> ExistsWithPendingAsync(string key, Guid txid, LwwValue<byte[]> pendingValue)
    {
        // More than one saga may have prepared this key; resolve against the one
        // that decides it (AtomicVisibilityGate.SelectDecidingPrepare).
        (txid, pendingValue, var status) = await DecidePendingForReadAsync(key, txid, pendingValue);
        var nowTicks = DateTimeOffset.UtcNow.Ticks;
        // Shared atomic-visibility gate (see GetWithPendingAsync / #1585).
        switch (AtomicVisibilityGate.ResolveKey(status, IsRecentlyTerminal(txid), pendingValue.IsTombstone || pendingValue.IsExpired(nowTicks)))
        {
            case PendingReadOutcome.SurfacePrepared:
                return true;
            case PendingReadOutcome.Hidden:
                return false;
            default:
                // FallThroughToPreSaga: InFlight, Aborted, or already-terminal orphan.
                return Cache.TryGetRow(key, out var lww)
                    ? !lww.IsTombstone && !lww.IsExpired(nowTicks)
                    : await ExistsMovedAsync(key);
        }
    }

    public Task<GetOrSetResult> GetOrSetAsync(string key, byte[] value) =>
        GetOrSetCoreAsync(key, value, WalRoutingStamp.Unstamped);

    /// <inheritdoc />
    public Task<GetOrSetResult> GetOrSetStampedAsync(string key, byte[] value, WalRoutingStamp routing) =>
        GetOrSetCoreAsync(key, value, StampedRouting(routing));

    private async Task<GetOrSetResult> GetOrSetCoreAsync(string key, byte[] value, WalRoutingStamp routing)
    {
        await AwaitReplayBarrierForWriteAsync();

        EnsureInternalOrigin(LatticeOperation.Write);
        // A row that is here and that no batch touches is the answer, also during a division.
        if (TryReadUntouchedByBatch(key, out var here) && here is { } existing)
        {
            return new GetOrSetResult { ExistingValue = existing.Value };
        }

        await ReadOwedBeforeDecidingAsync();

        // The leaf that commits the write must be the one that finds the key absent
        // (issue #6951): a division can have moved the row, and a plain set forwarded to
        // where it went would overwrite an acknowledged value.
        var (seen, recovered, decider) = await DecideConditionalWriteAsync(key);
        if (decider is { } target)
        {
            var decided = await ForwardGetOrSetAsync(target, key, value, routing);
            return decided with { Split = SplitResult.Combine(recovered, SplitResult.Forward(decided.Split)) };
        }

        if (seen is { } found)
        {
            return new GetOrSetResult { ExistingValue = found.Value, Split = recovered };
        }

        // Key is absent, tombstoned or expired - delegate to the write path and wrap the result.
        return await GetOrSetWriteAsync(key, value, recovered, routing);
    }

    private async Task<GetOrSetResult> GetOrSetWriteAsync(string key, byte[] value, SplitResult? recovered, WalRoutingStamp routing)
    {
        await AwaitReplayBarrierAsync();
        var splitResult = await SetCoreAsync(key, value, 0L, routing, isConditional: true);
        return new GetOrSetResult { Split = WithRecovered(recovered, splitResult) };
    }

    public Task<CasResult> SetIfVersionAsync(string key, byte[] value, HybridLogicalClock expectedVersion) =>
        SetIfVersionCoreAsync(key, value, expectedVersion, WalRoutingStamp.Unstamped);

    /// <inheritdoc />
    public Task<CasResult> SetIfVersionStampedAsync(string key, byte[] value, HybridLogicalClock expectedVersion, WalRoutingStamp routing) =>
        SetIfVersionCoreAsync(key, value, expectedVersion, StampedRouting(routing));

    private async Task<CasResult> SetIfVersionCoreAsync(string key, byte[] value, HybridLogicalClock expectedVersion, WalRoutingStamp routing)
    {
        await AwaitReplayBarrierForWriteAsync();

        EnsureInternalOrigin(LatticeOperation.Write);
        await ReadOwedBeforeDecidingAsync();

        // As GetOrSetCoreAsync: the leaf that commits is the one that checks the version
        // (issue #6951).
        var (seen, recovered, decider) = await DecideConditionalWriteAsync(key);
        if (decider is { } target)
        {
            var decided = await ForwardSetIfVersionAsync(target, key, value, expectedVersion, routing);
            return decided with { Split = SplitResult.Combine(recovered, SplitResult.Forward(decided.Split)) };
        }

        var current = seen?.Timestamp ?? HybridLogicalClock.Zero;
        if (current != expectedVersion)
        {
            return new CasResult { Success = false, CurrentVersion = current, Split = recovered };
        }

        // Version matches - delegate to the async write path.
        return await SetIfVersionWriteAsync(key, value, recovered, routing);
    }

    private async Task<CasResult> SetIfVersionWriteAsync(string key, byte[] value, SplitResult? recovered, WalRoutingStamp routing)
    {
        await AwaitReplayBarrierAsync();
        var splitResult = await SetCoreAsync(key, value, 0L, routing, isConditional: true);
        // After SetAsync, the entry has a new timestamp.
        var newVersion = Cache.TryGetRow(key, out var committed) ? committed.Timestamp : default;
        return new CasResult
        {
            Success = true,
            CurrentVersion = newVersion,
            Split = WithRecovered(recovered, splitResult)
        };
    }

    public async Task<Dictionary<string, byte[]>> GetManyAsync(List<string> keys)
    {

        await AwaitReplayBarrierAsync(refuseOnceWaitSpent: true);

        EnsureInternalOrigin(LatticeOperation.Read);
        var nowTicks = DateTimeOffset.UtcNow.Ticks;
        var predicate = LatticePredicateContext.Current;
        // Fast-path eligibility is a property of the predicate tree alone, so it
        // is loop-invariant across every row this call folds. Resolve it once
        // here rather than let each row re-walk the whole tree to rediscover it.
        var predicateFastPath = predicate is not null && LatticePredicateEvaluator.IsFastPathEligible(predicate.Value);
        var (outcomes, pendingKeys) = await SnapshotPendingForReadAsync();
        // Resolve every key of this fan-out against a single registry view, so a
        // registry InFlight->Committed transition cannot fall mid-scan and split
        // the observation across keys (see #1584 / TxRegistrySnapshot).
        // ResolveReadOutcome reads that view through TxDecisionView, and fails
        // closed when the fan-out has no view at all (issue #3641).
        var result = new Dictionary<string, byte[]>(keys.Count);
        Dictionary<GrainId, List<string>>? moved = null;
        foreach (var key in keys)
        {
            // Moved-away seal. See GetAsync for the rationale.
            // Hot path: leaves with no moved slots short-circuit on a
            // single nullable read inside IsKeyMovedAway.
            if (IsKeyMovedAway(key))
            {
#if LATTICE_DIAG
                DiagSink.Write($"[DIAG read-moved-away] gid={context.GrainId} key={key}");
#endif
                continue;
            }

            if (pendingKeys.TryGetValue(key, out var pending))
            {
                var status = ResolveReadOutcome(outcomes, pending.txid, pendingKeys.Count);
                ThrowIfOutcomeIsUnknown(key, pending.txid, status);
                var visibility = AtomicVisibilityGate.ResolveKey(status, IsRecentlyTerminal(pending.txid), pending.value.IsTombstone || pending.value.IsExpired(nowTicks));
                if (visibility != PendingReadOutcome.FallThroughToPreSaga)
                    await ThrowIfOtherValueIsMissingAsync(key, pending.txid, pending.value, isShown: true);
                switch (visibility)
                {
                    case PendingReadOutcome.SurfacePrepared:
                        if (predicate is null || LatticePredicateEvaluator.Matches(pending.value.Value, predicate.Value, predicateFastPath))
                            result[key] = pending.value.Value!;
#if LATTICE_DIAG
                        // DIAG: pending-bucket-committed read path.
                        DiagSink.Write($"[DIAG read-pending-committed] silo={DiagSiloTag} gid={context.GrainId} key={key} tx={pending.txid} valRound={DiagDecodeRound(pending.value.Value)} hlc={pending.value.Timestamp}");
#endif
                        continue;
                    case PendingReadOutcome.Hidden:
#if LATTICE_DIAG
                        DiagSink.Write($"[DIAG read-pending-hidden] silo={DiagSiloTag} gid={context.GrainId} key={key} tx={pending.txid} status={status}");
#endif
                        continue;
                }
#if LATTICE_DIAG
                // DIAG: pending-bucket-fallthrough (InFlight, Aborted, or already-terminal'd).
                DiagSink.Write($"[DIAG read-pending-fallthrough] silo={DiagSiloTag} gid={context.GrainId} key={key} tx={pending.txid} status={status} alreadyTerminal={(_recentlyTerminal is not null && _recentlyTerminal.Contains(pending.txid))}");
#endif
                // InFlight, Aborted, or orphan-pending (committed bucket whose
                // saga terminal has already landed on this leaf) - fall through
                // to Entries. See GetWithPendingAsync for the orphan-pending
                // rationale: a late-arriving shadow-forward of a prepare can
                // bucket a saga whose terminal has already drained into Entries,
                // and surfacing the orphan would shadow the authoritative
                // Entries value (or a strictly-later saga's value).
            }

            if (!Cache.TryGetRow(key, out var lww))
            {
                if (TryResolveMovedReadTarget(key, out var movedTo))
                {
                    moved ??= [];
                    if (!moved.TryGetValue(movedTo, out var movedKeys))
                        moved[movedTo] = movedKeys = [];
                    movedKeys.Add(key);
                }
                else
                {
                    await ThrowIfCommittedValueIsMissingAsync(key, found: false, lww);
                }

                continue;
            }

            if (lww.IsTombstone || lww.IsExpired(nowTicks))
            {
                await ThrowIfCommittedValueIsMissingAsync(key, found: true, lww);
            }
            else
            {
                // Migration-window shadow guard. See GetAsync for the
                // full rationale: when the surfacing entry is a
                // destination-side migration (IsMigrated=true) and
                // the split coordinator installed a shadow marker
                // naming a saga that is not known to be undecided,
                // and whose backstop terminal has not landed here,
                // as the owner of this key, raise
                // StaleShardRoutingException so the LatticeGrain retry loop re-fans under a fresh
                // snapshot. Cheap on the steady-state path: a single
                // null check plus a dictionary miss when no marker
                // is installed.
                if (TryGetMarkersAgainst(key, found: true, lww, out var shadowSagas))
                {
                    if (!await IsShadowedReadSafeAsync(key, lww.Timestamp, shadowSagas))
                    {
#if LATTICE_DIAG
                        DiagSink.Write($"[DIAG read-shadow-stale] silo={DiagSiloTag} gid={context.GrainId} key={key} sagas=[{string.Join(',', shadowSagas)}]");
#endif
                        throw new StaleShardRoutingException(-1, -1, -1);
                    }
                }
                if (predicate is not null && !LatticePredicateEvaluator.Matches(lww.Value, predicate.Value, predicateFastPath))
                    continue;
                result[key] = lww.Value!;
#if LATTICE_DIAG
                // DIAG: read-return path - capture what each leaf returns per key.
                DiagSink.Write($"[DIAG read] silo={DiagSiloTag} gid={context.GrainId} key={key} valRound={DiagDecodeRound(lww.Value)} " +
                    $"hlc={lww.Timestamp} isMig={lww.IsMigrated} origin={lww.OriginClusterId ?? "(local)"}");
#endif
            }
        }

        if (moved is not null)
        {
            foreach (var (movedTo, movedKeys) in moved)
            {
                // The predicate travels with the call, as it reached this one.
                foreach (var (key, value) in await grainFactory.GetGrain<IBPlusLeafGrain>(movedTo).GetManyAsync(movedKeys))
                    result[key] = value;
            }
        }

        return result;
    }

    public async Task<SplitResult?> SetAsync(string key, byte[] value)
    {
        await AwaitReplayBarrierForWriteAsync();
        return await SetCoreAsync(key, value, 0L, WalRoutingStamp.Unstamped);
    }

    /// <inheritdoc />
    public async Task<SplitResult?> SetAsync(string key, byte[] value, long expiresAtTicks)
    {
        await AwaitReplayBarrierForWriteAsync();
        return await SetCoreAsync(key, value, expiresAtTicks, WalRoutingStamp.Unstamped);
    }

    /// <inheritdoc />
    public async Task<SplitResult?> SetStampedAsync(string key, byte[] value, long expiresAtTicks, WalRoutingStamp routing)
    {
        await AwaitReplayBarrierForWriteAsync();
        return await SetCoreAsync(key, value, expiresAtTicks, StampedRouting(routing));
    }

    public async Task<LwwEntry?> GetRawEntryAsync(string key)
    {
        await AwaitReplayBarrierAsync();

        EnsureInternalOrigin(LatticeOperation.Read);
        if (LatticeMirroredRowContext.IsActive)
            await ApplyDecidedBatchesBeforeCopyAsync(one => one == key);
        else
            await KnowWhichBatchesAreOverAsync();
        if (Cache.TryGetRow(key, out var lww))
            return SayingItself(new LwwEntry(key, lww, Cache.GetMergeMode(key)) { DeletedUpTo = DeletedUpTo(key, lww), OpenChanges = OpenChangesToName(key), OpenReplacements = OpenReplacementsToName(key) });

        // A write's shadow forward and resize mirror read their row back through here and
        // skip a missing one, so a moved row must be found, not reported absent.
        return TryResolveMovedReadTarget(key, out var movedTo)
            ? await grainFactory.GetGrain<IBPlusLeafGrain>(movedTo).GetRawEntryAsync(key)
            : null;
    }

    /// <inheritdoc />
    public async Task<List<LwwEntry?>> GetRawEntriesAsync(List<string> keys)
    {
        await AwaitReplayBarrierAsync(refuseOnceWaitSpent: true);

        EnsureInternalOrigin(LatticeOperation.Read);
        // Its callers decide by these rows: a batch whether its condition holds, and a shard root
        // whether a batch's value has been replaced.
        await ReadOwedBeforeDecidingAsync();
        // Pure in-memory dictionary lookup loop; no I/O, no allocation
        // beyond the result list itself. The Orleans grain-call boundary
        // wraps this in a single async state machine even though the
        // method body is synchronous, so the cost per batch is one
        // Task allocation regardless of key count - which is exactly
        // the win the saga's PrepareAsync capture loop targets.
        var cache = Cache;
        var result = new List<LwwEntry?>(keys.Count);
        Dictionary<GrainId, List<int>>? moved = null;
        // The end of a batch that changes counters, sets or maps. A change that is not open any more under a delete or plain value was removed by it.
        var isForChanges = LatticeTerminalChangeContext.Current is { Count: > 0 };
        foreach (var key in keys)
        {
            if (cache.TryGetRow(key, out var lww))
            {
                var row = new LwwEntry(key, lww, cache.GetMergeMode(key)) { DeletedUpTo = lww.IsTombstone ? null : ReplacedUnder(key) };
                result.Add(isForChanges && (lww.IsTombstone || !IsCrdtRow(key)) ? row with { OpenChanges = OpenChangesToName(key) } : row);
                continue;
            }

            NoteMovedRawRead(key, result.Count, ref moved);
            result.Add(null);
        }

        if (moved is not null)
        {
            await FillMovedRawReadsAsync(keys, result, moved, visible: false);
        }

        return result;
    }

    /// <param name="key">The key.</param>
    /// <param name="value">The value.</param>
    /// <param name="expiresAtTicks">When the value expires; 0 for never.</param>
    /// <param name="routing">The routing stamp the write was admitted under.</param>
    /// <param name="isConditional">
    /// Whether the caller has decided on what the key held. A change that is confirmed only since then must not be
    /// applied below this write: the caller's value was made without it.
    /// </param>
    private async Task<SplitResult?> SetCoreAsync(string key, byte[] value, long expiresAtTicks, WalRoutingStamp routing, bool isConditional = false)
    {
        EnsureInternalOrigin(LatticeOperation.Write);
        if (LatticeAtomicBatchContext.Deletes(key))
            return (await DeleteCoreAsync(key, tracked: true, routing)).Split;
        List<Guid>? confirmedElsewhere = null;
        if (LatticePreparedContext.Current)
        {
            await ApplyDecidedDeletesBeforeStagingAsync(key);
            if (MayReplaceDecidedChange)
                await ApplyDecidedChangesBeforeStagingAsync([new(key, value)]);
        }
        else
        {
            if (!isConditional)
                await ApplyDecidedChangesBeforeAsync(key);
            confirmedElsewhere = (await ConfirmedElsewhereBeforeWriteAsync(key))?[key];
        }

        using var _mutationScope = EnterMutationScope();
        // Recovery: if a previous split was interrupted, complete it first.
        // The caller's write is then routed by the declared span below, not
        // by SplitKey / SplitSiblingId. Those fields describe the most recent
        // division, and a new one can start while this turn is suspended in
        // the recovery; routing by them would forward to that new sibling
        // before it is initialised and lose the write (issue #3583). The
        // recovered split is kept alongside whatever the write produces, so
        // the shard root links both (issue #3523).
        SplitResult? recovered = null;
        if (NeedsSplitRecovery)
        {
            recovered = await RecoverSplitForWriteAsync();
        }

        // Declared-span admission (see BPlusLeafGrain.SpanAdmission.cs).
        // Routing can still name this leaf for a key its declared range no
        // longer covers - most sharply between a split narrowing this leaf's
        // high bound and the shard root installing the separator that redirects
        // the key. Committing here would produce a row this leaf's own replay
        // filter refuses to reinstate, leaving durability to depend on where
        // the declaring leaf's checkpoint happens to sit. Forward instead.
        if (TryResolveSpanForwardTarget(key, out var spanTarget, out var spanFailOpen))
        {
            // The sibling publishes its own mutation notification after
            // persist, so none is published here. Its SplitResult is returned
            // for the shard root to link (issue #3523); see
            // SplitResult.Additional.
            var spanSibling = grainFactory.GetGrain<IBPlusLeafGrain>(spanTarget);
            return SplitResult.Combine(recovered, SplitResult.Forward(await WalFenceSeamRetry.RunAsync(
                () => ForwardedStampedOrPlainAsync(
                    spanTarget,
                    routing,
                    () => spanSibling.SetStampedAsync(key, value, expiresAtTicks, routing),
                    () => spanSibling.SetAsync(key, value, expiresAtTicks)),
                WalFenceSeamRetry.CallerLeaf,
                state.State.TreeId)));
        }

        if (spanFailOpen != SpanFailOpenReason.None)
        {
            RecordSpanFailOpenCommit(spanFailOpen, SpanWriteOrigin.ClientWrite);
        }

        // Issue #4586: a WAL partition refuses a fresh stamp below its clock
        // floor before anything is appended or applied, so the commit re-runs
        // once with the leaf clock merged past the floor.
        SplitResult? committed;
        try
        {
            committed = await CommitSetAsync(key, value, expiresAtTicks, routing, confirmedElsewhere);
        }
        catch (WalStampBelowFloorException refusal) when (TryAbsorbClockFloorRefusal(refusal))
        {
            committed = await CommitSetAsync(key, value, expiresAtTicks, routing, confirmedElsewhere);
        }

        return SplitResult.Combine(recovered, committed);
    }

    /// <summary>
    /// Commit path for <see cref="MutationKind.Set"/>.
    /// Steps in order:
    /// <list type="number">
    ///   <item><b>build</b> - tick HLC + version vector and construct
    ///   the LWW value plus its observer-bound mutation envelope;</item>
    ///   <item><b>wal</b> - append the mutation to the per-shard WAL via
    ///   the resolved <see cref="ICommitLogWriter"/> (no-op when the
    ///   adapter is absent);</item>
    ///   <item><b>apply</b> - merge the LWW value into the in-memory
    ///   projection and check the leaf-split predicate;</item>
    ///   <item><b>observer</b> - publish the post-commit mutation to
    ///   any registered <see cref="IMutationObserver"/> inside a
    ///   <see cref="LatticeCommitLogContext"/> scope so a downstream
    ///   replication-aware observer can detect the commit-log source
    ///   and short-circuit its loop-prevention.</item>
    /// </list>
    /// </summary>
    private async Task<SplitResult?> CommitSetAsync(string key, byte[] value, long expiresAtTicks, WalRoutingStamp routing, List<Guid>? confirmedElsewhere = null)
    {
        if (await IsLatePrepareForTerminalTransactionAsync()) return null;

        using var _commitScope = EnterCommitScope();
        // step 0 (build) - HLC tick (or override), build LwwValue. Version
        // vector is foreground-only; ILeafProjection.Apply does not advance it.
        // Prepared writes (saga prepare phase) skip the Version publication
        // because they route into the pending-tx map, not visible Entries;
        // publishing on prepare would advance the cache's saved callerClock
        // past prepare time and the cache's per-entry HLC delta filter would
        // then exclude the drained value when the saga's terminal mark
        // re-stamps and surfaces it. The terminal handler publishes Version
        // itself so the cache observes a single linearization-point
        // advance covering the whole saga's drained set.
        //
        // PublishVersionAdvance: lift Version[ReplicaId] to the entry's
        // own stamp. The stamp equals Entries[key].Timestamp by
        // construction, so the cache filter `lww.Timestamp > callerClock`
        // delivers this entry on any refresh where the caller's saved
        // callerClock is strictly less than the stamp (i.e. every fresh
        // LeafCacheGrain activation, and every refresh that has not yet
        // observed this write). VersionVector.Tick(ReplicaId) would call
        // HLC.Tick against DateTimeOffset.UtcNow.Ticks and could land
        // strictly above stamp, causing the filter to silently drop this
        // entry on its next refresh. Passing stamp directly avoids that.
        // See PublishVersionAdvance's XML doc for the full invariant.
        var isPrepared = LatticePreparedContext.Current;
        HybridLogicalClock stamp;
        var stampOriginal = false;
        var stampCarried = false;
        if (isPrepared)
            (stamp, stampOriginal, stampCarried) = MintPreparedStamp(key);
        else
            stamp = AdvanceClockOrOverride();
        // A sweep of a slot that comes back passes on the very prepare that a later batch's value or delete has removed here: the shard in between has not heard of that end yet (issue #7131).
        if (stampCarried && LatticeAtomicBatchContext.ChangeOf(key) is not null && string.IsNullOrEmpty(LatticeOriginContext.Current) && IsOverForGood(LatticeTransactionContext.Current, key))
            return null;
        using var beingLogged = isPrepared
            ? BeginLoggingPrepare(key, replaces: stampOriginal && LatticeAtomicBatchContext.ChangeOf(key) is null ? new() { Timestamp = stamp, OriginClusterId = LatticeOriginContext.Current } : null)
            : null;
        HybridLogicalClock? deleteUnder = isPrepared && LatticeAtomicBatchContext.ChangeOf(key) is not null ? NamedByChange(key, stamp, stampCarried) : null;
        var named = isPrepared && deleteUnder is null ? NamedByPlainPrepare(key) : deleteUnder;
        if (!isPrepared)
            PublishVersionAdvance(stamp);

        // Post-merge observer (LWW). A fresh foreground Set wins the row-level
        // LWW by strict HLC-tick monotonicity, so `value` is the canonical
        // merged result for this key. When an observer is registered it may
        // normalise / re-encode the merged bytes (AcceptTransformed is permitted
        // for LwwRegister records; the durable WAL record carries the full
        // winning value, so a transform stays replay-deterministic). Zero-cost
        // when inactive (cached flag): `value` is used verbatim and no observer
        // is consulted. The prior value is read here, before StoreEntry
        // overwrites it, so the observer sees the true local input.
        var mergedValue = value;
        if (MergeObserverActive)
        {
            byte[]? priorValue = Cache.TryGetRow(key, out var priorRow) && !priorRow.IsTombstone
                ? priorRow.Value
                : null;
            mergedValue = await ApplyMergeObserverAsync(
                key, LatticeMergeMode.LwwRegister, priorValue, value, value, CancellationToken.None);
        }

        var newEntry = LwwValue<byte[]>.CreateWithExpiry(mergedValue, stamp, expiresAtTicks)
            with
            {
                OriginClusterId = LatticeOriginContext.Current,
                VectorClock = LatticeVectorClockContext.Current,
                IsMigrated = stampCarried,
            };

        var options = await GetOptionsAsync();
        var valueOrder = isPrepared && LatticeAtomicBatchContext.ChangeOf(key) is null ? OrderToLog(key, OrderToSay()) : null;
        var stagedAs = isPrepared && LatticeAtomicBatchContext.ChangeOf(key) is not null ? StagedAs(key, mergedValue) : null;

        // step 1 (wal) - propagate exceptions: pre-Apply failure leaves
        // state untouched and the foreground caller observes the WAL error.
        var walStartTicks = Stopwatch.GetTimestamp();
        var writer = ResolveCommitLogWriter();
        WalRecord? appendedEntry = null;
        long appendedOffset = -1;
        if (writer is not null)
        {
            var entry = WalRecordBuilder.ForSet(
                state.State.TreeId ?? string.Empty,
                state.State.ShardIndex ?? 0,
                key,
                newEntry,
                isPrepared) with
            {
                PrepareStampOriginal = stampOriginal,
                StagedAs = stagedAs,
                ValueOrder = valueOrder,
                BuildsOnDelete = named,
                DeleteScope = isPrepared ? null : ScopeIfLostToOtherShard(key, stamp) ?? ScopeOfPlainWrite(key, stamp, isNewest: stamp == state.State.Clock, confirmedElsewhere),
            };
            appendedOffset = await AppendRoutedAsync(writer, entry, routing);
            appendedEntry = entry;
        }
        RecordCommitStep("wal", walStartTicks);

        // step 2 (apply) - LWW-merge into the in-memory projection, or
        // into the per-leaf pending-tx map when the mutation is a saga
        // prepare-phase write. Prepared writes never trigger a leaf
        // split because they are not yet visible in Entries.
        var applyStartTicks = Stopwatch.GetTimestamp();
        SplitResult? splitResult = null;
        if (isPrepared)
        {
            // Carry the typed CRDT delta (when present) and the tree's merge
            // mode into the pending-tx delta side-map so the saga's terminal
            // commit folds the delta into the receiver's current visible state
            // rather than installing this prepared LWW value verbatim. The
            // delta rides the ambient LatticeDeltaContext (the same source the
            // WAL record's Delta slot reads above), and the mode is resolved
            // through the per-tree resolver that also stamps WalRecord.Mode -
            // so the foreground commit and the activation-time WAL replay
            // reconstruct the side-map identically. Plain LWW prepared writes
            // leave the ambient delta null and the side-map untouched.
            var preparedDelta = LatticeAtomicBatchContext.ChangeOf(key);
            var preparedMode = preparedDelta is null
                ? LatticeMergeMode.LwwRegister
                : KindOfStagedChange(stagedAs);
            if (!HasEndedWhileItsPrepareWasLogged(LatticeTransactionContext.Current))
            {
                AddPreparedMutation(
                    LatticeTransactionContext.Current,
                    key,
                    newEntry,
                    delta: preparedDelta,
                    mode: preparedMode,
                    batch: LatticeAtomicBatchContext.EntryOf(key) ?? default,
                    stampOriginal: stampOriginal,
                    deleteUnder: deleteUnder,
                    valueOrder: valueOrder);
                if (preparedDelta is null)
                    NoteWhatValueReplaces(LatticeTransactionContext.Current, key, newEntry);
            }
            beingLogged!.Dispose();
        }
        else
        {
            Dictionary<string, LwwValue<byte[]>>? stranded = null;
            var isPeersWholeState = RowOrigin(newEntry.OriginClusterId) is not null && IsCrdtTree;
            if (isPeersWholeState)
                NoteDeleteUnderWholeState(key);
            StoreAdmittedEntry(key, newEntry, ref stranded);
            if (isPeersWholeState)
                NoteKindOfWholeState(key, stamp);
            if (confirmedElsewhere is not null)
                SettleWithDelete(key, confirmedElsewhere);
            // Foreground commit constructs a fresh LwwValue with the
            // default IsMigrated=false, so StoreEntry's merge clears
            // any stale migration provenance from a prior migrated
            // entry on the same key automatically - the flag rides
            // with the value, not in a side-channel map.
            if (stranded is not null)
            {
                splitResult = await RelocateStrandedAsync(stranded, isCrossShardMigration: false);
            }
            else if (IsLeafOverCapacity(options.MaxLeafKeys, options.MaxLeafBytes))
            {
                splitResult = await SplitOrRequestCompletionAsync(options);
            }
        }
        if (appendedEntry is { } applied)
        {
            MarkLiveAppendApplied(applied, appendedOffset);
        }
        if (isPrepared && !DeclaresKey(key))
            await TellNewLeafOfPreparesAsync([key]);
        RecordCommitStep("apply", applyStartTicks);

        // step 3 (observer) - publish under a commit-log scope so a
        // replication-aware observer can detect the source and avoid
        // re-appending its own input back into the WAL.
        var observerStartTicks = Stopwatch.GetTimestamp();
        if (mutationObservers.HasObservers)
        {
            // For non-prepared writes, the key may have migrated to the
            // new sibling on a split - fall back to newEntry, which is
            // guaranteed by strict-HLC-tick monotonicity to be the
            // committed LWW winner. For prepared writes the entry is in
            // the pending-tx map (not Entries), so always use newEntry
            // verbatim; the observer payload's IsPrepared flag tells
            // downstream consumers the entry is not yet visible.
            LwwValue<byte[]> published;
            if (isPrepared)
            {
                published = newEntry;
            }
            else
            {
                published = Cache.TryGetRow(key, out var committed) ? committed : newEntry;
            }
            using (LatticeCommitLogContext.BeginScope())
            {
                await PublishSetAsync(key, published);
            }
        }
        RecordCommitStep("observer", observerStartTicks);

        // Hand the projection-digest delta (if any) to the parent so the
        // chained subtree fold stays current. With the default coalescing
        // window this schedules or joins the delayed publish rather than
        // sending the cross-grain call inline. When the digest did not change,
        // this leaf has no parent, or digest maintenance is off, the same step
        // covers the best-effort byte-footprint publish instead.
        var digestStartTicks = Stopwatch.GetTimestamp();
        await PublishDigestUpwardAfterWriteAsync(splitResult);
        RecordCommitStep("digest", digestStartTicks);

        return splitResult;
    }

    public Task<SplitResult?> SetManyAsync(List<KeyValuePair<string, byte[]>> entries) =>
        SetManyCoreAsync(entries, WalRoutingStamp.Unstamped);

    /// <inheritdoc />
    public Task<SplitResult?> SetManyStampedAsync(List<KeyValuePair<string, byte[]>> entries, WalRoutingStamp routing) =>
        SetManyCoreAsync(entries, StampedRouting(routing));

    private async Task<SplitResult?> SetManyCoreAsync(List<KeyValuePair<string, byte[]>> entries, WalRoutingStamp routing)
    {
        await AwaitReplayBarrierAsync();

        EnsureInternalOrigin(LatticeOperation.Write);
        if (LatticePreparedContext.Current && MayHaveToActBeforeChange)
        {
            foreach (var (key, _) in entries ?? [])
                await ApplyDecidedDeletesBeforeStagingAsync(key);
        }
        ArgumentNullException.ThrowIfNull(entries);
        if (TakesDeletesAsChanges() is not null)
            await ApplyDecidedBatchesBeforeRemovalsAsync(entries.Select(static entry => entry.Key));
        if (!LatticePreparedContext.Current)
            await ApplyDecidedChangesBeforeAsync(entries);
        var confirmedElsewhere = await ConfirmedElsewhereBeforeWriteAsync(entries);
        if (LatticePreparedContext.Current && MayReplaceDecidedChange)
            await ApplyDecidedChangesBeforeStagingAsync(entries);
        using var _mutationScope = EnterMutationScope();
        if (entries.Count == 0)
        {
            return null;
        }

        // Fast path: in the common foreground bulk-write case we can
        // collapse the per-key WAL round-trip into a single batched
        // commit-log dispatch via ICommitLogWriter.AppendManyAsync. The
        // fast path is gated by the conditions that distinguish the
        // simple commit path inside CommitSetAsync - if any per-call
        // context flag would otherwise alter the per-key semantics, we
        // fall through to the per-key loop and pay the original cost.
        // Saga prepare-phase writes were historically routed through
        // the per-key fallback loop below because the batched
        // CommitSetManyAsync path was originally written for visible
        // writes only (StoreEntry into Entries) and could not bucket
        // entries into the leaf's pending-tx map. Phase D1b (c2-ix
        // memo): CommitSetManyAsync now handles the `isPrepared`
        // branch internally - prepared entries route to
        // AddPreparedMutation via the same one-batched-WAL-append
        // shape foreground SetManyAsync uses, removing the saga's
        // size-1-WAL-batch cost identified by D1's phase-A
        // attribution (wal.append.in_flight=0 throughout the D1 run).
        //
        // Saga callers stamp the atomic-batch ambient with
        // (Size, BaseIndex) AND an optional `key -> globalIndex` map.
        // The map exists so the leaf can recover each entry's true
        // saga-global index after LatticeGrain.SetManyAsync's
        // shard-bucketing fan-out re-groups the saga's flat entry list
        // into per-shard buckets (bucket-local position no longer
        // equals saga-global position). When the map is absent the
        // batched commit path falls back to BaseIndex + bucketLocal,
        // matching the foreground non-saga shape.
        //
        // An in-progress split, an active post-merge observer, or a key
        // outside this leaf's declared range each rule out the wholesale
        // CommitSetManyAsync commit: the split must complete first so each
        // entry lands on the leaf that will own it, the batched commit does
        // not invoke the observer, and CommitSetManyAsync has no per-key
        // admission step. A foreground batch then goes through
        // SetManyAdmittingSpanAsync, which completes the split once, forwards
        // each out-of-span group as one batch, and commits the rest in one
        // append (#3348). Saga-prepared, atomic-batch, and observer writes keep
        // the per-key SetAsync loop, whose per-key semantics their suites
        // prove. The observer flag is cached and the span scan is skipped on a
        // leaf with no declared bounds, so the fast path below is unchanged on
        // the common shape. See BPlusLeafGrain.SpanAdmission.cs.
        Task<SplitResult?> write;
        var unlinkedBefore = state.State.UnlinkedSplitSiblingId;
        if (HasInterruptedSplit || MergeObserverActive || ContainsOutOfSpanKey(entries))
        {
            // (#3348) A foreground batch keeps its batched shape through a
            // split or a span straddle: one WAL append for the in-span entries
            // plus one forwarded SetMany per sibling, instead of a full serial
            // WAL round trip per key. See SetManyAdmittingSpanAsync.
            if (MergeObserverActive || LatticePreparedContext.Current || LatticeAtomicBatchContext.Current is not null)
            {
                // Every split is kept, not just the last: each one names a
                // distinct new leaf the shard root must link (issue #3523).
                SplitResult? splits = null;
                foreach (var entry in entries)
                {
                    splits = SplitResult.Combine(splits, await SetRoutedAsync(entry.Key, entry.Value, routing));
                }
                return splits;
            }

            write = SetManyAdmittingSpanAsync(entries, routing, confirmedElsewhere);
        }
        else
        {
            write = CommitSetManyAsync(entries, routing, confirmedElsewhere);
        }

        try
        {
            return await write;
        }
        catch
        {
            WatchUnreportedDivision(unlinkedBefore);
            throw;
        }
    }

    /// <summary>
    /// Conditional bulk write: commits only the entries whose <b>current</b>
    /// stored value satisfies <paramref name="predicate"/>, evaluated once
    /// here at write time against each key's committed JSON document view. A
    /// key with no live committed value is treated as non-matching and is
    /// skipped. The matched entries are committed through the same batched
    /// commit path as <see cref="SetManyAsync"/> (so replication ships an
    /// ordinary per-key Set for each written entry and no predicate is
    /// re-evaluated downstream); the returned <see cref="ConditionalSetManyResult.WrittenKeys"/>
    /// reports exactly the committed subset.
    /// <para>
    /// Declared-span admission runs <b>before</b> the guard pass, and the order
    /// matters. "No live committed value" is only sound evidence of a guard
    /// miss for a key this leaf declares. For a key whose row a split moved to
    /// a sibling, the absence says nothing about the guard - the real value
    /// still lives on the declaring leaf and may well satisfy it - yet the two
    /// cases were previously indistinguishable, so a matching key was dropped
    /// from the written set with no error and no metric while the caller was
    /// told the batch completed. Such entries are therefore forwarded to the
    /// leaf that declares them and the guard is evaluated there. See
    /// <c>BPlusLeafGrain.SpanAdmission.cs</c> and issue #2663.
    /// </para>
    /// </summary>
    public Task<ConditionalSetManyResult> SetManyWherePredicateAsync(
        List<KeyValuePair<string, byte[]>> entries, LatticePredicateNode predicate) =>
        SetManyWherePredicateCoreAsync(entries, predicate, WalRoutingStamp.Unstamped);

    /// <inheritdoc />
    public Task<ConditionalSetManyResult> SetManyWherePredicateStampedAsync(
        List<KeyValuePair<string, byte[]>> entries, LatticePredicateNode predicate, WalRoutingStamp routing) =>
        SetManyWherePredicateCoreAsync(entries, predicate, StampedRouting(routing));

    private async Task<ConditionalSetManyResult> SetManyWherePredicateCoreAsync(
        List<KeyValuePair<string, byte[]>> entries, LatticePredicateNode predicate, WalRoutingStamp routing)
    {
        await AwaitReplayBarrierAsync();

        EnsureInternalOrigin(LatticeOperation.Write);
        await ReadOwedBeforeDecidingAsync();
        ArgumentNullException.ThrowIfNull(entries);

        // Before the guard looks at the rows, so that it sees them.
        await ApplyDecidedChangesBeforeAsync(entries);
        using var _mutationScope = EnterMutationScope();
        if (entries.Count == 0)
        {
            return new ConditionalSetManyResult { WrittenKeys = Array.Empty<string>() };
        }

        // Recovery: complete an interrupted split before admission, as
        // SetManyAdmittingSpanAsync does, so an out-of-span entry is forwarded
        // by the narrowed span rather than to OldNextSibling, which a reclaim
        // may have folded into the initialised new sibling and retired
        // (issue #3583). The recovered split rides on the result for the shard
        // root to link.
        SplitResult? recovered = null;
        if (NeedsSplitRecovery)
        {
            recovered = await RecoverSplitForWriteAsync();
        }

        // Admission precedes the guard: see the remarks above. On a leaf with
        // no declared span - the steady state - this returns on its first line,
        // so the common path pays nothing.
        await HandOnBeforePassingOnAsync();
        var result = ContainsOutOfSpanKey(entries)
            ? await ForwardOutOfSpanConditionalSetManyAsync(entries, predicate, routing)
            // Every entry is in span, so the guard's "absent means non-matching"
            // inference is sound for all of them and the matched set cannot
            // straddle the span either.
            : await SetManyWherePredicateLocalAsync(entries, predicate, mayContainOutOfSpanKey: false, routing);

        return recovered is null
            ? result
            : result with { Split = SplitResult.Combine(recovered, result.Split) };
    }

    /// <summary>
    /// Evaluates the guard against this leaf's own committed rows and commits
    /// the matching subset. Every caller must have established that the
    /// entries belong here, either because
    /// <see cref="ContainsOutOfSpanKey(List{KeyValuePair{string, byte[]}})"/>
    /// cleared them or because
    /// <see cref="ForwardOutOfSpanConditionalSetManyAsync"/> retained them
    /// under the fail-open rule.
    /// </summary>
    /// <param name="entries">The candidate entries, already span-admitted.</param>
    /// <param name="predicate">The guard evaluated against each key's current committed value.</param>
    /// <param name="mayContainOutOfSpanKey">
    /// <see langword="true"/> when the caller retained entries it could not
    /// route, so the matched set must be re-scanned for out-of-span keys before
    /// the batched commit; <see langword="false"/> when admission already
    /// cleared the whole batch and that scan would be redundant.
    /// </param>
    /// <param name="routing">The routing stamp the write was admitted under, carried into the stamped WAL append.</param>
    private async Task<ConditionalSetManyResult> SetManyWherePredicateLocalAsync(
        List<KeyValuePair<string, byte[]>> entries,
        LatticePredicateNode predicate,
        bool mayContainOutOfSpanKey,
        WalRoutingStamp routing)
    {
        // Fast-path eligibility is a property of the predicate tree alone, so it
        // is loop-invariant across every row this call folds. Resolve it once
        // here rather than let each row re-walk the whole tree to rediscover it.
        var predicateFastPath = LatticePredicateEvaluator.IsFastPathEligible(predicate);

        if (entries.Count == 0)
        {
            return new ConditionalSetManyResult { WrittenKeys = Array.Empty<string>() };
        }

        // As for a read: the guard cannot be answered without a confirmed value that has not come yet.
        var confirmedElsewhere = await ConfirmedElsewhereBeforeWriteAsync(entries);
        if (confirmedElsewhere?.Where(one => TryGetMarkersAgainst(one.Key, Cache.TryGetRow(one.Key, out var row), row, out _)).ToDictionary() is { Count: > 0 } missing)
            throw MissingBeforeDeciding(missing);

        // Guard pass: keep only entries whose current committed value matches
        // the predicate. We allocate the matched/written lists lazily on the
        // first hit so an all-guarded-out batch stays allocation-free past the
        // single dictionary probe per key.
        // A projection rebuild has emptied the cache, so the guard would judge rows it
        // cannot see, or older ones an overlapping drive has replayed (issue #6961).
        // Nothing is written yet and there is no await from here to the end of the guard
        // pass, so the caller retries on the next activation, which holds the rows.
        if (_projectionDiscarded)
            throw CreateDiscardedProjectionRefusal();

        var nowTicks = DateTimeOffset.UtcNow.Ticks;
        List<KeyValuePair<string, byte[]>>? matched = null;
        List<string>? writtenKeys = null;
        foreach (var entry in entries)
        {
            if (Cache.TryGetRow(entry.Key, out var lww)
                && !lww.IsTombstone
                && !lww.IsExpired(nowTicks)
                && LatticePredicateEvaluator.Matches(lww.Value, predicate, predicateFastPath))
            {
                (matched ??= new List<KeyValuePair<string, byte[]>>(entries.Count)).Add(entry);
                (writtenKeys ??= new List<string>(entries.Count)).Add(entry.Key);
            }
        }

        if (matched is null)
        {
            return new ConditionalSetManyResult { WrittenKeys = Array.Empty<string>() };
        }

        SplitResult? split;
        var splitInProgress = HasInterruptedSplit;
        // An out-of-span entry can only reach the matched set when the caller
        // retained it here under the fail-open forward rule, or when a row was
        // orphaned before this rule existed. Routing it per key keeps the guard
        // uniform across every batched write path and stops such a row being
        // re-committed out of span. See BPlusLeafGrain.SpanAdmission.cs.
        if (splitInProgress || MergeObserverActive
            || (mayContainOutOfSpanKey && ContainsOutOfSpanKey(matched)))
        {
            // Mirror SetManyAsync's split-in-progress fallback: the split
            // recovery in SetCoreAsync forwards mid-batch entries across two
            // grains, so the matched entries are committed one at a time. An
            // active post-merge observer also routes per key so every LWW write
            // is observed (the batched CommitSetManyAsync path does not invoke
            // the observer); zero-cost on the default null-observer path.
            // Every split is kept, not just the last (issue #3523).
            SplitResult? splits = null;
            foreach (var entry in matched)
            {
                splits = SplitResult.Combine(splits, await SetRoutedAsync(entry.Key, entry.Value, routing, isConditional: true));
            }
            split = splits;
        }
        else
        {
            split = await CommitSetManyAsync(matched, routing, confirmedElsewhere);
        }

        return new ConditionalSetManyResult { Split = split, WrittenKeys = writtenKeys! };
    }

    /// <summary>
    /// Per-call threshold above which <see cref="CommitSetManyAsync"/>
    /// rents the <see cref="WalRecord"/> buffer from
    /// <see cref="ArrayPool{T}.Shared"/>. Below this threshold the
    /// method allocates a fresh <c>WalRecord[count]</c> directly: the
    /// pool's small-bucket Clear-on-return cost (proportional to the
    /// bucket size, not to the caller's requested <c>count</c>) and
    /// the pool's reuse-keeps-arrays-live working-set effect together
    /// dominate the saving on small batches. Empirically, on the
    /// 2026-06-06 cohort that motivated this threshold:
    /// <list type="bullet">
    /// <item>An unconditional-pool first attempt regressed
    /// <c>BulkLoad_DeeperTree</c> (<c>MaxLeafKeys=4</c>, per-call
    /// <c>count=32</c>) +16% on <c>mean_ns</c> and widened its
    /// deterministic <c>alloc_b</c> IQR 13.85x.</item>
    /// <item>A threshold of 32 also regressed <c>BulkLoad_DeeperTree</c>
    /// (+4.5% <c>alloc_b</c>, IQR ratio 12.30x) because
    /// <c>count == 32</c> still selected the pool path and
    /// <c>Rent(32)</c> produced bimodal per-run allocation depending
    /// on which pool bucket the rent landed on.</item>
    /// <item>A threshold of 128 (this value) routes every workload
    /// with per-call <c>count &lt;= 64</c> through the direct path,
    /// preserving baseline behaviour on every small-leaf bench while
    /// pooling for the large-batch foreground commit shape -
    /// <c>SetMany_4Shards</c> (per-shard <c>count ~ 250</c>) and
    /// <c>BulkLoad</c> (single-shard <c>count = 1000</c>) - both of
    /// which took the full -36% to -38% <c>alloc_b</c> win.</item>
    /// </list>
    /// The pool-vs-allocation choice is hidden from the rest of the
    /// method by the <c>rentedFromPool</c> bool that the finally
    /// block branches on. clearArray=true is required on the pool
    /// path so the rented array does not pin <see cref="string"/> /
    /// <see cref="byte"/>[] / <see cref="VersionVector"/> references
    /// in the pool slot between rents.
    /// </summary>
    private const int CommitSetManyPoolThreshold = 128;

    /// <summary>
    /// Foreground bulk-write commit path. Collapses the per-key WAL
    /// round-trip into a single <see cref="Orleans.Lattice.BPlusTree.Grains.ICommitLogWriter.AppendManyAsync"/>
    /// call so a N-key batch routed to the same WAL partition pays one
    /// grain RPC instead of N. The per-key in-memory apply, observer
    /// publication, and digest publication still happen, but the
    /// digest funnel only fires once at the end of the batch (it is
    /// idempotent against <c>_digestDirty</c>) and the split predicate
    /// is checked once after every per-key apply has landed - if any
    /// per-key apply pushed the leaf above <see cref="ResolvedLatticeOptions.MaxLeafKeys"/>,
    /// a single <see cref="SplitAsync"/> runs at the end and produces
    /// the same <see cref="SplitResult"/> shape the per-key loop would
    /// have produced for its final overflowing entry.
    /// </summary>
    private async Task<SplitResult?> CommitSetManyAsync(List<KeyValuePair<string, byte[]>> entries, WalRoutingStamp routing, Dictionary<string, List<Guid>>? confirmedElsewhere = null)
    {
        if (await IsLatePrepareForTerminalTransactionAsync()) return null;

        using var _commitScope = EnterCommitScope();
        using var changesForDeletes = TakeDeletesAsChanges(ref entries);
        var count = entries.Count;
        // walEntries is a transient, single-use buffer: built once
        // below, passed once to ICommitLogWriter.AppendManyAsync via an
        // ArraySegment slice. On large batches the buffer is rented
        // from the shared pool and returned with clearArray=true so the
        // rented array does not pin string / byte[] / VersionVector
        // references in the pool slot. On small batches the pool
        // overhead (smallest bucket = 16 slots, Array.Clear cost is
        // proportional to bucket size not to `count`) dominates the
        // saving, so we allocate a fresh WalRecord[count] directly -
        // see CommitSetManyPoolThreshold for the empirical motivation.
        // The pool path saves a per-call WalRecord[count] heap
        // allocation (~130 B/slot * count) on the dominant foreground
        // bulk-write shape - 49.5% of the SetMany_4Shards -Profile
        // alloc top-N before this change, sourced from this method's
        // List<WalRecord>..ctor(int32) frame.
        var rentedFromPool = count >= CommitSetManyPoolThreshold;
        var walEntries = rentedFromPool
            ? ArrayPool<WalRecord>.Shared.Rent(count)
            : new WalRecord[count];
        try
        {
        var stamps = new HybridLogicalClock[count];
        var values = new LwwValue<byte[]>[count];

        // step 0 (build) - HLC tick per entry, WAL record per entry. We
        // do not call PublishVersionAdvance per entry; the version
        // vector tracks the highest local clock, so a single publish of
        // the last-assigned stamp at the end of the batch dominates
        // every individual entry's stamp by monotonic-tick construction.
        var origin = LatticeOriginContext.Current;
        var vectorClock = LatticeVectorClockContext.Current;
        var delta = LatticeDeltaContext.Current;
        var transactionId = LatticeTransactionContext.Current;
        var category = LatticeMaintenanceContext.Current;
        var principal = LatticeAuthorContext.CurrentTrusted;
        var treeId = state.State.TreeId ?? string.Empty;
        var shardIndex = state.State.ShardIndex ?? 0;

        // Saga-flag pickup: isPrepared routes entries into the leaf's
        // pending-tx map via AddPreparedMutation (step 2 below); the
        // atomicBatch (Size, BaseIndex) pair plus optional
        // key->globalIndex map together stamp the wire-level
        // AtomicBatchSize / AtomicBatchIndex slots on every per-entry
        // WAL record so the receiver-side cross-cluster
        // atomic-visibility gate can reassemble the saga's siblings.
        // When the key->globalIndex map is present (the saga path
        // post-D1b), we prefer it because LatticeGrain.SetManyAsync's
        // shard-bucketing fan-out re-groups entries into per-shard
        // buckets and bucket-local position no longer equals
        // saga-global position. When absent (the foreground path, or
        // a saga that happens to land entirely on a single shard with
        // a contiguous slice), we fall back to BaseIndex + bucketLocal.
        var isPrepared = LatticePreparedContext.Current;
        var atomicBatch = LatticeAtomicBatchContext.Current;
        var atomicBatchSize = atomicBatch?.Size ?? 0;
        var atomicBatchBaseIndex = atomicBatch?.Index ?? 0;
        var atomicBatchIndexMap = LatticeAtomicBatchContext.CurrentIndexMap;
        // Per-entry author-delta carry. A cross-tree atomic write that
        // stages a distinct typed CRDT delta per entry (public staged
        // CRDT writes / flag-CRDT membership rows) supplies them through the
        // atomic-batch delta map keyed by entry key. The durable WAL
        // record is the source the replication shipper ships from, so the
        // per-entry delta MUST be stamped here - falling back to the
        // saga-wide / single-write carry when no per-key delta is present
        // keeps every value-only and saga-wide-only write byte-identical.
        var atomicBatchDeltaMap = LatticeAtomicBatchContext.CurrentDeltaMap;
        // Per-entry delete set. A mixed set+delete atomic batch supplies the
        // keys that must stage as prepared tombstones (MutationKind.Delete)
        // rather than value writes; the saga's terminal flips the whole mixed
        // batch visible (or drops it on abort) atomically. Null for every
        // upsert-only batch (saga or foreground), keeping the value path
        // byte-identical.
        var atomicBatchDeleteSet = LatticeAtomicBatchContext.CurrentDeleteSet;

        // Issue #4522: classify each prepared entry's stamp. The route check is
        // per call; a carried original stamp is per key (only a forward carries
        // them, so the common path never looks one up).
        var routeOriginal = isPrepared
            && LatticeHlcOverrideContext.Current is null
            && IsPreparedRouteToThisShard();
        var hasCarriedStamps = isPrepared && LatticeOriginalPrepareStampContext.HasStamps;

        var orderToSay = isPrepared ? OrderToSay() : null;
        for (var i = 0; i < count; i++)
        {
            var key = entries[i].Key;
            var value = entries[i].Value;
            HybridLogicalClock stamp;
            var stampOriginal = routeOriginal;
            var stampCarried = false;
            if (hasCarriedStamps && LatticeOriginalPrepareStampContext.TryGetStamp(key, out var carried))
            {
                state.State.Clock = HybridLogicalClock.Merge(state.State.Clock, carried);
                stamp = carried;
                stampOriginal = true;
                stampCarried = true;
            }
            else
            {
                stamp = AdvanceClockOrOverride();
            }
            stamps[i] = stamp;
            var isDelete = atomicBatchDeleteSet is not null && atomicBatchDeleteSet.Contains(key);
            var lww = isDelete
                ? LwwValue<byte[]>.Tombstone(stamp)
                    with
                    {
                        OriginClusterId = origin,
                        VectorClock = vectorClock,
                        IsMigrated = stampCarried,
                    }
                : LwwValue<byte[]>.CreateWithExpiry(value, stamp, 0L)
                    with
                    {
                        OriginClusterId = origin,
                        VectorClock = vectorClock,
                        IsMigrated = stampCarried,
                    };
            values[i] = lww;
            int atomicBatchIndexForEntry;
            if (atomicBatchSize > 0)
            {
                if (atomicBatchIndexMap is not null
                    && atomicBatchIndexMap.TryGetValue(key, out var globalIndex))
                {
                    atomicBatchIndexForEntry = globalIndex;
                }
                else
                {
                    atomicBatchIndexForEntry = atomicBatchBaseIndex + i;
                }
            }
            else
            {
                atomicBatchIndexForEntry = 0;
            }
            walEntries[i] = new WalRecord
            {
                TreeId = treeId,
                Op = lww.IsTombstone ? MutationKind.Delete : MutationKind.Set,
                Key = key,
                Value = lww.IsTombstone ? null : lww.Value,
                Timestamp = lww.Timestamp,
                IsTombstone = lww.IsTombstone,
                ExpiresAtTicks = lww.ExpiresAtTicks,
                OriginClusterId = lww.OriginClusterId,
                VectorClock = lww.VectorClock,
                TransactionId = transactionId,
                Category = category,
                Delta = atomicBatchDeltaMap is not null
                    && atomicBatchDeltaMap.TryGetValue(key, out var perEntryWalDelta)
                    ? perEntryWalDelta
                    : delta,
                AtomicBatchSize = atomicBatchSize,
                AtomicBatchIndex = atomicBatchIndexForEntry,
                IsPrepared = isPrepared,
                ShardIndex = shardIndex,
                PrepareStampOriginal = isPrepared && stampOriginal,
                IsMigrated = lww.IsMigrated,
                Principal = principal,
                StagedAs = isPrepared && atomicBatchDeltaMap?.ContainsKey(key) == true ? StagedAs(key, lww.Value) : null,
                ValueOrder = isPrepared && !lww.IsTombstone && atomicBatchDeltaMap?.ContainsKey(key) != true ? OrderToLog(key, orderToSay) : null,
                BuildsOnDelete = !isPrepared ? null
                    : atomicBatchDeltaMap?.ContainsKey(key) == true ? NamedByChange(key, lww.Timestamp, stampCarried)
                    : lww.IsTombstone ? null : NamedByPlainPrepare(key),
                DeleteScope = isPrepared ? null : ScopeIfLostToOtherShard(key, lww.Timestamp) ?? (lww.IsTombstone ? null : ScopeOfPlainWrite(key, stamp, isNewest: stamp == state.State.Clock, confirmedElsewhere?.GetValueOrDefault(key))),
            };
        }

        // Publish the highest assigned stamp once - the version vector
        // for this replica jumps directly to the batch's end. Prepared
        // saga writes are NOT visible in Entries (they live in the
        // pending-tx map until the terminal Commit broadcast), so
        // skipping the version-advance publish for prepared writes
        // matches the per-key CommitSetAsync prepared branch and
        // avoids advertising not-yet-visible writes to readers. The
        // local revision does not move here: it moves with each row,
        // or prepared bucket, once the append has landed (issue #6975).
        var highStamp = stamps[count - 1];
        using var beingLogged = isPrepared ? BeginLoggingPrepare(null, entries, records: walEntries) : null;
        if (!isPrepared)
        {
            PublishVersionAdvance(highStamp);
        }

        var options = await GetOptionsAsync();

        // step 1 (wal) - one batched dispatch. Pre-Apply failure here
        // leaves projection state untouched and surfaces the WAL error
        // to the caller, exactly matching the per-key path's contract.
        var walStartTicks = Stopwatch.GetTimestamp();
        var writer = ResolveCommitLogWriter();
        IReadOnlyList<long>? appendedOffsets = null;
        if (writer is not null)
        {
            // ArraySegment<T> implements IReadOnlyList<T>, so the
            // segment slice bounds AppendManyAsync's view to the first
            // `count` slots of the buffer (which may be oversized on
            // the pool path, exactly `count` on the direct-allocation
            // path). The boxing on the IReadOnlyList<WalRecord>
            // parameter is a single ~24 B allocation per call, dwarfed
            // by the per-call WalRecord[count] array allocation the
            // pool path replaces.
            try
            {
                appendedOffsets = await AppendManyRoutedAsync(writer, new ArraySegment<WalRecord>(walEntries, 0, count), routing);
            }
            catch (WalStampBelowFloorException refusal) when (AbsorbClockFloorRefusalAndRethrow(refusal))
            {
                // Issue #4586: unreachable - the filter merges the leaf clock
                // past the floor so the caller's retry is admitted. A batch is
                // not re-run here: another partition may already hold part of it.
                throw;
            }
        }
        RecordCommitStep("wal", walStartTicks);

        // step 2 (apply) - per-key apply into the projection. Branches
        // on `isPrepared`: visible writes call StoreEntry (which merges
        // into Entries and runs the split predicate); prepared saga
        // writes call AddPreparedMutation (which buckets into the
        // pending-tx map and is invisible to readers until the saga's
        // terminal mark fires). The split predicate is checked once at
        // the end and only for the visible path; prepared writes never
        // trigger a leaf split because they are not yet visible in
        // Entries.
        var applyStartTicks = Stopwatch.GetTimestamp();
        SplitResult? splitResult = null;
        if (isPrepared)
        {
            // Per-entry CRDT-delta carry for the FOREGROUND saga. When the
            // staged write supplies a per-entry typed delta, record it in the
            // pending-tx side-map so the saga's terminal drain folds the delta
            // into this leaf's current visible state instead of installing the
            // pre-computed merged-state value last-writer-wins. Folding makes
            // the foreground contribution commute with any concurrent
            // replicated fold of a remote site's staged delta, so the two
            // clusters converge on the per-replica union regardless of the
            // order in which the local and replicated terminals drain.
            var kept = HasEndedWhileItsPrepareWasLogged(transactionId) ? 0 : count;
            for (var i = 0; i < kept; i++)
            {
                var key = entries[i].Key;
                var perEntryDelta = atomicBatchDeltaMap is not null
                    && atomicBatchDeltaMap.TryGetValue(key, out var d)
                    ? d
                    : null;
                // The same membership the batch's WAL records were stamped
                // with above, so a sweep can replay it (#4499).
                var membership = atomicBatchSize > 0
                    ? (atomicBatchSize, atomicBatchIndexMap is not null && atomicBatchIndexMap.TryGetValue(key, out var mapped)
                        ? mapped
                        : atomicBatchBaseIndex + i)
                    : default((int, int));
                AddPreparedMutation(
                    transactionId,
                    key,
                    values[i],
                    count,
                    delta: perEntryDelta,
                    mode: perEntryDelta is not null ? KindOfStagedChange(walEntries[i].StagedAs) : LatticeMergeMode.LwwRegister,
                    batch: membership,
                    stampOriginal: walEntries[i].PrepareStampOriginal,
                    deleteUnder: walEntries[i].BuildsOnDelete,
                    valueOrder: walEntries[i].ValueOrder);
                if (perEntryDelta is null)
                    NoteWhatValueReplaces(transactionId, key, values[i]);
            }

            beingLogged!.Dispose();
        }
        else
        {
            Dictionary<string, LwwValue<byte[]>>? stranded = null;
            for (var i = 0; i < count; i++)
            {
                StoreAdmittedEntry(entries[i].Key, values[i], ref stranded);
                if (confirmedElsewhere?.GetValueOrDefault(entries[i].Key) is { } confirmed)
                    SettleWithDelete(entries[i].Key, confirmed);
            }
            if (IsLeafOverCapacity(options.MaxLeafKeys, options.MaxLeafBytes))
            {
                splitResult = await SplitOrRequestBatchCompletionAsync(options);
            }
            if (stranded is not null)
            {
                splitResult = SplitResult.Combine(
                    splitResult,
                    await RelocateStrandedAsync(stranded, isCrossShardMigration: false));
            }
        }
        if (appendedOffsets is not null)
        {
            MarkLiveAppendApplied(walEntries, count, appendedOffsets);
        }
        if (isPrepared && HasDeclaredSpan)
            await TellNewLeafOfPreparesAsync(entries.Select(static entry => entry.Key));
        RecordCommitStep("apply", applyStartTicks);

        // step 3 (observer) - publish each committed entry under a
        // single commit-log scope. The fan-out shape is per-key (one
        // notification per mutation), matching the per-key loop's
        // contract; the saving in this method is in the WAL round-trip
        // and the digest publication, not the observer fan-out.
        // Prepared writes publish values[i] verbatim (the entry is in
        // the pending-tx map, not Cache), matching CommitSetAsync's
        // per-key observer branch; the observer payload's IsPrepared
        // flag tells downstream consumers the entry is not yet visible.
        // Per-entry atomic-batch index stamping: PublishSetAsync reads
        // LatticeAtomicBatchContext.Current to stamp the outbound
        // LatticeMutation's AtomicBatchSize / AtomicBatchIndex slots
        // (the wire-level metadata replication consumers use to
        // reconstruct saga sibling membership). When the saga's
        // key->globalIndex map is present we override the ambient
        // per-entry so each LatticeMutation carries its true
        // saga-global index regardless of how LatticeGrain.SetManyAsync
        // bucketed the entries; otherwise we fall back to BaseIndex + i
        // (matching the WAL-record stamping a few lines above).
        var observerStartTicks = Stopwatch.GetTimestamp();
        if (mutationObservers.HasObservers)
        {
            using (LatticeCommitLogContext.BeginScope())
            {
                var previousBatch = LatticeAtomicBatchContext.Current;
                try
                {
                    for (var i = 0; i < count; i++)
                    {
                        var key = entries[i].Key;
                        LwwValue<byte[]> published;
                        if (isPrepared)
                        {
                            published = values[i];
                        }
                        else
                        {
                            published = Cache.TryGetRow(key, out var committed) ? committed : values[i];
                        }
                        if (atomicBatchSize > 0)
                        {
                            int globalIndex;
                            if (atomicBatchIndexMap is not null
                                && atomicBatchIndexMap.TryGetValue(key, out var fromMap))
                            {
                                globalIndex = fromMap;
                            }
                            else
                            {
                                globalIndex = atomicBatchBaseIndex + i;
                            }
                            LatticeAtomicBatchContext.Current = (atomicBatchSize, globalIndex);
                        }
                        if (published.IsTombstone)
                        {
                            await PublishDeleteAsync(key, published);
                        }
                        else
                        {
                            await PublishSetAsync(key, published);
                        }
                    }
                }
                finally
                {
                    LatticeAtomicBatchContext.Current = previousBatch;
                }
            }
        }
        RecordCommitStep("observer", observerStartTicks);

        // step 4 (digest) - one digest fold for the whole batch.
        // Prepared writes route into the pending-tx map (not visible
        // Entries), so the running projection hash does NOT change
        // and PublishDigestUpwardAsync is a no-op via _digestDirty=
        // false. Foreground (non-prepared) writes flip _digestDirty
        // via StoreEntry's MarkDigestDirty call; the funnel coalesces
        // every per-key hash contribution into a single parent
        // notification.
        var digestStartTicks = Stopwatch.GetTimestamp();
        await PublishDigestUpwardAfterWriteAsync(splitResult);
        RecordCommitStep("digest", digestStartTicks);

        return splitResult;
        }
        finally
        {
            // Return only the buffers we rented; direct-allocation
            // small-batch buffers are normal heap arrays and will be
            // collected by the GC. On the pool path clear just the
            // written prefix, so the rented array does not pin string /
            // byte[] / VersionVector references in the pool slot between
            // rents - clearArray: true would instead wipe the whole
            // rounded-up bucket, which above the 128-entry threshold is
            // up to twice the slots this batch actually wrote.
            if (rentedFromPool)
            {
                walEntries.AsSpan(0, count).Clear();
                ArrayPool<WalRecord>.Shared.Return(walEntries);
            }
        }
    }

    public async Task<bool> DeleteAsync(string key) =>
        (await DeleteCoreAsync(key, tracked: false, WalRoutingStamp.Unstamped)).Deleted;

    public Task<LeafDeleteResult> DeleteTrackedAsync(string key) =>
        DeleteCoreAsync(key, tracked: true, WalRoutingStamp.Unstamped);

    /// <inheritdoc />
    public async Task<bool> DeleteStampedAsync(string key, WalRoutingStamp routing) =>
        (await DeleteCoreAsync(key, tracked: false, StampedRouting(routing))).Deleted;

    /// <inheritdoc />
    public Task<LeafDeleteResult> DeleteTrackedStampedAsync(string key, WalRoutingStamp routing) =>
        DeleteCoreAsync(key, tracked: true, StampedRouting(routing));

    /// <summary>
    /// Shared body of <see cref="DeleteAsync"/> and
    /// <see cref="DeleteTrackedAsync"/>. <paramref name="tracked"/> selects
    /// which of the two a span forward calls on the sibling, so an untracked
    /// delete keeps the call shape an older sibling understands.
    /// </summary>
    private async Task<LeafDeleteResult> DeleteCoreAsync(string key, bool tracked, WalRoutingStamp routing)
    {
        await AwaitReplayBarrierForWriteAsync();

        EnsureInternalOrigin(LatticeOperation.Delete);
        var isPrepared = LatticePreparedContext.Current;
        List<Guid>? confirmedElsewhere = null;
        if (!isPrepared)
        {
            await ApplyDecidedBatchesAsync(key, endExclusive: null);
            confirmedElsewhere = (await ConfirmedElsewhereAsync(key, endExclusive: null))?[key];
            await ReadOwedBeforeDecidingAsync();
        }
        else
        {
            if (TakesDeletesAsChanges() is not null)
                await ApplyDecidedBatchesBeforeRemovalsAsync([key]);
        }

        using var _mutationScope = EnterMutationScope();

        // Recovery: complete an interrupted split before routing, as SetCoreAsync
        // does, so the forward below is resolved against the narrowed span. An
        // interrupted division otherwise sends a key at or above the pre-split
        // bound to OldNextSibling, and once the new sibling is initialised a
        // reclaim can fold that successor into it and retire it (issue #3583).
        // The untracked shape does not recover: it has no way to report a split,
        // and a recovered split that is not reported leaves the new sibling
        // chained but unreachable by descent, since no later write sees the
        // split as interrupted (see Split.cs). It keeps the OldNextSibling
        // forward and leaves the split for a tracked write to complete and
        // report; it is reached only from a rolling-upgrade caller.
        SplitResult? recovered = null;
        if (tracked && NeedsSplitRecovery)
        {
            recovered = await RecoverSplitForWriteAsync();
        }

        // Declared-span admission (see BPlusLeafGrain.SpanAdmission.cs). This
        // runs ahead of the absent-row short-circuit below: the row this delete
        // targets lives on the leaf that declares the key, so short-circuiting
        // here would report "nothing to delete" while leaving the row live, and
        // committing here would append a tombstone this leaf's own replay filter
        // drops. Forwarding is the only answer that makes the returned bool true.
        await HandOnBeforePassingOnAsync();
        if (TryResolveSpanForwardTarget(key, out var spanTarget, out var spanFailOpen))
        {
            var sibling = grainFactory.GetGrain<IBPlusLeafGrain>(spanTarget);
            if (!tracked)
            {
                return new LeafDeleteResult
                {
                    Deleted = await WalFenceSeamRetry.RunAsync(
                        () => ForwardedStampedOrPlainAsync(
                            spanTarget,
                            routing,
                            () => sibling.DeleteStampedAsync(key, routing),
                            () => sibling.DeleteAsync(key)),
                        WalFenceSeamRetry.CallerLeaf,
                        state.State.TreeId),
                };
            }

            var forwarded = await WalFenceSeamRetry.RunAsync(
                () => ForwardedStampedOrPlainAsync(
                    spanTarget,
                    routing,
                    () => sibling.DeleteTrackedStampedAsync(key, routing),
                    () => sibling.DeleteTrackedAsync(key)),
                WalFenceSeamRetry.CallerLeaf,
                state.State.TreeId);
            return forwarded with { Split = SplitResult.Combine(recovered, SplitResult.Forward(forwarded.Split)) };
        }

        if (spanFailOpen != SpanFailOpenReason.None)
        {
            RecordSpanFailOpenCommit(spanFailOpen, SpanWriteOrigin.ClientWrite);
        }

        // For non-prepared deletes, the absent / tombstoned short-circuit
        // saves an HLC tick and a WAL append. For prepared deletes the
        // saga still expects a pending-tx entry, so we always emit a
        // tombstone into the pending bucket - committing the saga must
        // make the absence durable (the caller's pre-saga value is
        // captured separately by the saga coordinator).
        // A delete that interleaves with a projection rebuild finds an emptied
        // cache, not an absent row: it is recorded, or the row would come back
        // when the leaf reactivates (issue #6961).
        if (!isPrepared && !_projectionDiscarded && (!Cache.TryGetRow(key, out var existing) || existing.IsTombstone)
            && !BringsValue(key, confirmedElsewhere))
        {
            return new LeafDeleteResult { Split = recovered };
        }

        // Issue #4586: a WAL partition refuses a fresh stamp below its clock
        // floor before anything is appended or applied, so the commit re-runs
        // once with the leaf clock merged past the floor.
        try
        {
            return await CommitDeleteAsync(key, tracked, isPrepared, recovered, routing, confirmedElsewhere);
        }
        catch (WalStampBelowFloorException refusal) when (TryAbsorbClockFloorRefusal(refusal))
        {
            return await CommitDeleteAsync(key, tracked, isPrepared, recovered, routing, confirmedElsewhere);
        }
    }

    /// <summary>
    /// Commit path for a single-key <see cref="MutationKind.Delete"/> once
    /// <see cref="DeleteCoreAsync"/> has resolved routing: stamp, append, apply,
    /// publish. Re-runnable until its WAL append succeeds, because nothing
    /// before the append changes durable or visible state.
    /// </summary>
    private async Task<LeafDeleteResult> CommitDeleteAsync(
        string key, bool tracked, bool isPrepared, SplitResult? recovered, WalRoutingStamp routing, List<Guid>? confirmedElsewhere)
    {
        if (await IsLatePrepareForTerminalTransactionAsync())
        {
            return new LeafDeleteResult { Split = recovered };
        }

        if (isPrepared && IsDeleteTakenAsChange(key))
        {
            List<KeyValuePair<string, byte[]>> staged = [new(key, [])];
            using var change = TakeDeletesAsChanges(ref staged);
            return new LeafDeleteResult { Deleted = true, Split = SplitResult.Combine(recovered, await CommitSetAsync(key, staged[0].Value, expiresAtTicks: 0, routing)) };
        }

        // step 0 (build) - HLC tick (or override), build tombstone, build mutation envelope.
        // PublishVersionAdvance lifts Version[ReplicaId] to the tombstone's
        // own Timestamp; the cache filter `lww.Timestamp > callerClock`
        // then delivers the tombstone on its next refresh. See
        // CommitSetAsync for the full invariant.
        HybridLogicalClock stamp;
        var stampOriginal = false;
        var stampCarried = false;
        if (isPrepared)
            (stamp, stampOriginal, stampCarried) = MintPreparedStamp(key);
        else
            stamp = AdvanceClockOrOverride();
        if (!isPrepared && IsNewerChangeBeingLogged(key, stamp))
            return new LeafDeleteResult { Split = recovered };
        using var beingLogged = isPrepared ? BeginLoggingPrepare(key, replaces: LwwValue<byte[]>.Tombstone(stamp) with { OriginClusterId = LatticeOriginContext.Current }) : null;
        using var deleteBeingLogged = isPrepared ? null : BeginLoggingDelete(key, endExclusive: null);
        var deletesCrdt = deleteBeingLogged is not null && IsCrdtRow(key);
        var scope = isPrepared ? null : ScopeIfLostToOtherShard(key, stamp) ?? ScopeOfDelete(key, stamp, confirmedElsewhere);
        // Prepared deletes route to the pending-tx map and skip the
        // Version publication for the same reason as CommitSetAsync (see
        // the build-step comment there for the cache-callerClock argument).
        if (!isPrepared)
            PublishVersionAdvance(stamp);
        var tombstone = LwwValue<byte[]>.Tombstone(stamp)
            with
            {
                OriginClusterId = LatticeOriginContext.Current,
                VectorClock = LatticeVectorClockContext.Current,
                IsMigrated = stampCarried,
            };
        var delta = LatticeAtomicBatchContext.ChangeOf(key);
        var batch = LatticeAtomicBatchContext.EntryOf(key);
        var transactionId = LatticeTransactionContext.Current;

        // step 1 (wal)
        var walStartTicks = Stopwatch.GetTimestamp();
        var writer = ResolveCommitLogWriter();
        WalRecord? deleteEntry = null;
        long deleteOffset = -1;
        if (writer is not null)
        {
            var entry = new WalRecord
            {
                TreeId = state.State.TreeId ?? string.Empty,
                Op = MutationKind.Delete,
                Key = key,
                Timestamp = tombstone.Timestamp,
                IsTombstone = true,
                OriginClusterId = tombstone.OriginClusterId,
                VectorClock = tombstone.VectorClock,
                TransactionId = transactionId,
                Category = LatticeMaintenanceContext.Current,
                Delta = delta,
                AtomicBatchSize = batch?.Size ?? 0,
                AtomicBatchIndex = batch?.Index ?? 0,
                IsPrepared = isPrepared,
                PrepareStampOriginal = stampOriginal,
                IsMigrated = tombstone.IsMigrated,
                ShardIndex = state.State.ShardIndex ?? 0,
                Principal = LatticeAuthorContext.CurrentTrusted,
                DeleteScope = scope,
            };
            deleteOffset = await AppendRoutedAsync(writer, entry, routing);
            deleteEntry = entry;
        }
        RecordCommitStep("wal", walStartTicks);

        // step 2 (apply) - LWW-merge into the in-memory projection, or
        // into the per-leaf pending-tx map when the mutation is a saga
        // prepare-phase write.
        var applyStartTicks = Stopwatch.GetTimestamp();
        SplitResult? relocatedSplit = null;
        var isDeleted = true;
        if (isPrepared)
        {
            if (!HasEndedWhileItsPrepareWasLogged(transactionId))
            {
                AddPreparedMutation(transactionId, key, tombstone, batch: batch ?? default, stampOriginal: stampOriginal);
            }
            beingLogged!.Dispose();
        }
        else
        {
            // Tombstone has IsMigrated=false (default), so the merge
            // result inside StoreEntry clears any stale migration
            // marker for the same key naturally - no explicit cleanup
            // call required.
            //
            // A split that interleaved with the WAL append above may have
            // moved this key, with its live value, to a new sibling. Storing
            // the tombstone here would leave it outside this leaf's span,
            // where no read looks, and the deleted value would resurface on
            // the sibling (issue #3523). StoreAdmittedEntry sets it aside
            // instead, and the relocation merges it into the leaf that now
            // declares the key under its original stamp.
            Dictionary<string, LwwValue<byte[]>>? stranded = null;
            StoreAdmittedEntry(key, tombstone, ref stranded);
            isDeleted = confirmedElsewhere is null || SettleWithDelete(key, confirmedElsewhere);
            if (deleteBeingLogged is not null)
            {
                if (deletesCrdt)
                    RememberDelete(new() { Kind = MutationKind.Delete, Key = key, Timestamp = stamp, DeleteScope = scope }, tombstone);
                deleteBeingLogged.Dispose();
            }

            if (stranded is not null)
            {
                relocatedSplit = await RelocateStrandedAsync(
                    stranded, isCrossShardMigration: false, completeInterruptedSplit: tracked);
            }
        }
        if (deleteEntry is { } appliedDelete)
        {
            MarkLiveAppendApplied(appliedDelete, deleteOffset);
        }
        if (isPrepared && !DeclaresKey(key))
            await TellNewLeafOfPreparesAsync([key]);
        RecordCommitStep("apply", applyStartTicks);

        LatticeMetrics.LeafTombstonesCreated.Add(1, LeafTreeTag(), LeafTenantTag());

        // step 3 (observer) - inside a commit-log scope.
        var observerStartTicks = Stopwatch.GetTimestamp();
        if (mutationObservers.HasObservers)
        {
            using (LatticeCommitLogContext.BeginScope())
            {
                await PublishDeleteAsync(key, tombstone);
            }
        }
        RecordCommitStep("observer", observerStartTicks);

        // Hand the projection-digest delta to the parent. See CommitSetAsync
        // for the coalescing, no-op, and byte-footprint fallback semantics.
        // The commit-step recorder attributes this hand-off alongside the wal,
        // apply, and observer stages.
        var digestStartTicks = Stopwatch.GetTimestamp();
        await PublishDigestUpwardAfterWriteAsync(relocatedSplit);
        RecordCommitStep("digest", digestStartTicks);

        // Best-effort policy trigger: a fresh tombstone may push the
        // leaf past the configured ratio / size thresholds. No-op when
        // both knobs hold their defaults.
        EvaluateCompactionTrigger();

        var split = SplitResult.Combine(recovered, relocatedSplit);
        if (isDeleted)
            return new LeafDeleteResult { Deleted = true, Split = split };
        var again = await DeleteCoreAsync(key, tracked, routing);
        return again with { Deleted = true, Split = SplitResult.Combine(split, again.Split) };
    }

    /// <inheritdoc />
    public async Task<LeafRangeDeletePage> DeleteRangeAndNextSiblingAsync(string startInclusive, string endExclusive, LatticePredicateNode? predicate = null)
    {
        var result = await DeleteRangeCoreAsync(startInclusive, endExclusive, predicate, WalRoutingStamp.Unstamped);
        return new LeafRangeDeletePage { Result = result, NextSibling = state.State.NextSibling, KeyRange = CurrentKeyRange() };
    }

    /// <inheritdoc />
    public async Task<LeafRangeDeletePage> DeleteRangeAndNextSiblingStampedAsync(
        string startInclusive,
        string endExclusive,
        LatticePredicateNode? predicate,
        WalRoutingStamp routing)
    {
        // Epic #5605, member 2: a fenced range-delete walk carries the tree's
        // range-delete generation from its open intent; the record is appended under
        // it, so the intent's close fences it. A walk with no generation goes
        // unstamped, as through the existing method. The admission mark is this
        // activation's own, as for every stamped method; a caller's is never used
        // (#5605 re-review of #5644, N-b).
        var result = await DeleteRangeCoreAsync(
            startInclusive, endExclusive, predicate, routing.IsSet ? StampedRouting(routing) : WalRoutingStamp.Unstamped);
        return new LeafRangeDeletePage { Result = result, NextSibling = state.State.NextSibling, KeyRange = CurrentKeyRange() };
    }

    public Task<RangeDeleteResult> DeleteRangeAsync(string startInclusive, string endExclusive, LatticePredicateNode? predicate = null) =>
        // Epic #5605, member 2 (S3, B2): a range delete reaching the leaf through an
        // existing method was admitted under no range-delete fence (replication
        // apply, a shadow forward, a gate-spanning fan-out, an older-build caller),
        // so its record is appended unstamped and reported, never under the leaf's
        // epoch alone.
        DeleteRangeCoreAsync(startInclusive, endExclusive, predicate, WalRoutingStamp.Unstamped);

    private async Task<RangeDeleteResult> DeleteRangeCoreAsync(
        string startInclusive,
        string endExclusive,
        LatticePredicateNode? predicate,
        WalRoutingStamp routing)
    {
        // Fast-path eligibility is a property of the predicate tree alone, so it
        // is loop-invariant across every row this call folds. Resolve it once
        // here rather than let each row re-walk the whole tree to rediscover it.
        var predicateFastPath = predicate is not null && LatticePredicateEvaluator.IsFastPathEligible(predicate.Value);

        await AwaitReplayBarrierAsync();

        EnsureInternalOrigin(LatticeOperation.RangeDelete);
        await ApplyDecidedBatchesAsync(startInclusive, endExclusive);
        var confirmedElsewhere = await ConfirmedElsewhereAsync(startInclusive, endExclusive);
        if (confirmedElsewhere is not null && predicate is not null)
        {
            throw MissingBeforeDeciding(confirmedElsewhere);
        }

        await ReadOwedBeforeDecidingAsync();
        // An old row of the next leaf's keys would end the walk here, and the delete would leave that leaf's keys (issue #7087).
        await CompareEndWithNextLeafAsync();
        using var _mutationScope = EnterMutationScope();
        await HandOnBeforePassingOnAsync();
        // A ranged walk cannot observe the upper bound. Probe separately so
        // the coordinator still stops at the right leaf, ignoring frame keys
        // removed from hydrated blocks earlier in this activation (#2841).
        var nowTicks = DateTimeOffset.UtcNow.Ticks;
        List<string>? keysToDelete = null;
        List<string>? newerCrdtKeys = null;

        // Keys past the range do not end the walk while a division that began inside
        // it is moving rows, lowest first: the moved ones are on the new sibling,
        // which the walk must still visit (#6968).
        var dividingInRange = HasInterruptedSplit
            && state.State.SplitKey is { } movingFrom
            && string.CompareOrdinal(movingFrom, endExclusive) < 0;

        // Nor do they if the leaf's own range ends inside the deleted one: they are rows it has given away and
        // not dropped yet (issue #7040), and the leaves that own the rest of the range come after it.
        var endsInRange = state.State.HighKeyExclusive is { } high && string.CompareOrdinal(high, endExclusive) < 0;
        var pastRange = !dividingInRange && !endsInRange && Cache.HasKeyAtOrAboveWithoutHydrating(endExclusive);

        // The next leaf has not said where it begins, so it may have keys of the range (issue #7087).
        pastRange &= !MayClaimKeysOfTheNextLeaf;

        // #6963: rows of slots a split or fold moved away are tombstoned like any other - the
        // migration's last drain may still carry them across - but their owner counts them, so
        // here they are reported apart. A row newer than a pinned stamp is not found: it stays.
        var sealedCount = state.State.MovedAwaySlots is { Length: > 0 } ? state.State.MovedAwayVirtualShardCount ?? 0 : 0;
        SortedDictionary<int, int>? sealedSlots = null;
        var pinnedStamp = LatticeHlcOverrideContext.Current;
        var uncounted = 0;
        foreach (var (key, lww) in Cache.EnumerateRange(startInclusive, endExclusive))
        {
            var isSealed = sealedCount > 0 && IsKeyMovedAway(key);
            if (isSealed && lww.IsTombstone)
            {
                (sealedSlots ??= []).TryAdd(ShardMap.GetVirtualSlot(key, sealedCount), 0);
            }

            if (!lww.IsTombstone && !lww.IsExpired(nowTicks))
            {
                // Predicate-filtered delete evaluates the predicate once,
                // here at write time, against the live value. The matched
                // keys are the only rows tombstoned and are recorded in the
                // WAL record / result so replay and replication reproduce
                // exactly this set without re-evaluating the predicate.
                if (predicate is { } pred && !LatticePredicateEvaluator.Matches(lww.Value, pred, predicateFastPath))
                    continue;
                var outlives = pinnedStamp is { } pinned && lww.Timestamp > pinned;
                if (pinnedStamp is { } sent && (outlives || _changesBeingLogged is { Count: > 0 }) && OutlivesWithOlderAmounts(key, lww, sent))
                {
                    outlives = true;
                    if (!isSealed)
                        (newerCrdtKeys ??= []).Add(key);
                }

                if (isSealed)
                {
                    var slot = ShardMap.GetVirtualSlot(key, sealedCount);
                    sealedSlots ??= [];
                    sealedSlots[slot] = sealedSlots.GetValueOrDefault(slot) + (outlives ? 0 : 1);
                    uncounted += outlives ? 0 : 1;
                }

                if (!outlives)
                    (keysToDelete ??= []).Add(key);
            }
        }

        foreach (var (key, batches) in confirmedElsewhere ?? [])
        {
            if (BringsValue(key, batches) && keysToDelete?.Contains(key) != true && !IsKeyMovedAway(key))
                (keysToDelete ??= []).Add(key);
        }

        if (keysToDelete is null)
        {
            // Nothing to delete on this leaf - skip the WAL append and every other
            // step. The delete then says nothing about this leaf's keys, here or in
            // another region. A write that comes after it is still above it.
            if (pinnedStamp is { } passed && passed > state.State.Clock)
                state.State.Clock = passed;
            return new RangeDeleteResult { Deleted = 0, PastRange = pastRange, SealedSlots = SealedSlotDeletes.From(sealedCount, sealedSlots), NewerCrdtKeys = newerCrdtKeys };
        }

        // step 0 (build) - HLC tick (or override), build tombstone, build
        // mutation envelope covering the whole range. The leaf does not
        // publish the per-range mutation - that's a shard-level concern -
        // but its WAL record lists the keys found here, and it is nothing but
        // the single deletes of these (issue #7057): whoever reads it, a leaf that
        // opens, a snapshot, a view or a peer, does what this leaf does now.
        // PublishVersionAdvance lifts Version[ReplicaId]
        // to the range tombstone's own stamp so the cache delta filter
        // delivers every fresh tombstone (see CommitSetAsync for the
        // full invariant).
        var stamp = AdvanceClockOrOverride();
        using var beingLogged = BeginLoggingDelete(startInclusive, endExclusive)!;
        var scope = ScopeOfRangeDelete(keysToDelete, confirmedElsewhere?.Values.SelectMany(static batches => batches));
        PublishVersionAdvance(stamp);
        var tombstone = LwwValue<byte[]>.Tombstone(stamp)
            with
            {
                OriginClusterId = LatticeOriginContext.Current,
                VectorClock = LatticeVectorClockContext.Current,
            };

        // Nearly always one record; a long list is spread over several. Each is logged and applied
        // like a delete of its own, so what is in the log and what the rows show agree in between.
        var writer = ResolveCommitLogWriter();
        Dictionary<string, LwwValue<byte[]>>? stranded = null;
        List<(WalRecord Record, long Offset)>? logged = null;
        List<string>? deleteAgain = null;
        foreach (var keys in WalRecordBuilder.ListsForDeleteRange(keysToDelete))
        {
            // step 1 (wal)
            var walStartTicks = Stopwatch.GetTimestamp();
            if (writer is not null)
            {
                // Stamp the leaf's owning chain-shard index; see SetAsync for the rationale.
                var entry = WalRecordBuilder.ForDeleteRange(
                    state.State.TreeId ?? string.Empty,
                    state.State.ShardIndex ?? 0,
                    startInclusive,
                    endExclusive,
                    tombstone,
                    keys) with { DeleteScope = scope };
                var offset = await (writer is IRoutingStampedCommitLogWriter routed
                    ? routed.AppendAsync(entry, routing, CancellationToken.None)
                    : writer.AppendAsync(entry));
                (logged ??= []).Add((entry, offset));
            }
            RecordCommitStep("wal", walStartTicks);

            // step 2 (apply) - tombstone every listed key with the same HLC.
            // A split that interleaved with the WAL append above may have moved
            // some of them, with their live values, to a new sibling; their
            // tombstones are relocated to the leaf that now declares them rather
            // than stored out of span, where the deleted values would resurface
            // (issue #3523). See the single-key delete for the full argument.
            RememberDelete(
                new()
                {
                    TreeId = state.State.TreeId ?? string.Empty,
                    Kind = MutationKind.DeleteRange,
                    Key = startInclusive,
                    EndExclusiveKey = endExclusive,
                    Timestamp = stamp,
                    MatchedKeys = keys,
                    DeleteScope = scope,
                },
                tombstone);
            foreach (var key in keys)
            {
                StoreAdmittedEntry(key, tombstone, ref stranded);
                if (confirmedElsewhere?.TryGetValue(key, out var batches) == true && !SettleWithDelete(key, batches))
                    (deleteAgain ??= []).Add(key);
                // Range tombstone has IsMigrated=false (default); merge
                // inside StoreEntry naturally clears any stale migration
                // marker - the flag rides with the value, not in a
                // side-channel map.
            }
        }

        beingLogged.Dispose();
        if (deleteAgain is not null)
        {
            // Not at this delete's stamp, which the value that has come is newer than.
            using var ownStamps = LatticeHlcOverrideContext.With(null);
            foreach (var key in deleteAgain)
                await DeleteCoreAsync(key, tracked: false, routing);
        }

        var applyStartTicks = Stopwatch.GetTimestamp();
        SplitResult? relocatedSplit = null;
        if (stranded is not null)
        {
            relocatedSplit = await RelocateStrandedAsync(stranded, isCrossShardMigration: false);
        }
        foreach (var (record, offset) in logged ?? [])
        {
            MarkLiveAppendApplied(record, offset);
        }
        RecordCommitStep("apply", applyStartTicks);

        LatticeMetrics.LeafTombstonesCreated.Add(keysToDelete.Count, LeafTreeTag(), LeafTenantTag());

        // No leaf-level observer publish for DeleteRange - the shard
        // coordinator publishes one per-shard mutation after the
        // chain walk completes. RecordCommitStep("observer", ...) is
        // skipped to avoid recording a zero-duration measurement that
        // would skew the histogram for the legitimate per-key emit
        // step on Set / Delete.

        // Hand the projection-digest delta (an XOR-fold over every tombstoned
        // key's contribution swap) to the parent. With the default coalescing
        // window this schedules or joins the delayed publish rather than
        // sending the cross-grain call inline. The same recorded step covers a
        // best-effort byte-footprint publish when there is no digest publish to
        // send. DeleteRange has no per-leaf observer step; see the comment
        // above.
        var digestStartTicks = Stopwatch.GetTimestamp();
        await PublishDigestUpwardAfterWriteAsync(relocatedSplit);
        RecordCommitStep("digest", digestStartTicks);

        // Best-effort policy trigger: range deletes can swing the
        // tombstone ratio sharply on a single leaf.
        EvaluateCompactionTrigger();

        return new RangeDeleteResult
        {
            Deleted = keysToDelete.Count - uncounted,
            SealedSlots = SealedSlotDeletes.From(sealedCount, sealedSlots),
            PastRange = pastRange,
            MatchedKeys = predicate is null ? null : keysToDelete,
            Split = relocatedSplit,
            NewerCrdtKeys = newerCrdtKeys,
        };
    }

    public async Task<int> CountAsync()
    {
        await AwaitReplayBarrierAsync();
        return await CountAsync(null, null);
    }

    public async Task<int> CountAsync(string? startInclusive, string? endExclusive) =>
        (await CountWithLinkAsync(startInclusive, endExclusive)).Count;

    private async Task<LeafCountPage> CountWithLinkAsync(string? startInclusive, string? endExclusive)
    {
        // Issue #6718: a count is a range read and walks cold leaves in sequence
        // exactly as a key or entry scan does, so it takes the same fast refusal
        // (issues #6523, #6691). Waiting a whole budget inline at each cold leaf
        // outlived the caller's response timeout on an empty range.
        await AwaitReplayBarrierAsync(refuseWhileParkedForPermit: true);
        await SettleRowsAboveRangeAsync();

        EnsureInternalOrigin(LatticeOperation.RangeRead);
        var nowTicks = DateTimeOffset.UtcNow.Ticks;
        var (outcomes, pendingKeys) = await SnapshotForRangeReadAsync(startInclusive, endExclusive);

        // #6966: a count over the half a division is moving needs the keys, to count one
        // that is on both leaves once.
        if (TryGetMovingHalf(endExclusive, out _, out _))
        {
            var (keys, link) = await GetKeysWithLinkAsync(startInclusive, endExclusive, null, null, null);
            return new LeafCountPage { Count = keys.Count, Link = link };
        }

        // Honor the in-progress split boundary exactly as GetKeysAsync
        // does. During CompleteSplitAsync the donor's NextSibling already
        // points at the new sibling (which holds the right half) while the
        // donor's own cache still holds those same rows; the right half is
        // not removed until later in the same activation. A secondary-silo
        // restart that interrupts the split persists this in-between state,
        // so a chain-walk counter (ShardRootGrain.CountAsync ->
        // SimpleSumCountAsync) would visit the right half on both leaves and
        // over-count. Skipping rows >= SplitKey while a split is in progress
        // makes the donor report only the keys it still owns.
        // The [startInclusive, endExclusive) bounds use the same Ordinal
        // comparison semantics as GetKeysAsync so a ranged count (the
        // aggregation-view group-value count over [ReservedFloor, null))
        // matches an equivalent ranged key enumeration exactly, without
        // materialising any keys across the wire.
        //
        // Bounded, windowed hydration. Two things are needed and only the pair
        // works (issue #2368):
        //
        //   * WINDOWS. The whole-cache view calls HydrateAll, which ends in
        //     DetachSnapshot and leaves every row resident for the life of the
        //     activation, forfeiting the cheap frame-only division for good.
        //
        //   * A CLIP. A single Cache.EnumerateRange over the caller's bounds is
        //     NOT enough, and for the dominant caller it does nothing at all.
        //     CountAsync() passes (null, null), so that range spans every block;
        //     HydrateRange then protects the whole span in its TrimToBudget
        //     call, so nothing is evictable and every block ends up resident at
        //     once. Since issue #2843 that no longer detaches the frame - a
        //     completed ranged hydration retains it so a division can still
        //     bisect - but a whole-span single window still pins the entire leaf
        //     resident for the life of the operation, defeating the residency
        //     bound exactly as before (the transient whole-leaf buffer of issue
        //     #2842). Converted in form, unchanged in resident cost. Walking
        //     budget-sized windows keeps the trim able to evict behind us, which
        //     is what stops the whole leaf ever being resident at once.
        //
        // Clipping each window to the caller's [start, end) is what keeps a
        // genuinely ranged count cheap rather than whole-leaf. Windows ascend
        // and are disjoint, and the fold is a counter, so the total is identical
        // to the one-pass walk this replaced.
        //
        // This matters here more than anywhere else on this surface, because
        // CountAsync is reached from ShardRootGrain's warm-up probe on the root
        // leaf and from the no-split-yet fast path in LatticeGrain.CountAsync -
        // both of which describe it in comments as "cheap", and both of which
        // therefore ran before any division could.
        // Issue #3918. This scan deliberately does NOT clip at an in-flight
        // division's SplitKey, and the reason is an invariant of the transfer
        // rather than a preference. CompleteSplitAsync drops each batch from
        // this leaf with RemoveTransferredRows, which is synchronous and
        // immediately follows the await on the sibling's MergeEntriesAsync, so
        // no turn can interleave between the sibling accepting a batch and this
        // leaf releasing it. A row this leaf STILL HOLDS at or above SplitKey is
        // therefore a row the sibling has not been confirmed to hold, and
        // hiding it reports a key that exists nowhere else as absent.
        //
        // The clip was there to stop a row being counted twice while it sat on
        // both leaves. It cannot do that without also hiding rows during the
        // whole prefix of a division that runs BEFORE the first batch moves -
        // SplitInFlight is persisted by SplitAsync, several awaits before
        // CompleteSplitAsync seeds the sibling at all - and a division left
        // interrupted (a crash, a deactivation, a WAL replay refused under the
        // permit saturation of #3905) makes that permanent. The reads then
        // complete normally and silently short, which is the symptom #3918 was
        // raised for and which #3915's ReadGapVectorIndexStore models.
        //
        // So the trade is a transient duplicate against a silent gap, and it is
        // not close. A duplicate here is the same LWW row observed on both
        // leaves for the span of one in-flight batch, and merging a row twice is
        // idempotent by construction in this store; a gap is unrecoverable
        // without an audit, because nothing throws and no result looks wrong.
        // GetStatsAsync, GetKeysAsync and GetEntriesAsync carry the same change
        // for the same reason and point back here.
        var scanStart = startInclusive;
        var scanEnd = endExclusive;
        var count = 0;
        foreach (var (windowStart, windowEnd) in Cache.GetFullScanWindowsWithoutHydrating())
        {
            if (scanEnd is not null && windowStart is not null &&
                string.CompareOrdinal(windowStart, scanEnd) >= 0)
                break;

            if (!OrdinalStrings.TryIntersectBounds(
                windowStart, windowEnd, scanStart, scanEnd, out var from, out var to))
                continue;

            // No per-row bound re-test. [from, to) already folds every bound
            // this scan has - scanStart carries startInclusive, scanEnd carries
            // endExclusive - and the enumerator is half-open over exactly that
            // window, so a row it yields has already satisfied both. Re-testing
            // them spent two ordinal comparisons per admitted row on answers
            // that cannot differ. The
            // sibling range delete in BPlusLeafGrain.Projection.cs already
            // carries its guards this way for the same reason.
            foreach (var (key, lww) in Cache.EnumerateRange(from, to))
            {
                if (pendingKeys.TryGetValue(key, out var pending))
                {
                    var status = ResolveReadOutcome(outcomes, pending.txid, pendingKeys.Count);
                    var visibility = AtomicVisibilityGate.ResolveKey(status, IsRecentlyTerminal(pending.txid), pending.value.IsTombstone || pending.value.IsExpired(nowTicks));
                    if (visibility == PendingReadOutcome.Hidden) continue;
                    if (visibility == PendingReadOutcome.SurfacePrepared)
                    {
                        count++;
                        continue;
                    }
                    // InFlight, Aborted, or already-terminal orphan - fall through to Entries
                    // (pre-saga visibility). See GetWithPendingAsync.
                }
                if (lww.IsTombstone || lww.IsExpired(nowTicks)) continue;
                count++;
            }
        }

        // Fresh committed pending keys that are NOT in Entries
        // (saga inserted a brand-new key) must also be counted.
        foreach (var (key, pending) in pendingKeys)
        {
            if (Cache.ContainsKey(key)) continue;
            if (endExclusive is not null &&
                string.Compare(key, endExclusive, StringComparison.Ordinal) >= 0)
                continue;
            if (startInclusive is not null &&
                string.Compare(key, startInclusive, StringComparison.Ordinal) < 0)
                continue;
            var status = ResolveReadOutcome(outcomes, pending.txid, pendingKeys.Count);
            if (AtomicVisibilityGate.ResolveKey(status, IsRecentlyTerminal(pending.txid), pending.value.IsTombstone || pending.value.IsExpired(nowTicks)) != PendingReadOutcome.SurfacePrepared) continue;
            count++;
        }

        return new LeafCountPage { Count = count, Link = CurrentReadLink() };
    }

    public async Task<LeafStats> GetStatsAsync()
    {
        await AwaitReplayBarrierAsync();
        // Its count adds up with those of the other leaves, so no key may count twice (issue #7087).
        await CompareEndWithNextLeafAsync();

        EnsureInternalOrigin(LatticeOperation.RangeRead);
        var nowTicks = DateTimeOffset.UtcNow.Ticks;
        var (outcomes, pendingKeys) = await SnapshotPendingForReadAsync();
        LeaveOutMovedKeys(pendingKeys);

        // Issue #3918: no clip at an in-flight division's SplitKey. The reason
        // is the transfer invariant CountAsync documents above - a row this leaf
        // still holds at or above SplitKey is one the sibling has not been
        // confirmed to hold, so hiding it under-reports rather than avoiding a
        // double-count.
        //
        // Walks in bounded key windows rather than over the whole-cache view,
        // for the reason ComputeFullProjectionHashFromState does: all three
        // accumulators are order-independent counters and the windows are
        // disjoint and exhaustive, so the totals are identical to the one-pass
        // walk this replaced. What changes is peak footprint - the whole-cache
        // view calls HydrateAll, which ends in DetachSnapshot and makes every
        // row resident for the life of the activation (issue #2368).
        var live = 0;
        var tombstones = 0;
        var stateBytes = 0L;
        foreach (var (windowStart, windowEnd) in Cache.GetFullScanWindowsWithoutHydrating())
        {
            foreach (var (key, lww) in Cache.EnumerateRange(windowStart, windowEnd))
            {
                if (pendingKeys.TryGetValue(key, out var pending))
                {
                    var status = ResolveReadOutcome(outcomes, pending.txid, pendingKeys.Count);
                    // Stats retain known tombstones, but not indeterminate candidates.
                    var visibility = AtomicVisibilityGate.ResolveKey(status, IsRecentlyTerminal(pending.txid), preparedHiddenByTombstoneOrExpiry: false);
                    if (visibility == PendingReadOutcome.Hidden) continue;
                    if (visibility == PendingReadOutcome.SurfacePrepared)
                    {
                        if (pending.value.IsTombstone || pending.value.IsExpired(nowTicks)) tombstones++;
                        else live++;
                        stateBytes += EntryStateBytes(key, pending.value.Value);
                        continue;
                    }
                    // InFlight, Aborted, or already-terminal orphan - fall through to Entries
                    // (pre-saga visibility). See GetWithPendingAsync.
                }
                if (lww.IsTombstone || lww.IsExpired(nowTicks)) tombstones++;
                else live++;
                stateBytes += EntryStateBytes(key, lww.Value);
            }
        }

        // Fresh committed pending keys not yet in Entries.
        foreach (var (key, pending) in pendingKeys)
        {
            if (Cache.ContainsKey(key)) continue;
            var status = ResolveReadOutcome(outcomes, pending.txid, pendingKeys.Count);
            if (AtomicVisibilityGate.ResolveKey(status, IsRecentlyTerminal(pending.txid), preparedHiddenByTombstoneOrExpiry: false) != PendingReadOutcome.SurfacePrepared) continue;
            if (pending.value.IsTombstone || pending.value.IsExpired(nowTicks)) tombstones++;
            else live++;
            stateBytes += EntryStateBytes(key, pending.value.Value);
        }

        return new LeafStats { LiveKeys = live, Tombstones = tombstones, StateBytes = stateBytes };
    }

    /// <summary>
    /// Approximate retained state byte footprint of a single leaf entry:
    /// the UTF-8 byte length of <paramref name="key"/> plus the stored
    /// value byte length. Feeds <see cref="LeafStats.StateBytes"/>;
    /// counts the logical key/value payload only and excludes per-entry
    /// CRDT metadata and persistence framing.
    /// </summary>
    private static long EntryStateBytes(string key, byte[]? value) =>
        System.Text.Encoding.UTF8.GetByteCount(key) + (value?.Length ?? 0);

    public Task<GrainId?> GetNextSiblingAsync() =>
        Task.FromResult(state.State.NextSibling);

    public async Task SetNextSiblingAsync(GrainId? siblingId)
    {
        using var routingMutation = EnterLeafRoutingMutation();
        _warmCacheTopologyChanged = true;
        // U9p step c2-iv-redux: serialise every public PersistAsync
        // site through the per-activation _splitGate. With
        // SetAsync / SetManyAsync / DeleteAsync marked
        // [AlwaysInterleave], the foreground split flow (which
        // already holds the gate via SplitIfNeededUnderGateAsync)
        // can release the activation turn at any of its cross-grain
        // awaits; without serialisation here, a sibling-pointer
        // update RPC from another leaf's split flow lands a
        // concurrent PersistAsync against the same row and the
        // loser of the etag CAS throws InconsistentStateException.
        // Mirrors c2-vi-followup's fix on BPlusInternalGrain.
        // The setter is [AlwaysInterleave] (issue #4919): a split calls it on
        // a neighbour while holding its own gate, so it waits only for this
        // leaf's gate, never for a turn suspended on the shard root.
        await _splitGate.WaitAsync().ConfigureAwait(true);
        try
        {
            state.State.NextSibling = siblingId;
            await PersistAsync();
        }
        finally
        {
            _splitGate.Release();
        }
    }

    public Task<GrainId?> GetPrevSiblingAsync() =>
        Task.FromResult(state.State.PrevSibling);

    public async Task SetPrevSiblingAsync(GrainId? siblingId)
    {
        using var routingMutation = EnterLeafRoutingMutation();
        _warmCacheTopologyChanged = true;
        // See SetNextSiblingAsync above for the gate rationale.
        await _splitGate.WaitAsync().ConfigureAwait(true);
        try
        {
            state.State.PrevSibling = siblingId;
            await PersistAsync();
        }
        finally
        {
            _splitGate.Release();
        }
    }

    /// <inheritdoc />
    public async Task SetBindingAsync(string treeId, int shardIndex)
    {
        // Keep both persistence boundaries and the birth pin before shard binding.
        await SetTreeIdAsync(treeId);
        await SetShardIndexAsync(shardIndex);
    }

    public async Task SetTreeIdAsync(string treeId)
    {
        using var routingMutation = EnterLeafRoutingMutation();
        _warmCacheTopologyChanged = true;
        await AwaitReplayBarrierAsync();

        // See SetNextSiblingAsync above for the gate rationale.
        var treeIdJustSet = false;
        var isNew = false;
        await _splitGate.WaitAsync().ConfigureAwait(true);
        try
        {
            if (state.State.TreeId is not null)
            {
                // A birth that is repeated: an earlier one may have stopped between the
                // tree id and the pins (issue #7008). Storing them again is a no-op once
                // they are there.
                if (!_birthPinOwed && !LatticeNewLeafIntentContext.IsFor(context.GrainId)) return;
                treeIdJustSet = true;
            }
            else
            {
                _metricTreeId = await optionsResolver.ResolveMetricTreeIdAsync(treeId);
                var prevTreeId = state.State.TreeId;
                state.State.TreeId = treeId;
                isNew = !state.RecordExists;
                try
                {
                    await PersistAsync();
                    treeIdJustSet = true;
                }
                catch
                {
                    // Class B revert: a thrown WriteStateAsync leaves the
                    // in-memory TreeId set while storage stays null. The
                    // idempotency guard above would then short-circuit every
                    // retry from this activation, permanently divorcing the
                    // leaf's in-memory tree id from storage. Roll back the
                    // in-memory assignment so the next call retries the persist.
                    state.State.TreeId = prevTreeId;
                    throw;
                }
            }
        }
        finally
        {
            _splitGate.Release();
        }

        // Birth seam (root / bulk-load leaf): durably seed a Zero "block" pin
        // BEFORE the shard-root's follow-up MergeEntriesAsync makes this leaf's
        // data reachable in the WAL, so a forward trim driver cannot trim past
        // the leaf's un-materialised frontier in the pre-first-checkpoint
        // window. Idempotent; throws when the pin cannot be stored. Runs outside
        // the split gate so the durable pin RPC does not extend the gate hold.
        if (treeIdJustSet)
        {
            await SeedDurableMaterialiserBlockPinAsync();
            // After the pin: a trim decided before it can then end no higher than this. A repeated
            // birth, or a leaf that only lost its tree id, may have records of its own already.
            if (isNew)
                await NoteLogEndsAtBirthAsync(treeId);
            // Activation ran before birth supplied the tree id. Arm progress
            // now, without waiting for the checkpoint the timer must earn.
            await EnsureCoverageLagTimerAsync();
        }
    }

    /// <summary>
    /// Returns this leaf's tree id. <b>Metadata, deliberately NOT gated on the
    /// replay</b> (issue #2871 acceptance criterion 2): the tree id is persisted
    /// grain state that the replay neither reads nor writes, so waiting on the
    /// replay would buy no correctness and would recreate the wedge this issue
    /// removes - this is the probe the WAL GC blocked-leaf reactivation sweep
    /// (issues #2768 / #2870) uses to reach a leaf whose replay cannot complete.
    /// </summary>
    /// <remarks>
    /// The <see cref="EnsureReplayStarted"/> call is a deliberate side effect on a
    /// getter and is the point of the call from the sweep's perspective. The
    /// sweep's remedy is that the leaf REPAIRS ITSELF; the probe merely causes it.
    /// Rearming here is what makes a touch work on a leaf whose previous replay
    /// faulted or was cancelled, without which the sweep would deliver its probe
    /// successfully - flipping <c>undelivered</c> to <c>completed</c> - while
    /// <c>healed</c> stayed at zero forever. It is non-blocking and non-throwing,
    /// so it cannot make this getter slow or fail.
    /// </remarks>
    public Task<string?> GetTreeIdAsync()
    {
        EnsureReplayStarted();
        return Task.FromResult(state.State.TreeId);
    }

    /// <summary>
    /// Persists the logical chain-shard index this leaf belongs to - the
    /// <c>shardIndex</c> half of the owning shard root's
    /// <c>{treeId}/{shardIndex}</c> grain key. Idempotent: a later call is a
    /// no-op once the slot has been seeded. The persisted value is stamped onto
    /// every mutation the leaf commits to the WAL and consulted at activation
    /// time to filter out records authored by sibling chain shards sharing a WAL
    /// partition. The core of the leaf's binding calls; not a grain call.
    /// </summary>
    internal async Task SetShardIndexAsync(int shardIndex)
    {
        using var routingMutation = EnterLeafRoutingMutation();
        _warmCacheTopologyChanged = true;
        await AwaitReplayBarrierAsync();

        // See SetNextSiblingAsync above for the gate rationale.
        await _splitGate.WaitAsync().ConfigureAwait(true);
        try
        {
            // Idempotent: skip the persist if the slot is already seeded.
            // The shard-root coordinator calls this once per leaf-create
            // alongside SetTreeIdAsync; a re-call (e.g. from a defensive
            // re-seed in a future code path) must not silently overwrite
            // the persisted value, both because the value is immutable
            // for a leaf's lifetime and because the writer would
            // otherwise pay an extra WriteStateAsync round-trip on every
            // shard-root activation that walks its leaves.
            if (state.State.ShardIndex is not null) return;
            var prevShardIndex = state.State.ShardIndex;
            state.State.ShardIndex = shardIndex;
            try
            {
                await PersistAsync();
            }
            catch
            {
                // Class B revert: see SetTreeIdAsync above. Without this,
                // the activation stamps ShardIndex on every foreground
                // commit while every peer (or a future reactivation) still
                // sees a null slot, and the replay-time ownership filter on
                // the cross-shard fanout regression gate silently drops the
                // legitimate records.
                state.State.ShardIndex = prevShardIndex;
                throw;
            }
        }
        finally
        {
            _splitGate.Release();
        }
    }

    public async Task SetKeyRangeAsync(string? lowKeyInclusive, string? highKeyExclusive)
    {
        using var routingMutation = EnterLeafRoutingMutation();
        _warmCacheTopologyChanged = true;
        await AwaitReplayBarrierAsync();

        // See SetNextSiblingAsync above for the gate rationale.
        await _splitGate.WaitAsync().ConfigureAwait(true);
        try
        {
            // Idempotent on the low bound: every legitimate caller
            // (CompleteSplitAsync stamping a freshly-created sibling)
            // passes a non-null splitKey as the low bound, so a non-null
            // persisted LowKeyInclusive is the unambiguous "already
            // seeded" sentinel. Donors never call this - they update
            // their own HighKeyExclusive directly inside CompleteSplitAsync
            // when narrowing their own range to the split key.
            if (state.State.LowKeyInclusive is not null) return;
            var prevLowKey = state.State.LowKeyInclusive;
            var prevHighKey = state.State.HighKeyExclusive;
            state.State.LowKeyInclusive = lowKeyInclusive;
            SetHighKeyExclusive(highKeyExclusive);
            try
            {
                await PersistAsync();
            }
            catch
            {
                // Class B revert: see SetTreeIdAsync above. Both fields
                // are restored together because the guard short-circuits
                // on LowKeyInclusive alone - leaving the in-memory range
                // even partially seeded would re-route range scans against
                // a topology storage never accepted.
                state.State.LowKeyInclusive = prevLowKey;
                SetHighKeyExclusive(prevHighKey);
                throw;
            }
        }
        finally
        {
            _splitGate.Release();
        }
    }

    /// <summary>
    /// Moves the saga shadow markers, and the isolation of the prepared buckets, that
    /// cover <paramref name="rows"/> to the appended leaf of
    /// <paramref name="targets"/> that will receive each row (issue #5755). The
    /// steady state - no marker and no prepared bucket here - returns on two checks
    /// without allocating or calling anything; otherwise one marker call per saga per
    /// destination that holds a covered key.
    /// </summary>
    private async Task TransferShadowMarkersToGraftAsync(List<LwwEntry> rows, List<GraftEntry> targets)
    {
        if (!HasMarkers && _pendingTx is not { Count: > 0 })
            return;

        var byTarget = new Dictionary<GrainId, List<string>>();
        foreach (var row in rows)
        {
            // Ascending separators, every row at or above the first: the owner is
            // the last target whose separator is at or below the key, as the graft's
            // relocation routes it.
            var owner = targets[0].LeafId;
            for (var i = 1; i < targets.Count; i++)
            {
                if (string.CompareOrdinal(row.Key, targets[i].SeparatorKey) < 0)
                    break;
                owner = targets[i].LeafId;
            }

            if (!byTarget.TryGetValue(owner, out var keys))
                byTarget[owner] = keys = [];
            keys.Add(row.Key);
        }

        foreach (var (target, keys) in byTarget)
        {
            await TransferShadowMarkersToSiblingAsync(grainFactory.GetGrain<IBPlusLeafGrain>(target), keys);
        }
    }

    /// <inheritdoc />
    public async Task<LeafNarrowResult> CopyRowsForBulkLoadAsync()
    {
        await AwaitReplayBarrierAsync();
        EnsureInternalOrigin(LatticeOperation.RangeRead);
        var partitionCount = Math.Max(1, (await GetOptionsAsync()).WalPartitions);
        await CatchUpBeforeFrontierReadAsync();

        // Issue #5766: the frontier and the rows are read in one synchronous step,
        // frontier first, so every record at or below it is in the rows and every
        // record this leaf has not applied lies above it.
        var frontier = new long[partitionCount];
        for (var p = 0; p < frontier.Length; p++)
            frontier[p] = GetCurrentCheckpointForPartition(p);

        return new LeafNarrowResult { Rows = CopyRowsAtOrAbove(string.Empty), ReadFrontier = frontier };
    }

    /// <summary>
    /// Replays this leaf up to the WAL head before a bulk load reads its rows and
    /// frontier (issue #6160), so the leaves the load births start near the head
    /// rather than at this leaf's stale checkpoint. A bulk append gets the same
    /// catch-up from the shard root, which drives the rightmost leaf before it
    /// reads the append tail; it is never run inside NarrowHighKeyAsync, where it
    /// would reorder the frontier read against the rows the narrow relocates.
    /// </summary>
    /// <remarks>
    /// The graft caps the birth hint at this frontier (issues #5752, #5766): a
    /// record of the relocated range that this leaf has not applied must lie
    /// above it, or no leaf ever applies it. Without a catch-up the frontier is
    /// wherever this leaf last replayed, which for a leaf that serves only live
    /// writes is far behind the head, and the cap then holds every born leaf
    /// there, so the cold replay each one owes grows with the WAL. Catching up
    /// first bounds that replay by what the WAL gained during the load itself.
    /// <para>
    /// This reuses the starvation drive, which is permit-gated, budget-bounded and
    /// idempotent, and keeps the frontier's meaning: every record the replay
    /// reached is applied, and the checkpoint stays clamped behind unresolved
    /// prepares. It is best-effort. A drive that is refused, times out, is already
    /// running or finds the projection stale leaves the frontier where it was,
    /// which is the conservative cap this method only ever raises.
    /// </para>
    /// </remarks>
    private async Task CatchUpBeforeFrontierReadAsync()
    {
        try
        {
            await DriveStarvedCheckpointAsync(StarvationDriveOrigin.WalGcSweep);
        }
        catch (LeafProjectionStaleException)
        {
        }
    }

    private bool WouldNarrowHighKey(string highKeyExclusive) =>
        state.State.HighKeyExclusive is not { } high || string.CompareOrdinal(high, highKeyExclusive) > 0;

    /// <summary>
    /// The leaf behind this one unless it is <paramref name="named"/>. An interrupted division
    /// counts: completing it links its new half behind this leaf (issue #7090).
    /// </summary>
    private GrainId? SuccessorOtherThan(GrainId named)
    {
        var successor = HasInterruptedSplit ? state.State.SplitSiblingId : state.State.NextSibling;
        return successor == named ? null : successor;
    }

    /// <inheritdoc />
    public async Task<LeafNarrowResult?> NarrowHighKeyAsync(
        string highKeyExclusive,
        GrainId? nextSibling = null,
        List<GraftEntry>? relocationTargets = null)
    {
        using var routingMutation = EnterLeafRoutingMutation();
        _warmCacheTopologyChanged = true;
        await AwaitReplayBarrierAsync();
        ArgumentNullException.ThrowIfNull(highKeyExclusive);

        // Issue #5706: the graft captured the appended leaves' birth hint before it
        // called here, so every commit this leaf admitted before now may hold a
        // record below the hint. Each must have applied before the bound narrows,
        // or a death in between leaves its record unapplied by every leaf. Drained
        // outside the split gate, which a mutation may itself be waiting for, and
        // only when this call would narrow: a leaf a first attempt already narrowed
        // forwards every later out-of-span write, so it has nothing to wait for.
        // A slow commit never fails a bulk chunk (review B1 of #5702). When the drain
        // misses its deadline, a graft that attaches only at the end is told of no
        // frontier, so its leaves take no hint and read those records from the log's
        // start. The leaf narrows all the same: the new leaves would otherwise miss rows
        // without knowing it (issue #7149). A commit that applies later is stored on the
        // leaf that has its key by then. An older shard root gets null, and links
        // without narrowing.
        var onlyAtEnd = nextSibling is not null && relocationTargets is [{ AttachOnlyAtEnd: true }, ..];
        var drained = false;
        if (WouldNarrowHighKey(highKeyExclusive))
        {
            drained = await DrainMutationsAdmittedBeforeAsync(allowance: 0);
            if (!drained && !onlyAtEnd)
            {
                return null;
            }
        }

        var partitionCount = drained ? Math.Max(1, (await GetOptionsAsync()).WalPartitions) : 0;

        // See SetNextSiblingAsync above for the gate rationale.
        await _splitGate.WaitAsync().ConfigureAwait(true);
        try
        {
            if (state.State.LowKeyInclusive is { } low && string.CompareOrdinal(highKeyExclusive, low) <= 0)
            {
                throw new InvalidOperationException(
                    $"Leaf {context.GrainId} cannot narrow its high bound to '{highKeyExclusive}', which is at or "
                    + $"below its low bound '{low}'.");
            }

            if (onlyAtEnd && SuccessorOtherThan(nextSibling!.Value) is { } successor)
            {
                return new LeafNarrowResult { Successor = successor };
            }

            // Narrows only, so a re-driven graft converges rather than widening a
            // bound a later graft has already narrowed further.
            var prevHighKey = state.State.HighKeyExclusive;
            var prevNext = state.State.NextSibling;
            var narrow = WouldNarrowHighKey(highKeyExclusive);
            if (narrow && !drained && !onlyAtEnd)
            {
                // The drain missed its deadline, or a widening (a reclaim absorbing a
                // neighbour) ran between the check above and the gate.
                return null;
            }

            // Issue #5654: the successor is linked in the same persist that narrows
            // the bound. A write for a key at or above the bound that still routes
            // here then forwards to the leaf that declares it from the moment this
            // leaf stops declaring it, instead of failing open onto this leaf
            // outside its span, where no read reaches it.
            var link = nextSibling is { } next && !Equals(prevNext, next);

            // Issue #5752: how far this leaf has replayed, read in the same
            // synchronous step that narrows it. Before the narrow its replay applies
            // every record of the range, so each one it has not applied lies above
            // this frontier; after it, a replay skips them as out of span but still
            // advances past them, which is why the frontier is never read later (and
            // why a call that finds the leaf already narrowed reports none).
            long[]? frontier = null;
            if (narrow && drained)
            {
                frontier = new long[partitionCount];
                for (var p = 0; p < frontier.Length; p++)
                    frontier[p] = GetCurrentCheckpointForPartition(p);
            }

            if (narrow || link)
            {
                if (narrow)
                {
                    SetHighKeyExclusive(highKeyExclusive);
                    RecordPreparesOutsideSpan();
                }
                if (link)
                    state.State.NextSibling = nextSibling;
                try
                {
                    await PersistAsync();
                }
                catch
                {
                    // Class B revert, as SetKeyRangeAsync reverts.
                    SetHighKeyExclusive(prevHighKey);
                    state.State.NextSibling = prevNext;
                    throw;
                }
            }

            // Issue #5610: a copy of every row at or above the bound, tombstones
            // included, for the graft to relocate into the leaf that declares it.
            // The rows stay here until the graft has delivered them and drops
            // exactly those rows (DropRelocatedRowsAsync), so a relocation that
            // fails, or a shard root that dies before it, loses nothing: the
            // re-driven graft is handed the same rows again. Outside the declared
            // span they are invisible to range-routed reads in the meantime.
            var rows = CopyRowsAtOrAbove(state.State.HighKeyExclusive!);

            // Issue #5755: each destination receives the read gates of the rows it
            // is about to be handed before the graft merges them there, as a split
            // and a span forward install them, so no instant exists at which a
            // relocated row is readable without its gate.
            if (relocationTargets is { Count: > 0 } && rows.Count > 0)
            {
                await TransferShadowMarkersToGraftAsync(rows, relocationTargets);
            }

            return new LeafNarrowResult { Rows = rows, ReadFrontier = frontier };
        }
        finally
        {
            _splitGate.Release();
        }
    }

    /// <inheritdoc />
    public async Task DropRelocatedRowsAsync(Dictionary<string, HybridLogicalClock> relocated)
    {
        using var routingMutation = EnterLeafRoutingMutation();
        await AwaitReplayBarrierAsync();
        ArgumentNullException.ThrowIfNull(relocated);

        await _splitGate.WaitAsync().ConfigureAwait(true);
        try
        {
            // Only a row this leaf no longer declares, and only at the exact stamp
            // it was handed back with: a row rewritten since, or one inside the
            // span, is not the relocated row and stays.
            List<(string Key, LwwValue<byte[]> Row)>? dropped = null;
            foreach (var (key, stamp) in relocated)
            {
                if (!DeclaresKey(key)
                    && Cache.TryGetRow(key, out var current)
                    && current.Timestamp == stamp)
                {
                    RemoveEntry(key);
                    (dropped ??= []).Add((key, current));
                }
            }

            if (dropped is null)
                return;

            BumpLocalRevision();

            // Persisted, as the split persists after removing the rows it moved
            // ("leaf.split.persist-final"): the graft completes once this returns,
            // so a drop that lived only in this activation's memory would come back
            // with a snapshot captured before it, outside the declared span, where
            // nothing drops it again and counts and scans include it twice.
            try
            {
                await PersistAsync();
            }
            catch
            {
                // Class B revert: the graft is still owed, and its resume hands
                // these rows back again.
                // Only where nothing has taken the key's place since: a write stored
                // over it during the persist is the newer row and stays.
                foreach (var (key, row) in dropped)
                {
                    if (!Cache.TryGetRow(key, out _))
                        StoreEntry(key, row);
                }
                BumpLocalRevision();
                throw;
            }
        }
        finally
        {
            _splitGate.Release();
        }
    }

    /// <summary>
    /// Returns a copy of every row whose key sorts at or above
    /// <paramref name="keyInclusive"/>, tombstones included, preserving each
    /// row's stamp and metadata (issue #5610). Removes nothing.
    /// </summary>
    private List<LwwEntry> CopyRowsAtOrAbove(string keyInclusive)
    {
        List<LwwEntry>? rows = null;
        foreach (var (key, lww) in Cache.EnumerateRange(keyInclusive, null))
        {
            (rows ??= []).Add(new LwwEntry(key, lww, Cache.GetMergeMode(key)) { DeletedUpTo = DeletedUpTo(key, lww) });
        }

        return rows ?? [];
    }
    /// <inheritdoc />
    public Task<LeafChainLink> GetKeyRangeAndNextSiblingAsync() =>
        Task.FromResult(CurrentOwnRowsLink());

    /// <inheritdoc />
    public Task<LeafPrevChainLink> GetKeyRangeAndPrevSiblingAsync() =>
        Task.FromResult(new LeafPrevChainLink
        {
            KeyRange = CurrentKeyRange(),
            PrevSibling = state.State.PrevSibling,
            DividedInto = LastDivisionSibling,
            Dividing = LastDivisionSibling is not null && HasInterruptedSplit,
            SinceDivision = LastDivisionSibling is not null ? Stopwatch.GetElapsedTime(_lastDivided) : default,
        });

    /// <summary>The right sibling when the last division created it, else <see langword="null"/>.</summary>
    private GrainId? LastDivisionSibling =>
        state.State.SplitSiblingId is { } sibling && state.State.NextSibling == sibling ? sibling : null;

    private LeafKeyRange CurrentKeyRange() => new()
    {
        LowKeyInclusive = state.State.LowKeyInclusive,
        HighKeyExclusive = state.State.HighKeyExclusive,
    };

    public async Task SetCheckpointOffsetHintsAsync(long[] offsetsByPartition)
    {
        await AwaitReplayBarrierAsync();

        ArgumentNullException.ThrowIfNull(offsetsByPartition);

        // Apply one hint per WAL partition under that partition's apply-offset
        // scope so the per-partition clamp targets the right offset space.
        //
        // The scope is opened HERE, inside the callee, and that is the whole
        // point of the signature. The removed singular form took only an offset
        // and let the callee resolve its partition from
        // LatticeApplyOffsetContext.CurrentPartition ?? 0; that context is an
        // AsyncLocal and does not flow across an Orleans grain call, so the
        // scope was always absent at the callee and every hint silently landed
        // on partition 0 (issue #2699). Carrying the partition in the argument
        // is what makes the scoping something the caller cannot fail to supply.
        //
        // Routes through ApplyCheckpointHintAsync, the shared hint seam, so the
        // unresolved-prepare clamp is honoured AND a hint that no longer moves
        // this leaf forward is dropped before it reaches
        // ILeafProjection.SetCheckpointOffsetAsync. That seam REJECTS a
        // backward move by throwing rather than absorbing it, and this callee
        // is not always fresh: a split retry re-sends the heads captured at the
        // original split to a sibling that has since applied past them (issue
        // #3360).
        for (var p = 0; p < offsetsByPartition.Length; p++)
        {
            NoteHintAtUncoveredPartition(p, offsetsByPartition[p]);
            await ApplyCheckpointHintAsync(p, offsetsByPartition[p]);
        }

        _birthHintAwaitedUntil = 0;
    }

    public async Task InitializeSiblingAsync(SiblingInitialization init)
    {
        var bornHere = false;
        using var routingMutation = EnterLeafRoutingMutation();
        _warmCacheTopologyChanged = true;

        // #6166: a birth's phases, by kind, so what grows with the tree can be told apart.
        var birthKind = init.SplitBirth ? "leaf.birth.split" : "leaf.birth.append";
        var birthStarted = AwaitDiagnostics.Enabled ? Stopwatch.GetTimestamp() : 0L;
        var birthPhase = birthStarted;
        await AwaitReplayBarrierAsync();
        birthPhase = BirthPhaseMark(birthKind, ".barrier", birthPhase);

        // Batched birth-time seeding for a freshly created split sibling.
        // Collapses the five separate gated setter RPCs (tree id, shard
        // index, key range, next/prev sibling pointers) the donor used to
        // issue serially into one gate acquire and one PersistAsync, and
        // additionally seeds the donor's moved-away seal, which never had a
        // setter of its own (issue 3121).
        // Preserves each setter's idempotent semantics: the write-once
        // slots (tree id, shard index, key-range low bound) are skipped
        // when already seeded, so a recovery-path re-call against a
        // partially-seeded sibling is safe. The seal is unioned rather than
        // write-once for the same reason, stated at its own site below.
        await _splitGate.WaitAsync().ConfigureAwait(true);
        birthPhase = BirthPhaseMark(birthKind, ".gate", birthPhase);
        try
        {
            // Snapshot the pre-seed values so a thrown PersistAsync can
            // revert the whole batch together (Class B revert; see the
            // individual setters for the per-slot rationale). Reverting
            // all-or-nothing matches the persist being all-or-nothing.
            var prevTreeId = state.State.TreeId;
            var prevShardIndex = state.State.ShardIndex;
            var prevLowKey = state.State.LowKeyInclusive;
            var prevHighKey = state.State.HighKeyExclusive;
            var prevNext = state.State.NextSibling;
            var prevPrev = state.State.PrevSibling;
            var prevMovedSlots = state.State.MovedAwaySlots;
            var prevMovedVsc = state.State.MovedAwayVirtualShardCount;
            var prevParent = state.State.ParentId;
            var prevParentAwaitsLink = _birthParentAwaitsLink;
            var prevReadPositions = state.State.BirthReadPositions;
            var prevLogEnds = state.State.LogEndsAtBirth;
            var prevOpenBatches = state.State.BatchesOpenAtBirth;
            var (prevSettledRow, prevSettled, prevOpenAtBirth) = (state.State.SettledAtBirth, _settledAtBirth, _openAtBirth);
            var prevBirthHints = _birthHints;

            // #5837, P1: this call performs the birth only if it seeds the unseeded range.
            bornHere = state.State.LowKeyInclusive is null && init.LowKeyInclusive is not null;
            AdoptBatchesOpenElsewhere(init.BatchesOpenElsewhere, init.BatchesOpenAtBirth);
            AdoptSettledChangesAtBirth(init);
            var changed = false;

            // Tree id: write-once.
            if (state.State.TreeId is null && init.TreeId is not null)
            {
                _metricTreeId = await optionsResolver.ResolveMetricTreeIdAsync(init.TreeId);
                state.State.TreeId = init.TreeId;
                changed = true;
            }

            // Shard index: write-once.
            if (state.State.ShardIndex is null && init.ShardIndex is { } shardIndex)
            {
                state.State.ShardIndex = shardIndex;
                changed = true;
            }

            // Key range: the low bound is the seeded sentinel (every
            // legitimate sibling-birth caller passes a non-null low
            // bound). Both bounds move together so a range scan never
            // observes a half-seeded range.
            if (state.State.LowKeyInclusive is null)
            {
                state.State.LowKeyInclusive = init.LowKeyInclusive;
                SetHighKeyExclusive(init.HighKeyExclusive);
                changed = true;
            }

            // #7003: with the range, so that it is stored before the first moved row is appended.
            if (bornHere && init is { SplitBirth: true, ReadPositionsAtBirth: { } readFrom })
            {
                state.State.BirthReadPositions = [.. readFrom];
                changed = true;
            }

            if (bornHere)
            {
                _birthHints = init.WalHeadsAtBirth is { } hints ? [.. hints] : null;
            }

            if (bornHere && init.LogEndsAtBirth is { } logEnds)
            {
                state.State.LogEndsAtBirth = [.. logEnds];
                changed = true;
            }

            if (bornHere && init.SettledAtBirth is { } settledAtBirth)
            {
                state.State.SettledAtBirth = [.. settledAtBirth];
                AdoptSettledAtBirth(settledAtBirth, Named(init.BatchesOpenAtBirth));
                TakeInPreparesBeforeBirth(settledAtBirth, init.BatchesOpenAtBirth);
                TakeInPreparesBeforeBirth(init.CarriedPreparesUpTo, init.BatchesOpenAtBirth);
                changed = true;
            }
            else if (!bornHere)
            {
                changed |= ForgetSettledAtBirthUnlessNamed(init.BatchesOpenAtBirth);
            }

            if (bornHere && init.BatchesOpenAtBirth is { } openBatches)
            {
                state.State.BatchesOpenAtBirth = [.. openBatches];
                changed = true;
            }

            if (bornHere && NamesForRow(init) is { } named)
            {
                state.State.SettledChangesAtBirth = named;
                changed = true;
            }

            if (bornHere && init.DividesOnAfterMerge)
            {
                state.State.DividesOnAfterMerge = true;
                changed = true;
            }

            // Sibling pointers: a division sets them only with the range, in the same write
            // (issue #7084). A resumed one seeds the leaf again, and by then it may have
            // divided or have had a leaf attached behind it: the neighbour it was born with
            // would take that leaf out of the chain. A repeated bulk append may still move
            // the neighbours of a leaf it has not attached yet, unless that leaf has divided.
            var keepsNeighbours = state.State.SplitSiblingId is not null || (init.SplitBirth && prevLowKey is not null);
            if (!keepsNeighbours && !Equals(state.State.NextSibling, init.NextSibling))
            {
                state.State.NextSibling = init.NextSibling;
                changed = true;
            }
            if (!keepsNeighbours && !Equals(state.State.PrevSibling, init.PrevSibling))
            {
                state.State.PrevSibling = init.PrevSibling;
                changed = true;
            }

            // Parent (#6944): write-once, so a resumed split never undoes a re-parent.
            if (state.State.ParentId is null && init.ParentId is { } birthParent)
            {
                state.State.ParentId = birthParent;
                _birthParentAwaitsLink = true;
                changed = true;
            }

            // The donor's moved-away seal. Unioned rather than assigned, so seeding
            // is monotonic: a seal is sticky by design, and a re-call against a
            // partially seeded sibling must never drop a slot. The donor keeps its
            // own seal - this is a copy, not a move.
            //
            // Deliberately NOT gated on the write-once test the range uses. A
            // freshly minted sibling has no seal, so the two agree in the universal
            // case; but where they differ - a sibling that has somehow already been
            // sealed - the write-once rule would silently discard the donor's seal,
            // which is the very defect this seeding exists to close. Issue 3121.
            if (MovedAwaySealInheritance.TryInherit(
                    state.State.MovedAwaySlots,
                    state.State.MovedAwayVirtualShardCount,
                    init.MovedAwaySlots,
                    init.MovedAwayVirtualShardCount,
                    out var inheritedSlots,
                    out var inheritedVsc))
            {
                // Copy when the adopted array is the sender's own instance. The core
                // is a pure function and hands the donor's array straight back on the
                // universal path, which is right for a core but wrong to retain here:
                // this array becomes durable state, and a co-located donor's
                // [Immutable] payload is handed over without a deep copy, so
                // retaining it would alias two leaves' persisted state to one array.
                // That is the same ingress rule TrackedCrdtCarrierExemptions records,
                // and ImmutableGrainBoundaryContractTests enforces it.
                //
                // The union path already built a fresh array, so it is not copied
                // again, and an unsealed donor never reaches here at all. The cost is
                // therefore one small copy per split of a sealed leaf.
                state.State.MovedAwaySlots = ReferenceEquals(inheritedSlots, init.MovedAwaySlots)
                    ? inheritedSlots!.AsSpan().ToArray()
                    : inheritedSlots;
                state.State.MovedAwayVirtualShardCount = inheritedVsc;
                changed = true;
            }

            // The donor's clock (issue #4522): every stamp this sibling mints
            // must be above every stamp the donor minted, so a write it accepts
            // after a saga prepared one of its keys on the donor is stamped above
            // that prepare. A merge only advances the clock, so it needs no
            // revert if the persist below fails.
            if (init.DonorClock.CompareTo(state.State.Clock) > 0)
            {
                state.State.Clock = HybridLogicalClock.Merge(state.State.Clock, init.DonorClock);
                changed = true;
            }

            // The donor's applied-terminal witnesses for the keys this sibling
            // receives (issue #4545). A union, like the clock, so it needs no
            // revert if the persist below fails: a witness for a key that has no
            // row here yet claims nothing a later row from the donor contradicts.
            if (AdoptTerminalWitnesses(init.TerminalWitnesses))
            {
                changed = true;
            }

            birthPhase = BirthPhaseMark(birthKind, ".state", birthPhase);
            if (changed)
            {
                // A split sibling is a topology seed: an unbound donor (#1744) mints
                // it with TreeId null and no row, then moves entries onto it, so the
                // #4419 rowless-unbound persist refusal must not apply here.
                _seedingSibling = true;
                try
                {
                    await PersistAsync();
                    birthPhase = BirthPhaseMark(birthKind, ".persist", birthPhase);
                }
                catch
                {
                    state.State.TreeId = prevTreeId;
                    state.State.ShardIndex = prevShardIndex;
                    state.State.LowKeyInclusive = prevLowKey;
                    SetHighKeyExclusive(prevHighKey);
                    state.State.NextSibling = prevNext;
                    state.State.PrevSibling = prevPrev;
                    state.State.MovedAwaySlots = prevMovedSlots;
                    state.State.MovedAwayVirtualShardCount = prevMovedVsc;
                    state.State.ParentId = prevParent;
                    _birthParentAwaitsLink = prevParentAwaitsLink;
                    state.State.BirthReadPositions = prevReadPositions;
                    state.State.LogEndsAtBirth = prevLogEnds;
                    state.State.BatchesOpenAtBirth = prevOpenBatches;
                    (state.State.SettledAtBirth, _settledAtBirth, _openAtBirth) = (prevSettledRow, prevSettled, prevOpenAtBirth);
                    _birthHints = prevBirthHints;
                    throw;
                }
                finally
                {
                    _seedingSibling = false;
                }
            }
        }
        finally
        {
            _splitGate.Release();
        }

        // #5837, P1-P3: a split's own birth, once its persist landed, proves this
        // activation reachable: its donor's chain reaches it, and the link follows.
        if (bornHere && init.SplitBirth && IsPreArmGateOpen())
        {
            ProveReachableAtSplitBirth();
            if (init.SpanGeneration > 0 && init.SpanShard >= 0)
            {
                _spanRouting = WalRoutingStamp.ForShardRoot(init.SpanShard, init.SpanGeneration);
            }
        }

        // Birth seam (split sibling): durably seed a Zero "block" pin BEFORE the
        // donor's CompleteSplitAsync proceeds to MergeEntriesAsync, which is
        // what appends this sibling's inherited entries to the WAL. Awaiting the
        // seed here guarantees the WAL GC sees a floor for the sibling the
        // moment its data becomes reachable, so a forward trim driver
        // (replication shipper, materialised view, or the wall-clock TTL
        // ceiling) cannot trim past the sibling's un-materialised frontier in
        // the window before its first checkpoint. Idempotent (the pin store's
        // monotonic-max merge coalesces a Zero re-seed once a real frontier has
        // landed), so a recovery-path re-call is safe, and a pin that cannot be
        // stored fails this call and leaves the division open (issue #7008). Runs
        // outside the split gate so the durable pin RPC does not extend the gate
        // hold. Guarded on a set tree id so a malformed init (no tree id) is a
        // no-op rather than seeding against an empty consumer id.
        if (state.State.TreeId is not null)
        {
            if (bornHere && init.AwaitsBirthHint && GetCurrentCheckpointForPartition(0) < 0)
            {
                // #6166: the creator applies the birth hint after this call returns.
                _birthHintAwaitedUntil = Stopwatch.GetTimestamp() + (long)(BirthHintGrace.TotalSeconds * Stopwatch.Frequency);
            }

            // From here: the post-gate steps (reachability proof, birth-hint latch) are not timed.
            birthPhase = birthPhase != 0L ? Stopwatch.GetTimestamp() : 0L;
            await SeedDurableMaterialiserBlockPinAsync(init.WalHeadsAtBirth);
            birthPhase = BirthPhaseMark(birthKind, ".pin", birthPhase);
            await EnsureCoverageLagTimerAsync();
            BirthPhaseMark(birthKind, ".timer", birthPhase);
        }

        if (birthStarted != 0L)
        {
            AwaitDiagnostics.Count(birthKind);
            AwaitDiagnostics.Add(string.Concat(birthKind, ".us"), (long)Stopwatch.GetElapsedTime(birthStarted).TotalMicroseconds);
        }
    }

    /// <summary>
    /// Adds the microseconds since <paramref name="start"/> to the census of
    /// <paramref name="kind"/>'s <paramref name="phase"/> and returns now; a no-op returning 0
    /// for a start of 0 (#6166).
    /// </summary>
    private static long BirthPhaseMark(string kind, string phase, long start)
    {
        return start == 0L ? 0L : AwaitDiagnostics.MarkPhaseMicroseconds(string.Concat(kind, phase, ".us"), start);
    }

    /// <summary>
    /// Whether an entry stamped <paramref name="timestamp"/> may be reaped under
    /// <paramref name="reapCeiling"/> (issue #4615): an ungated pass reaps on the
    /// grace period alone; a gated one also needs the stamp strictly below the
    /// ceiling, below which no write the entry beats can still arrive. An entry
    /// the ceiling keeps counts as still inside the grace window, so the leaf
    /// does not stamp its compaction version and a later pass re-scans it.
    /// </summary>
    private static bool BelowReapCeiling(HybridLogicalClock timestamp, HybridLogicalClock? reapCeiling) =>
        reapCeiling is not { } ceiling || timestamp.CompareTo(ceiling) < 0;

    public Task<LeafCompactionResult> CompactTombstonesAsync(TimeSpan gracePeriod) =>
        CompactTombstonesCoreAsync(gracePeriod, reapCeiling: null);

    public Task<LeafCompactionResult> CompactTombstonesBelowAsync(TimeSpan gracePeriod, HybridLogicalClock reapCeiling) =>
        CompactTombstonesCoreAsync(gracePeriod, reapCeiling);

    /// <inheritdoc />
    public async Task<LeafCompactionPage> CompactTombstonesAndNextSiblingAsync(TimeSpan gracePeriod, HybridLogicalClock? reapCeiling)
    {
        var result = await CompactTombstonesCoreAsync(gracePeriod, reapCeiling);
        return new LeafCompactionPage { Result = result, NextSibling = state.State.NextSibling, KeyRange = CurrentKeyRange() };
    }

    /// <summary>
    /// Whether the row compaction picked for removal is still there unchanged (issue #7112).
    /// </summary>
    private bool IsStillCondemned(string key, HybridLogicalClock reapAt, bool wasExpired) =>
        Cache.TryPeekRow(key, out var row, out _)
        && row.Timestamp == reapAt
        && (wasExpired ? row.IsExpired(DateTimeOffset.UtcNow.Ticks) : row.IsTombstone);

    private static bool IsHandedOver(string key, string? from) => from is not null && string.CompareOrdinal(key, from) >= 0;

    private async Task<LeafCompactionResult> CompactTombstonesCoreAsync(TimeSpan gracePeriod, HybridLogicalClock? reapCeiling)
    {
        // Clock starts here, not at the scan loop. The replay barrier below is
        // part of the time this call holds the leaf, and on a cold activation it
        // is itself a WAL replay, so measuring from the loop would exclude it
        // and grant a call that had already held the leaf for seconds a further
        // full budget (the residual hole issue 1992 closed for the page fills).
        var startTicks = LeafWalkBudget.StartClock();

        await AwaitReplayBarrierAsync();

        // Skip scan if nothing has changed since last compaction.
        if (state.State.LastCompactionVersion.DominatesOrEquals(state.State.Version))
        {
            // Sample the current tombstone ratio on the per-leaf
            // histogram and notify the pass that this leaf was a
            // no-op so the visited-counter stays accurate.
            SampleLeafTombstoneRatio();
            var noopTreeTag = LeafTreeTag();
            var noopTenantTag = LeafTenantTag();
            var noopTriggerTag = CompactionTriggerTag();
            var noopPathTag = CompactionPathTag();
            if (noopTriggerTag is { } noopTrig)
            {
                if (noopPathTag is { } noopPath)
                    LatticeMetrics.CompactionLeavesVisited.Add(
                        1,
                        new System.Diagnostics.TagList
                        {
                            noopTreeTag,
                            LatticeMetrics.OutcomeNoop,
                            noopTrig,
                            noopPath,
                            noopTenantTag,
                        });
                else
                    LatticeMetrics.CompactionLeavesVisited.Add(
                        1,
                        new System.Diagnostics.TagList
                        {
                            noopTreeTag,
                            LatticeMetrics.OutcomeNoop,
                            noopTrig,
                            noopTenantTag,
                        });
            }
            else if (noopPathTag is { } noopPath2)
            {
                LatticeMetrics.CompactionLeavesVisited.Add(
                    1,
                    new System.Diagnostics.TagList
                    {
                        noopTreeTag,
                        LatticeMetrics.OutcomeNoop,
                        noopPath2,
                        noopTenantTag,
                    });
            }
            else
            {
                LatticeMetrics.CompactionLeavesVisited.Add(1, noopTreeTag, LatticeMetrics.OutcomeNoop, noopTenantTag);
            }
            return LeafCompactionResult.Complete(0);
        }

        // Pre-scan ratio sample so dashboards see space-amplification
        // hot spots even on passes that ultimately reap nothing in
        // this grace window (every tombstone still inside the grace).
        SampleLeafTombstoneRatio();

        // Tombstone-reap is a structural rewrite of state already authored
        // by user writes - not a semantic causal event. Wrap the entire
        // body in a maintenance scope so every emitted WAL envelope is
        // stamped `Category = MutationCategory.Maintenance` independently
        // of whether the caller (e.g. `TombstoneCompactionGrain` vs. a
        // direct test invocation) supplied an outer scope. The
        // `LatticeMaintenanceContext` is `RequestContext`-backed, so a
        // pre-existing maintenance bit set by the coordinator is preserved
        // by the disposal sequence (the inner scope restores the prior
        // value, not the absence of one).
        using var maintenanceScope = LatticeMaintenanceContext.BeginScope();

        // The work budget this turn runs under. Wall clock only, and the same
        // net every other background pass spends - see
        // LeafWalkBudget.ForLeafCompactionTurn for why this is a reuse of an
        // existing budget rather than a third one stacked on the storage busy
        // window and the request timeout.
        var compactionOptions = await GetOptionsAsync();
        var budget = LeafWalkBudget.ForLeafCompactionTurn(compactionOptions, startTicks);

        var nowTicks = DateTimeOffset.UtcNow.Ticks;
        var cutoff = nowTicks - gracePeriod.Ticks;
        var toRemove = new List<(string Key, HybridLogicalClock ReapAt, bool WasExpired)>();

        // What this turn can have seen. A write that is still under way has published its stamp and stores its row
        // later, so the leaf cannot be marked as done then.
        var scanned = _mutationsInFlight == 0 ? state.State.Version.Clone() : null;
        var anyInGraceRemaining = false;

        // A division that has not ended still hands over every row from its key on. The new leaf may hold an older one
        // of a key deleted since, and would keep it if the delete were removed here (issue #7109). It removes them itself.
        var handsOverFrom = HasInterruptedSplit ? state.State.SplitKey : null;
        var heldBack = false;
        var tombstonesRemoved = 0;
        var expiredRemoved = 0;

        // Set when the turn stopped on its budget rather than on the end of its
        // work. Suppresses the LastCompactionVersion stamp below and is reported
        // to the coordinator, which then leaves the leaf's dirty mark in place.
        // Incomplete is the default: nothing is written to record it, so nothing
        // about recording it can fail.
        var truncated = false;

        // Entries whose WAL reap envelope has actually landed and whose row has
        // actually left the cache. Distinct from toRemove.Count, which is only
        // what the scan condemned: a turn truncated part-way through the
        // removal loop must report - and tally its reaped/expired metrics
        // against - what it really reaped, or every truncated pass would
        // overstate the reclamation an operator is reading.
        var entriesRemoved = 0;

        // Stride for the scan's budget check. The scan is a synchronous walk
        // with no awaits, so checking a timestamp per row would be pure
        // overhead against a loop body that does almost nothing; a stride keeps
        // the check off the per-row path while still bounding the phase.
        const int ScanBudgetCheckStride = 1024;
        var scannedSinceBudgetCheck = 0;

        foreach (var (windowStart, windowEnd) in Cache.GetFullScanWindowsWithoutHydrating())
        {
            // Bounded windows rather than the whole-cache view: the scan
            // retains only the key and reap stamp of each condemned row, never
            // its payload, so it needs to VISIT every row and not to hold one.
            // The whole-cache view calls HydrateAll, which ends in
            // DetachSnapshot and holds all of them for the life of the
            // activation - on precisely the oversized, tombstone-heavy leaf a
            // reap is trying to shrink (issue #2368). The windows are disjoint,
            // exhaustive and ascending, so the condemned set and its order are
            // identical to the one-pass walk this replaced.
            foreach (var (key, lww) in Cache.EnumerateRange(windowStart, windowEnd))
            {
                // Budget check for the scan phase, on a stride and gated on
                // having already condemned something. The gate is the forward
                // progress guarantee: a turn that arrives with its budget
                // already spent (a cold activation whose replay barrier
                // consumed it) still collects at least one condemned entry
                // rather than returning empty and leaving the leaf exactly as
                // it found it. Without it a leaf could truncate at zero every
                // pass, which is an absorbing state, not a bound.
                if (++scannedSinceBudgetCheck >= ScanBudgetCheckStride)
                {
                    scannedSinceBudgetCheck = 0;
                    if (toRemove.Count > 0 && budget.ShouldYield())
                    {
                        truncated = true;
                        break;
                    }
                }

                if (lww.IsTombstone)
                {
                    if (lww.Timestamp.WallClockTicks <= cutoff && BelowReapCeiling(lww.Timestamp, reapCeiling))
                    {
                        if (IsHandedOver(key, handsOverFrom))
                            heldBack = true;
                        else
                            toRemove.Add((key, lww.Timestamp, false));
                    }
                    else
                    {
                        // Tombstone is still within the grace window - a future pass
                        // must re-scan it once the grace has elapsed.
                        anyInGraceRemaining = true;
                    }
                    continue;
                }

                // Reap expired live entries past the same grace period.
                // Reads already hide them; a short retention after expiry protects
                // against a stale merge resurrecting the entry (another replica
                // whose clock is behind could re-send the pre-expiry LwwValue).
                if (lww.ExpiresAtTicks != 0 && lww.ExpiresAtTicks <= nowTicks)
                {
                    if (lww.ExpiresAtTicks <= cutoff && BelowReapCeiling(lww.Timestamp, reapCeiling))
                    {
                        if (IsHandedOver(key, handsOverFrom))
                            heldBack = true;
                        else
                            toRemove.Add((key, lww.Timestamp, true));
                    }
                    else
                    {
                        anyInGraceRemaining = true;
                    }
                }
            }

            if (truncated)
                break;
        }

        // WAL-as-sole-commit-point: every reaped key is durably committed
        // by appending one `LatticeMutation { Kind = Tombstone, IsMerge = true }`
        // envelope per removed entry to the per-shard WAL before the
        // in-memory removal. Activation-time replay routes the envelope
        // through `ApplyTombstoneReap(...)` which physically removes
        // the entry iff the existing local entry is still a tombstone
        // or expired live entry. The replay handler does its own HLC
        // dominance check so a Tombstone envelope cannot resurrect a
        // freshly-rewritten live entry that landed after the reap
        // envelope was written.
        //
        // The reap envelope's HLC is the existing tombstone / expired
        // entry's own timestamp - reusing it (instead of Tick()ing) is
        // intentional: the envelope's intent is "remove the entry whose
        // current HLC is X", and stamping X verbatim makes the replay
        // dominance check `existing.Timestamp <= mutation.Timestamp`
        // trivially satisfied for the entry the compactor saw, while
        // any later live rewrite (with HLC > X) is automatically
        // protected from accidental reap by the same comparison.
        if (toRemove.Count > 0)
        {
            var writer = ResolveCommitLogWriter();
            var treeId = state.State.TreeId ?? string.Empty;
            var shardIndex = state.State.ShardIndex ?? 0;
            var origin = LatticeOriginContext.Current;
            var vc = LatticeVectorClockContext.Current;
            var transactionId = LatticeTransactionContext.Current;
            var maintenance = LatticeMaintenanceContext.Current;

            var visited = 0;
            foreach (var (key, reapAt, wasExpired) in toRemove)
            {
                visited++;

                // The leaf takes writes in during every wait below. A row written since the scan is not the one that
                // was condemned, and stays: before its turn nothing is logged for it, and after the wait for its own
                // log record that record finds a newer row on replay and removes nothing (issue #7112).
                if (!IsStillCondemned(key, reapAt, wasExpired))
                    continue;

                // A batch's change that waits on the key is added later, and an opening could not tell it from one that was
                // added before.
                if (IsAwaitedByBatch(key) || (wasExpired && _expiringRowsInChange?.Contains(key) == true))
                {
                    heldBack = true;
                    continue;
                }

                if (writer is not null)
                {
                    using var beingLogged = wasExpired ? BeginLoggingDelete(key, endExclusive: null) : null;
                    var entry = new WalRecord
                    {
                        TreeId = treeId,
                        Op = MutationKind.Tombstone,
                        Key = key,
                        Timestamp = reapAt,
                        IsTombstone = true,
                        OriginClusterId = origin,
                        VectorClock = vc,
                        TransactionId = transactionId,
                        Category = maintenance,
                        IsPrepared = false,
                        IsMerge = true,
                        ShardIndex = shardIndex,
                    };

                    var walStartTicks = Stopwatch.GetTimestamp();
                    long reapOffset;
                    try
                    {
                        reapOffset = await writer.AppendAsync(entry);
                    }
                    finally
                    {
                        var elapsedMs = (Stopwatch.GetTimestamp() - walStartTicks) * 1000.0 / Stopwatch.Frequency;
                        LatticeMetrics.LeafWriteDuration.Record(elapsedMs,
                            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                            LatticeMetrics.KindCompact,
                            LatticeTenantLabel.ForTree(treeId));
                    }

                    var condemned = IsStillCondemned(key, reapAt, wasExpired);
                    NoteRemoved(reapAt);
                    if (condemned)
                    {
                        DropPreparesBelowRow(key);
                        RemoveEntry(key);
                    }

                    MarkLiveAppendApplied(entry, reapOffset);
                    if (!condemned)
                        continue;
                }
                else
                {
                    DropPreparesBelowRow(key);
                    RemoveEntry(key);
                }

                entriesRemoved++;
                if (wasExpired) expiredRemoved++; else tombstonesRemoved++;

                // Budget checked AFTER the removal, never before it. Checking
                // first would let a turn that arrives with a spent budget reap
                // nothing, so every pass would re-scan the same condemned set
                // and the leaf could never drain. Checking after guarantees at
                // least one entry leaves the leaf per pass whenever any was
                // condemned, and because the WAL append above is the commit
                // point, the entries reaped so far stay reaped across the turn
                // boundary. Every re-scan therefore finds strictly less than
                // the one before it, which is the exit from the absorbing
                // state rather than merely a bound on one call.
                if (visited < toRemove.Count && budget.ShouldYield())
                {
                    truncated = true;
                    break;
                }
            }
        }

        // Only mark this version as "fully compacted" when the pass both reached
        // the end of the leaf and left no tombstones inside the grace window.
        // Stamping while tombstones remain would dead-end every subsequent pass
        // until a new write ticks the version vector (audit bug #2), and
        // stamping after a budget-truncated pass would do the same to condemned
        // entries this turn never reached - which is why `truncated` gates it
        // alongside `anyInGraceRemaining`. Not stamping is the fail-closed
        // default and costs no write, so a truncated pass cannot fail to record
        // that it was truncated. The advance lives in-memory only; the next
        // projection-checkpoint flush snapshots it alongside Entries, and a
        // missed flush before deactivation simply causes the next activation
        // to re-scan once (no data loss).
        // Not the version of now: it covers writes this turn took in after its scan.
        if (!anyInGraceRemaining && !truncated && !heldBack && scanned is not null)
            state.State.LastCompactionVersion = scanned;

        var elapsedTotalMs = (Stopwatch.GetTimestamp() - startTicks) * 1000.0 / Stopwatch.Frequency;
        var treeTag = LeafTreeTag();
        var tenantTag = LeafTenantTag();
        var triggerTag = CompactionTriggerTag();
        var pathTag = CompactionPathTag();

        // `partial` outranks `reaped`: a truncated turn did remove entries, but
        // reporting it as `reaped` would read as a drained leaf on the one
        // panel operators use to tell work-done from work-outstanding. It is
        // emitted by the leaf rather than added by the coordinator so each leaf
        // visit contributes exactly one sample to this counter.
        var outcomeTag = truncated
            ? LatticeMetrics.OutcomePartial
            : entriesRemoved > 0 ? LatticeMetrics.OutcomeReaped : LatticeMetrics.OutcomeNoop;
        if (triggerTag is { } trig)
        {
            LatticeMetrics.LeafCompactionDuration.Record(elapsedTotalMs, treeTag, trig, tenantTag);
            if (tombstonesRemoved > 0)
                LatticeMetrics.LeafTombstonesReaped.Add(tombstonesRemoved, treeTag, trig, tenantTag);
            if (expiredRemoved > 0)
                LatticeMetrics.LeafTombstonesExpired.Add(expiredRemoved, treeTag, trig, tenantTag);

            // Pass-level per-leaf outcome: reaped if at least one entry
            // was physically removed, otherwise noop (the leaf had work
            // pending but every tombstone was still in the grace window).
            if (pathTag is { } path)
                LatticeMetrics.CompactionLeavesVisited.Add(
                    1,
                    new System.Diagnostics.TagList
                    {
                        treeTag,
                        outcomeTag,
                        trig,
                        path,
                        tenantTag,
                    });
            else
                LatticeMetrics.CompactionLeavesVisited.Add(
                    1,
                    new System.Diagnostics.TagList
                    {
                        treeTag,
                        outcomeTag,
                        trig,
                        tenantTag,
                    });
        }
        else
        {
            LatticeMetrics.LeafCompactionDuration.Record(elapsedTotalMs, treeTag, tenantTag);
            if (tombstonesRemoved > 0)
                LatticeMetrics.LeafTombstonesReaped.Add(tombstonesRemoved, treeTag, tenantTag);
            if (expiredRemoved > 0)
                LatticeMetrics.LeafTombstonesExpired.Add(expiredRemoved, treeTag, tenantTag);

            if (pathTag is { } path)
                LatticeMetrics.CompactionLeavesVisited.Add(
                    1,
                    new System.Diagnostics.TagList
                    {
                        treeTag,
                        outcomeTag,
                        path,
                        tenantTag,
                    });
            else
                LatticeMetrics.CompactionLeavesVisited.Add(1, treeTag, outcomeTag, tenantTag);
        }

        // Forward the projection-hash delta from the reaped tombstones
        // (and the entry-count shrinkage) to the parent internal node.
        // No-op when no entries were actually removed. Structural
        // event - bypass the c2-xxviii coalescing window.
        await PublishDigestUpwardInlineAsync();

        return truncated || heldBack || anyInGraceRemaining
            ? LeafCompactionResult.Truncated(entriesRemoved)
            : LeafCompactionResult.Complete(entriesRemoved);
    }

    /// <inheritdoc />
    public async Task<LeafDeltaPage> GetDeltaSinceAndNextSiblingAsync(VersionVector sinceVersion)
    {
        var delta = await GetDeltaSinceAsync(sinceVersion, saysWhatIsOpen: true);
        return new LeafDeltaPage { Delta = delta, NextSibling = state.State.NextSibling, KeyRange = CurrentKeyRange() };
    }

    public Task<StateDelta> GetDeltaSinceAsync(VersionVector sinceVersion) => GetDeltaSinceAsync(sinceVersion, saysWhatIsOpen: false);

    private async Task<StateDelta> GetDeltaSinceAsync(VersionVector sinceVersion, bool saysWhatIsOpen)
    {
        await AwaitReplayBarrierAsync();
        // A copy must not get an old row of a key that the next leaf has newer or deleted (issue #7087).
        await CompareEndWithNextLeafAsync();

        EnsureInternalOrigin(LatticeOperation.RangeRead);
        if (saysWhatIsOpen)
            await KnowWhichBatchesAreOverAsync();
        // NOTE: Replication paths intentionally propagate expired entries.
        // Readers filter them via LwwValue.IsExpired; shipping them to peers
        // preserves CRDT convergence so LWW can resolve by timestamp on
        // replicas whose wall clocks are drifted. CompactTombstonesAsync
        // reaps them after the configured grace period on each replica.
        // If the caller's version dominates ours, they already have everything.
        if (sinceVersion.DominatesOrEquals(state.State.Version))
        {
            // Steady-state fast path: no pending split, no moved-away
            // slots to advertise. Return the process-wide empty-delta
            // singleton so the receiver's VersionVector.Merge folds in
            // nothing (the caller already dominates) and we elide three
            // heap allocations per read. See EmptyDelta XML doc above
            // for the safety argument.
            if (state.State.SplitKey is null
                && (state.State.MovedAwaySlots is null || state.State.MovedAwaySlots.Length == 0))
            {
                return await EmptyDeltaTask;
            }

            // SplitKey or MovedAwaySlots is set: the caller needs the
            // prune signal even though Entries is empty. Allocate a
            // per-call envelope so the signal is observed; this branch
            // is rare (only fires between a split / moved-away commit
            // and the next compaction sweep).
            return new StateDelta
            {
                Entries = EmptyEntries,
                Version = state.State.Version.Clone(),
                SplitKey = state.State.SplitKey,
                MovedAwaySlots = state.State.MovedAwaySlots is { Length: > 0 } ms ? ms : null,
                MovedAwayVsc = state.State.MovedAwayVirtualShardCount,
            };
        }

        // Return all entries whose timestamp is newer than what the caller has seen.
        // We compare each entry's timestamp against the caller's clock for our replica.
        var callerClock = sinceVersion.GetClock(ReplicaId);
        var changed = new Dictionary<string, LwwValue<byte[]>>();

        // Bounded windows rather than the whole-cache view. The delta retains
        // only the rows that beat the caller's clock, which on a caught-up
        // caller is none at all - yet the whole-cache view calls HydrateAll
        // regardless, making every row resident for the life of the activation
        // and forfeiting the cheap frame-only division (issue #2368). The
        // result is a key-addressed map built from disjoint, exhaustive
        // windows, so it is identical to the one-pass walk this replaced.
        foreach (var (windowStart, windowEnd) in Cache.GetFullScanWindowsWithoutHydrating())
        {
            foreach (var (key, lww) in Cache.EnumerateRange(windowStart, windowEnd))
            {
                if (lww.Timestamp > callerClock)
                {
                    changed[key] = lww;
                }
            }
        }

        var said = saysWhatIsOpen ? OpenChangesToName(changed.Keys) : null;
        return new StateDelta
        {
            Entries = changed,
            Version = state.State.Version.Clone(),
            SplitKey = state.State.SplitKey,
            MovedAwaySlots = state.State.MovedAwaySlots is { Length: > 0 } ms2 ? ms2 : null,
            MovedAwayVsc = state.State.MovedAwayVirtualShardCount,
            OpenChanges = said,
            OpenChangesPreparedAt = WhenPrepared(said),
            OpenReplacements = saysWhatIsOpen ? OpenReplacementsToName(changed.Keys) : null,
        };
    }

    /// <inheritdoc />
    public async Task<LeafDeltaPage> GetDeltaSinceForSlotsAndNextSiblingAsync(VersionVector sinceVersion, int[] sortedMovedSlots, int virtualShardCount)
    {
        var delta = await GetDeltaSinceForSlotsAsync(sinceVersion, sortedMovedSlots, virtualShardCount);
        return new LeafDeltaPage { Delta = delta, NextSibling = state.State.NextSibling, KeyRange = CurrentKeyRange() };
    }

    /// <summary>
    /// The moved-slot delta <see cref="GetDeltaSinceForSlotsAndNextSiblingAsync"/>
    /// returns: only the entries whose virtual slot is in
    /// <paramref name="sortedMovedSlots"/> (sorted ascending) and whose timestamp
    /// is newer than what <paramref name="sinceVersion"/> has seen. Not a grain call.
    /// </summary>
    internal async Task<StateDelta> GetDeltaSinceForSlotsAsync(VersionVector sinceVersion, int[] sortedMovedSlots, int virtualShardCount)
    {
        await AwaitReplayBarrierAsync();
        // As for the whole delta: the copy must not get old rows of the next leaf (issue #7087).
        await CompareEndWithNextLeafAsync();

        EnsureInternalOrigin(LatticeOperation.RangeRead);
        ArgumentNullException.ThrowIfNull(sinceVersion);
        ArgumentNullException.ThrowIfNull(sortedMovedSlots);

        if (sortedMovedSlots.Length == 0 || sinceVersion.DominatesOrEquals(state.State.Version))
        {
            return await EmptyDeltaTask;
        }

        await ApplyDecidedBatchesBeforeCopyAsync(key => Array.BinarySearch(sortedMovedSlots, ShardMap.GetVirtualSlot(key, virtualShardCount)) >= 0);
        var callerClock = sinceVersion.GetClock(ReplicaId);
        var changed = new Dictionary<string, LwwValue<byte[]>>();

        // Bounded windows, as GetDeltaSinceAsync uses. The slot filter makes
        // the retained set narrower still - only rows hashing into a moved
        // slot survive it - so paying HydrateAll for the whole leaf to answer
        // it was the worst ratio on this surface.
        foreach (var (windowStart, windowEnd) in Cache.GetFullScanWindowsWithoutHydrating())
        {
            foreach (var (key, lww) in Cache.EnumerateRange(windowStart, windowEnd))
            {
                if (lww.Timestamp <= callerClock) continue;
                var slot = ShardMap.GetVirtualSlot(key, virtualShardCount);
                if (Array.BinarySearch(sortedMovedSlots, slot) < 0) continue;
                changed[key] = InItsPlace(key, lww);
            }
        }

        var notes = NotesFor(changed, PlainValuesOfACrdtTree(changed));
        // What came here without a word on its deletes goes on without one.
        var unknownUpTo = _deletesUnknownUpTo;
        if (notes.CopiesUnderRows is { } untold)
        {
            foreach (var key in untold.Keys)
            {
                if (changed[key].Timestamp > unknownUpTo)
                    unknownUpTo = changed[key].Timestamp;
            }
        }

        var open = OpenChangesToName(changed.Keys);
        LetRowsSay(changed, notes, unknownUpTo, open);

        return new StateDelta
        {
            Entries = changed,
            Version = state.State.Version.Clone(),
            SplitKey = state.State.SplitKey,
            MovedAwaySlots = state.State.MovedAwaySlots is { Length: > 0 } ms3 ? ms3 : null,
            MovedAwayVsc = state.State.MovedAwayVirtualShardCount,
            DeletesUnderRows = notes.DeletesUnderRows,
            DeletesUnknownUpTo = unknownUpTo,
            Kinds = notes.Kinds,
            TreeKind = notes.TreeKind,
            OpenChanges = open,
            OpenChangesPreparedAt = WhenPrepared(open),
            OpenReplacements = OpenReplacementsToName(changed.Keys),
        };
    }

    public Task MergeEntriesAsync(Dictionary<string, LwwValue<byte[]>> entries) =>
        MergeEntriesCoreAsync(entries, default);

    /// <inheritdoc />
    public Task MergeEntriesStampedAsync(Dictionary<string, LwwValue<byte[]>> entries, WalRoutingStamp routing) =>
        MergeEntriesCoreAsync(entries, StampedRouting(routing));

    private async Task MergeEntriesCoreAsync(Dictionary<string, LwwValue<byte[]>> entries, WalRoutingStamp routing, SplitTransferScope.Notes seedNotes = default)
    {
        var notes = SplitTransferScope.TakeNotes();
        var dividesOn = notes.DividesOn;
        if (notes.DeletesUnknownUpTo is null)
            notes = seedNotes;
        using var routingMutation = EnterLeafRoutingMutation();
        await AwaitReplayBarrierAsync();
        entries = RowNotes.TakeFrom(entries, default, out _);

        EnsureInternalOrigin(LatticeOperation.Write);
        var handsOn = SplitTransferScope.IsTransfer;
        if (handsOn && RowsPastRange(entries) is { } past && await HandOnAsync(past, notes))
        {
            entries = Without(entries, past);
        }

        using var _mutationScope = EnterMutationScope();
#if LATTICE_DIAG
        // DIAG leaf-cross-leaf-merge: fires when a sibling leaf or
        // a split-source leaf hands a batch of LWW values into this
        // leaf. This path stamps IsMigrated=true on every incoming
        // entry (see StoreEntry call below) but does NOT update
        // MovedAwaySlots on the SOURCE leaf - that mask is driven only
        // by ShardRootGrain.MarkLeavesMovedAwayAsync during a shard-
        // wide split. The V_{N-2} regression in Section 14 hinges on
        // whether a slot migration arrives via this path (no source-
        // side mask) or via the shard-split path (source-side mask
        // present). The DIAG event records the merge size and a key
        // sample so the trace can attribute each post-merge
        // commit-key event to the correct upstream channel.
        var diagKeySample = entries.Count == 0
            ? string.Empty
            : string.Join(",", entries.Keys.Take(8));
        DiagSink.Write($"[DIAG leaf-cross-leaf-merge] gid={context.GrainId} entriesCount={entries.Count} keySample=[{diagKeySample}] currentMovedSlots=[{(state.State.MovedAwaySlots is null ? "" : string.Join(',', state.State.MovedAwaySlots))}] currentClock={state.State.Clock}");
#endif
        // NOTE: Expired entries are merged as-is and not filtered here.
        // Replication must preserve them so CRDT LWW convergence is resolved
        // by timestamp, not by the wall clock of whichever replica happens to
        // see a write first. Readers filter expired entries; compaction reaps
        // them after the grace period.
        //
        // Track the high-water timestamp of the incoming batch so we can
        // (a) advance state.State.Clock past it (audit bug #3), and (b)
        // publish it as Version[ReplicaId] so LeafCacheGrain delta checks
        // detect the new entries. Using VersionVector.Tick(ReplicaId) here
        // would key the advance off DateTimeOffset.UtcNow.Ticks and could
        // land strictly above the merged entries' Timestamps - causing the
        // cache's `lww.Timestamp > callerClock` delta filter to silently
        // drop the freshly-merged values on its next refresh. Publishing
        // maxIncoming keeps Version[ReplicaId] equal to the latest stamp
        // any merged entry actually carries.
        //
        // WAL-as-sole-commit-point: every incoming entry is durably
        // committed by appending a LatticeMutation { Kind = Set | Delete,
        // IsMerge = true, ... } to the per-shard WAL via ICommitLogWriter
        // before the in-memory projection mutation (StoreEntry). The WAL
        // append is the durability point; crash recovery rebuilds Entries
        // from the WAL via the activation-time replay path. The legacy
        // standalone state-row persist that used to follow this loop is
        // gone - every leaf foreground commit now obeys the
        // WAL-as-sole-commit-point invariant.
        var writer = ResolveCommitLogWriter();
        var treeId = state.State.TreeId ?? string.Empty;
        var shardIndex = state.State.ShardIndex ?? 0;
        var maintenance = LatticeMaintenanceContext.Current;
        var transactionId = LatticeTransactionContext.Current;
        var maxIncoming = HybridLogicalClock.Zero;

        // step 0 (build) - one mutation envelope per incoming entry. The
        // per-key WAL grain hop that this loop used to do has been
        // collapsed into a single batched ICommitLogWriter.AppendManyAsync
        // dispatch below, matching the foreground SetManyAsync fast path.
        // Bulk-load / snapshot-restore / sibling-redistribute all reach
        // this method with batches sized at MaxLeafKeys, so the per-call
        // grain-hop count drops from O(MaxLeafKeys) to O(1) on the
        // merge channel as well.
        // Threshold-gated pooling, mirroring CommitSetManyAsync. WalRecord is
        // a ~160-byte readonly record struct, so a MaxLeafKeys-wide merge
        // batch allocates tens of kilobytes of backing array per call. Below
        // the threshold the pool's bucket rounding and clear cost outweigh the
        // saving, so allocate directly. The rental is per-call state - exactly
        // as the List it replaces was - so it is safe under [AlwaysInterleave]
        // where a reusable grain field would not be.
        WalRecord[]? walEntries = null;
        var walCount = 0;
        var walRented = false;
        var mergeAppended = false;
        if (writer is not null && entries.Count > 0)
        {
            walRented = entries.Count >= CommitSetManyPoolThreshold;
            walEntries = walRented
                ? ArrayPool<WalRecord>.Shared.Rent(entries.Count + (notes.CopiesUnderRows?.Count ?? 0))
                : new WalRecord[entries.Count + (notes.CopiesUnderRows?.Count ?? 0)];
        }

        try
        {
        foreach (var (key, incoming) in entries)
        {
            if (incoming.Timestamp > maxIncoming)
                maxIncoming = incoming.Timestamp;

            if (walEntries is not null)
            {
                walEntries[walCount++] = new WalRecord
                {
                    TreeId = treeId,
                    Op = incoming.IsTombstone ? MutationKind.Delete : MutationKind.Set,
                    Key = key,
                    Value = incoming.IsTombstone ? null : incoming.Value,
                    Timestamp = incoming.Timestamp,
                    IsTombstone = incoming.IsTombstone,
                    ExpiresAtTicks = incoming.IsTombstone ? 0 : incoming.ExpiresAtTicks,
                    OriginClusterId = incoming.OriginClusterId,
                    VectorClock = incoming.VectorClock,
                    TransactionId = transactionId,
                    Category = maintenance,
                    IsPrepared = false,
                    IsMerge = true,
                    ShardIndex = shardIndex,
                    // Mirrors the IsMigrated=true the apply step stores, so replay
                    // restores the provenance a later import is judged by (#4564).
                    IsMigrated = true,
                    // The new leaf can have read some changes of the row before it (#7080).
                    JoinedAs = incoming.IsTombstone ? null : notes.KindOf(key),
                    BuildsOnDelete = notes.DeleteUnder(key),
                    KnowsDeletes = !incoming.IsTombstone && notes.KnowsDeletesUnder(key, incoming.Timestamp),
                };
                if (notes.CopyUnder(key) is { } copy && copy != default)
                {
                    // So that an opening knows it too: read as a copy that the row already holds. With the row's value, as
                    // an older build that reads it beside the copy itself keeps one of the two. Views and replication
                    // skip maintenance records.
                    walEntries[walCount] = walEntries[walCount - 1] with { Timestamp = copy, JoinedAs = LatticeMergeMode.LwwRegister, Category = MutationCategory.Maintenance };
                    walCount++;
                }
            }
        }

        // step 1 (wal) - one batched dispatch for the whole merge batch.
        // The LeafWriteDuration histogram is recorded once per batch with
        // tag `kind=merge` so operators can size sibling-redistribute /
        // replication-apply / snapshot-restore traffic against ordinary
        // writes on the same instrument. (Per-entry recording would
        // inflate the histogram count and bias percentile reads of the
        // single-write path.)
        if (walCount > 0)
        {
            var walStartTicks = Stopwatch.GetTimestamp();
            try
            {
                var segment = new ArraySegment<WalRecord>(walEntries!, 0, walCount);

                // #5837, T1 and T3: decided in the same synchronous step as the dispatch,
                // under the routing-mutation gate this method holds.
                var transfer = SplitTransferRoutingFor(walEntries!, walCount);
                IReadOnlyList<long> mergeOffsets;
                if (transfer.IsSet)
                {
                    try
                    {
                        mergeOffsets = await AppendManyRoutedAsync(writer!, segment, transfer);
                    }
                    catch (WalRoutingGenerationStaleException stale)
                    {
                        // The span's generation was re-claimed; nothing was allocated under
                        // it. Refresh it from the shard and retry routed once (#5851, ruling
                        // 1); only a refresh that fails appends the transfer unstamped.
                        mergeOffsets = await AppendTransferAfterStaleAsync(writer!, segment, walEntries!, walCount, stale);
                    }
                }
                else if (routing != default)
                {
                    // #6166: a shard root's routed merge is this leaf's own append, attributed
                    // to it alone, rather than an unrouted one every leaf of the partition
                    // must read past (C4).
                    mergeOffsets = await AppendManyRoutedAsync(writer!, segment, routing);
                }
                else
                {
                    mergeOffsets = await writer!.AppendManyAsync(segment);
                }

                NoteLiveAppendOffsets(walEntries!, walCount, mergeOffsets);
                mergeAppended = true;
            }
            finally
            {
                var elapsedMs = (Stopwatch.GetTimestamp() - walStartTicks) * 1000.0 / Stopwatch.Frequency;
                LatticeMetrics.LeafWriteDuration.Record(elapsedMs,
                    new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                    new KeyValuePair<string, object?>(LatticeMetrics.TagKind, "merge"),
                    LatticeTenantLabel.ForTree(treeId));
                if (AwaitDiagnostics.Enabled && BulkSeedScope.Value is not null)
                {
                    // #6166: a bulk seed's WAL append, against bulk.append.ms.seed.merge.
                    AwaitDiagnostics.Add("bulk.append.ms.seed.merge.wal", (long)elapsedMs);
                }
            }
        }
        }
        finally
        {
            if (walRented)
            {
                // Each record holds string / byte[] / VersionVector
                // references, so the written prefix is cleared before the
                // rental goes back: a pool slot must not keep a merged
                // value reachable between rents. Only the prefix is
                // cleared, never the whole rounded-up rental.
                walEntries!.AsSpan(0, walCount).Clear();
                ArrayPool<WalRecord>.Shared.Return(walEntries!);
            }
        }

        // step 2 (apply) - per-key LWW merge into the projection.
        // Cross-leaf migration provenance: stamp IsMigrated=true on
        // each incoming value before merging. If the imported HLC
        // wins the LWW merge, the resulting Entries[K] carries the
        // flag (StoreEntry returns the merged winner). If a
        // pre-existing dominator wins, its own IsMigrated is
        // preserved by Merge - either way the value's provenance
        // travels with the value, and no out-of-band map is
        // required. The foreground orphan-drain guard in
        // BPlusLeafGrain.ApplyTxCommit reads existing.IsMigrated
        // to distinguish a migrated dominator (drain proceeds)
        // from a sibling-saga drain (drain skips).
        foreach (var (key, incoming) in entries)
        {
            StoreHandedOver(key, incoming with { IsMigrated = true }, notes.KindOf(key), notes.DeleteUnder(key), notes.KnowsDeletesUnder(key, incoming.Timestamp));
            if (notes.CopyUnder(key) is { } copy && copy != default)
                NoteCopyUnder(key, copy);
            if (notes.StandOnlyOn?.TryGetValue(key, out var older) == true)
                NoteWhatACopyStandsOn(key, older);
            if (notes.DeletesUnknownUpTo is null && SplitTransferScope.IsTransfer && !IsCrdtTree && !incoming.IsTombstone)
                (_rowsWithoutNotes ??= new(StringComparer.Ordinal))[key] = incoming.Timestamp;
        }

        // The old leaf may not know every delete under these rows.
        if (SplitTransferScope.IsTransfer && (notes.DeletesUnknownUpTo ?? maxIncoming) is var unknownUpTo && unknownUpTo > _deletesUnknownUpTo)
            _deletesUnknownUpTo = unknownUpTo;

        if (mergeAppended)
        {
            ReleaseLiveAppendApplied();
        }

        // Publish a Version advance so LeafCacheGrain delta checks detect
        // the new entries. Without this, a freshly-split sibling has an
        // empty version vector and the cache short-circuits (empty dominates
        // empty), never populating its local cache.
        if (entries.Count > 0)
        {
            // Advance the local HLC past the highest incoming timestamp so a
            // subsequent local write produces a stamp that dominates the just-
            // merged values (audit bug #3). Without this, a merged future-dated
            // entry silently wins LWW against every local write until wall clock
            // catches up.
            if (maxIncoming > state.State.Clock)
                state.State.Clock = maxIncoming;
            PublishVersionAdvance(maxIncoming);
            BumpLocalRevision();
            RefreshResidentFootprint();
        }

        // A division of this leaf that ended while the rows were logged has moved its bound.
        if (handsOn && RowsPastRange(entries) is { } passedOver && await HandOnAsync(passedOver, notes))
        {
            RemoveTransferredRows(passedOver);
            BumpLocalRevision();
        }

        if (entries.Count > 0)
        {
            state.State.DividesOnAfterMerge |= dividesOn;
            RequestNextDivision(await GetOptionsAsync());
        }

        // Forward the projection-hash delta to the parent internal
        // node. See CommitSetAsync for the no-op semantics. CRDT
        // merge is a structural apply (replication-driven, not the
        // per-write hot path) - bypass the c2-xxviii coalescing window.
        await PublishDigestUpwardInlineAsync();
    }

    /// <inheritdoc />
    public Task<(List<string> Keys, LeafChainLink Link)> GetKeysAndNextSiblingAsync(string? startInclusive, string? endExclusive) =>
        GetKeysWithLinkAsync(startInclusive, endExclusive, null, null, null);

    public async Task<List<string>> GetKeysAsync(string? startInclusive = null, string? endExclusive = null, string? afterExclusive = null, string? beforeExclusive = null, LatticePredicateNode? predicate = null) =>
        (await GetKeysWithLinkAsync(startInclusive, endExclusive, afterExclusive, beforeExclusive, predicate)).Keys;

    private async Task<(List<string> Keys, LeafChainLink Link)> GetKeysWithLinkAsync(string? startInclusive, string? endExclusive, string? afterExclusive, string? beforeExclusive, LatticePredicateNode? predicate)
    {
        // Fast-path eligibility is a property of the predicate tree alone, so it
        // is loop-invariant across every row this call folds. Resolve it once
        // here rather than let each row re-walk the whole tree to rediscover it.
        var predicateFastPath = predicate is not null && LatticePredicateEvaluator.IsFastPathEligible(predicate.Value);

        await AwaitReplayBarrierAsync(refuseWhileParkedForPermit: true);
        await SettleRowsAboveRangeAsync();

        EnsureInternalOrigin(LatticeOperation.RangeRead);
        var startTicks = Stopwatch.GetTimestamp();
        var nowTicks = DateTimeOffset.UtcNow.Ticks;
        // Issue #2786: the earliest instant at which this answer could change
        // with nothing written. See PublishLeafExpiryHorizon.
        var earliestExpiry = long.MaxValue;
        var (outcomes, pendingKeys) = await SnapshotForRangeReadAsync(startInclusive, endExclusive);

        // Pre-size the result list to bound the small-end resize chain
        // (0 -> 4 -> 8 -> 16 -> ... -> 256 = 7 resizes for the common
        // ~250-entry-per-leaf shape). Capped at 256: for small leaves the
        // cap collapses to Entries.Count (no waste); for large leaves the
        // cap prevents the cycle-27 trap where pre-sizing to Entries.Count
        // over-allocates by ~10x when the range filter truncates iteration
        // well below the leaf's total entry count.
        // 256 is just above the typical page-size shape (KeysPageSize
        // default 512 / typical fanout 2-4 cursors = ~128-256 keys
        // per leaf per page) so it sized the initial array to the
        // expected emission, not the worst-case.
        var keys = new List<string>(capacity: Math.Min(Cache.Count, 256));
        // Windowed and clipped, for the reason CountAsync documents at length
        // (issue #2368). A single Cache.EnumerateRange over the caller's bounds
        // reads as already-bounded, but GetKeysAsync's parameters all default to
        // null: an unbounded call resolves to EnumerateRange(null, null), whose
        // HydrateRange protects the entire span in its own TrimToBudget call, so
        // every block ends up resident at once. Since issue #2843 that no longer
        // detaches the frame (a completed ranged hydration retains it so a
        // division can still bisect), but it still pins the whole leaf resident
        // for the life of the operation, defeating the residency bound. That
        // makes this a residency-pinning site that the HydrateAll / Keys /
        // EnumerateRows / UnderlyingRows signature does not match.
        //
        // Issue #3918: no clip at an in-flight division's SplitKey, for the
        // reason CountAsync documents at length.
        var scanStart = OrdinalStrings.MaxBound(startInclusive, afterExclusive);
        var scanEnd = OrdinalStrings.MinBound(endExclusive, beforeExclusive);
        foreach (var (windowStart, windowEnd) in Cache.GetFullScanWindowsWithoutHydrating())
        {
            if (scanEnd is not null && windowStart is not null &&
                string.CompareOrdinal(windowStart, scanEnd) >= 0)
                break;

            if (!OrdinalStrings.TryIntersectBounds(
                windowStart, windowEnd, scanStart, scanEnd, out var from, out var to))
                continue;

            foreach (var (key, lww) in Cache.EnumerateRange(from, to))
            {
                // Only afterExclusive survives as a per-row test, and only for
                // the single row that can equal it. [from, to) already folds
                // startInclusive, endExclusive and beforeExclusive - scanStart
                // and scanEnd carry them and the enumerator is half-open over
                // exactly that window - so those three re-tests spent three
                // ordinal comparisons per
                // admitted row on answers that cannot differ. afterExclusive is
                // the one bound the window cannot express: a lower bound is
                // inclusive, so a key equal to it is admitted by the range and
                // must still be rejected here.
                if (afterExclusive is not null && string.CompareOrdinal(key, afterExclusive) <= 0)
                    continue;

                if (pendingKeys.TryGetValue(key, out var pending))
                {
                    var status = ResolveReadOutcome(outcomes, pending.txid, pendingKeys.Count);
                    var visibility = AtomicVisibilityGate.ResolveKey(status, IsRecentlyTerminal(pending.txid), pending.value.IsTombstone || pending.value.IsExpired(nowTicks));
                    if (visibility == PendingReadOutcome.Hidden) continue;
                    if (visibility == PendingReadOutcome.SurfacePrepared)
                    {
                        if (predicate is null || LatticePredicateEvaluator.Matches(pending.value.Value, predicate.Value, predicateFastPath))
                        {
                            TrackEarliestExpiry(ref earliestExpiry, pending.value.ExpiresAtTicks);
                            keys.Add(key);
                        }
                        continue;
                    }
                    // InFlight, Aborted, or orphan-pending (committed bucket whose
                    // saga terminal has already landed on this leaf) - fall through
                    // to Entries. See GetWithPendingAsync for the orphan-pending
                    // rationale: a late-arriving shadow-forward of a prepare can
                    // bucket a saga whose terminal has already drained into Entries,
                    // and surfacing the orphan would shadow the authoritative
                    // Entries value (or a strictly-later saga's value).
                }

                if (lww.IsTombstone || lww.IsExpired(nowTicks))
                    continue;

                if (predicate is not null && !LatticePredicateEvaluator.Matches(lww.Value, predicate.Value, predicateFastPath))
                    continue;

                TrackEarliestExpiry(ref earliestExpiry, lww.ExpiresAtTicks);
                keys.Add(key);
            }
        }

        // Fresh committed pending keys not yet in Entries, respecting range filters.
        // The windowed scan above emits in ascending ordinal order - the windows
        // are contiguous, half-open and ascending, and each one walks the
        // ordinally sorted backing dictionary - so this tail is the only source
        // of disorder in the result. It is also usually empty: the overwhelmingly
        // common read carries no prepared write at all. Record where the ordered
        // prefix ends and sort only when the tail actually appended.
        var orderedPrefix = keys.Count;
        foreach (var (key, pending) in pendingKeys)
        {
            if (Cache.ContainsKey(key)) continue;
            if (endExclusive is not null && string.Compare(key, endExclusive, StringComparison.Ordinal) >= 0) continue;
            if (beforeExclusive is not null && string.Compare(key, beforeExclusive, StringComparison.Ordinal) >= 0) continue;
            if (startInclusive is not null && string.Compare(key, startInclusive, StringComparison.Ordinal) < 0) continue;
            if (afterExclusive is not null && string.Compare(key, afterExclusive, StringComparison.Ordinal) <= 0) continue;
            var status = ResolveReadOutcome(outcomes, pending.txid, pendingKeys.Count);
            if (AtomicVisibilityGate.ResolveKey(status, IsRecentlyTerminal(pending.txid), pending.value.IsTombstone || pending.value.IsExpired(nowTicks)) != PendingReadOutcome.SurfacePrepared) continue;
            if (predicate is not null && !LatticePredicateEvaluator.Matches(pending.value.Value, predicate.Value, predicateFastPath)) continue;
            TrackEarliestExpiry(ref earliestExpiry, pending.value.ExpiresAtTicks);
            keys.Add(key);
        }
        if (keys.Count != orderedPrefix) keys.Sort(OrdinalStringOrder.Comparison);

        // Taken in the turn that read the rows, so the range it declares is the one they
        // answer for, whatever happens while the sibling is asked (#6966).
        var link = CurrentReadLink();
        PublishLeafExpiryHorizon(context.GrainId, earliestExpiry);
        // Issue #2823: this answer resolved prepared writes against the
        // registry, whose decisions can change with nothing written here. See
        // PublishLeafTransactionalRead.
        if (pendingKeys.Count > 0)
            PublishLeafTransactionalRead(context.GrainId);

        if (TryGetMovingHalf(scanEnd, out var sibling, out var movingFrom))
        {
            var after = await AddMovedRowsAsync(
                keys,
                OwnDecisions(movingFrom, scanEnd, outcomes, pendingKeys, nowTicks),
                sibling,
                OrdinalStrings.MaxBound(movingFrom, scanStart)!,
                scanEnd,
                async (leaf, from) => afterExclusive is null && beforeExclusive is null && predicate is null
                    ? await leaf.GetKeysAndNextSiblingAsync(from, endExclusive)
                    : (await leaf.GetKeysAsync(from, endExclusive, afterExclusive, beforeExclusive, predicate),
                        await leaf.GetKeyRangeAndNextSiblingAsync()),
                static key => key);

            // The sibling is answered for, so a walk goes on past it.
            link = link with { NextSibling = after ?? link.NextSibling };
        }

        var elapsedMs = (Stopwatch.GetTimestamp() - startTicks) * 1000.0 / Stopwatch.Frequency;
        LatticeMetrics.LeafScanDuration.Record(elapsedMs,
            LeafTreeTag(),
            new KeyValuePair<string, object?>(LatticeMetrics.TagOperation, "keys"),
            LeafTenantTag());
#if LATTICE_DIAG
        DiagLeafRead("keys", startInclusive, endExclusive, afterExclusive, keys.Count, keys.Count > 0 ? keys[0] : null, keys.Count > 0 ? keys[^1] : null, pendingKeys.Count);
#endif
        return (keys, link);
    }

#if LATTICE_DIAG
    // Issue #5607: what a leaf answered a range read with, against what it
    // declares and holds, and whether its replay had settled.
    private void DiagLeafRead(string kind, string? startInclusive, string? endExclusive, string? afterExclusive, int rows, string? first, string? last, int pending)
    {
        DiagSink.Write($"[DIAG leaf-{kind}-read] tree={state.State.TreeId} leaf={context.GrainId} range=[{state.State.LowKeyInclusive ?? "-"},{state.State.HighKeyExclusive ?? "-"}) start={startInclusive ?? "-"} end={endExclusive ?? "-"} after={afterExclusive ?? "-"} rows={rows} first={first ?? "-"} last={last ?? "-"} cache={Cache.Count} pending={pending} replaySatisfied={_replayBarrierSatisfied} replayRetired={_replayBarrierRetired} replayArmed={_replayBarrierArmed} coldPending={_coldRebuildPending} unanchored={_cacheUnanchored} splitInFlight={state.State.SplitInFlight}");
    }
#endif

    public async Task<List<KeyValuePair<string, byte[]>>> GetEntriesAsync(string? startInclusive = null, string? endExclusive = null, string? afterExclusive = null, string? beforeExclusive = null, LatticePredicateNode? predicate = null)
    {
        // Fast-path eligibility is a property of the predicate tree alone, so it
        // is loop-invariant across every row this call folds. Resolve it once
        // here rather than let each row re-walk the whole tree to rediscover it.
        var predicateFastPath = predicate is not null && LatticePredicateEvaluator.IsFastPathEligible(predicate.Value);

        await AwaitReplayBarrierAsync(refuseWhileParkedForPermit: true);
        await SettleRowsAboveRangeAsync();

        EnsureInternalOrigin(LatticeOperation.RangeRead);
        var startTicks = Stopwatch.GetTimestamp();
        var nowTicks = DateTimeOffset.UtcNow.Ticks;
        // Issue #2786: the earliest instant at which this answer could change
        // with nothing written. See PublishLeafExpiryHorizon.
        var earliestExpiry = long.MaxValue;
        var (outcomes, pendingKeys) = await SnapshotForRangeReadAsync(startInclusive, endExclusive, values: true);

        // Pre-size the result list to bound the small-end resize chain, mirroring
        // the sibling GetKeysAsync path above: capped at 256 so small leaves
        // collapse to Cache.Count (no waste) while large leaves avoid the ~10x
        // over-allocation a bare Cache.Count would cause when the range filter
        // truncates iteration well below the leaf's entry count.
        var entries = new List<KeyValuePair<string, byte[]>>(capacity: Math.Min(Cache.Count, 256));
        // Windowed and clipped, exactly as the sibling GetKeysAsync above; an
        // unbounded call here resolves to EnumerateRange(null, null) and
        // detaches the frame (issue #2368).
        //
        // Issue #3918: no clip at an in-flight division's SplitKey, for the
        // reason CountAsync documents at length.
        var scanStart = OrdinalStrings.MaxBound(startInclusive, afterExclusive);
        var scanEnd = OrdinalStrings.MinBound(endExclusive, beforeExclusive);
        foreach (var (windowStart, windowEnd) in Cache.GetFullScanWindowsWithoutHydrating())
        {
            if (scanEnd is not null && windowStart is not null &&
                string.CompareOrdinal(windowStart, scanEnd) >= 0)
                break;

            if (!OrdinalStrings.TryIntersectBounds(
                windowStart, windowEnd, scanStart, scanEnd, out var from, out var to))
                continue;

            foreach (var (key, lww) in Cache.EnumerateRange(from, to))
            {
                // See the sibling GetKeysAsync above: [from, to) already folds
                // startInclusive, endExclusive, beforeExclusive and the split
                // key, so only afterExclusive's strict exclusion - which an
                // inclusive lower bound cannot express - survives per row.
                if (afterExclusive is not null && string.CompareOrdinal(key, afterExclusive) <= 0)
                    continue;

                if (pendingKeys.TryGetValue(key, out var pending))
                {
                    var status = ResolveReadOutcome(outcomes, pending.txid, pendingKeys.Count);
                    var visibility = AtomicVisibilityGate.ResolveKey(status, IsRecentlyTerminal(pending.txid), pending.value.IsTombstone || pending.value.IsExpired(nowTicks));
                    if (visibility == PendingReadOutcome.Hidden) continue;
                    if (visibility == PendingReadOutcome.SurfacePrepared)
                    {
                        if (predicate is null || LatticePredicateEvaluator.Matches(pending.value.Value, predicate.Value, predicateFastPath))
                        {
                            TrackEarliestExpiry(ref earliestExpiry, pending.value.ExpiresAtTicks);
                            entries.Add(new KeyValuePair<string, byte[]>(key, pending.value.Value!));
                        }
                        continue;
                    }
                    // InFlight, Aborted, or already-terminal orphan - fall through to Entries
                    // (pre-saga visibility). See GetWithPendingAsync.
                }

                if (lww.IsTombstone || lww.IsExpired(nowTicks))
                    continue;

                if (predicate is not null && !LatticePredicateEvaluator.Matches(lww.Value, predicate.Value, predicateFastPath))
                    continue;

                TrackEarliestExpiry(ref earliestExpiry, lww.ExpiresAtTicks);
                entries.Add(new KeyValuePair<string, byte[]>(key, lww.Value!));
            }
        }

        // Fresh committed pending keys not yet in Entries, respecting range filters.
        // Ordered-prefix bookkeeping exactly as GetKeysAsync above: the windowed
        // scan emits ascending, so only this tail can disorder the result.
        var orderedPrefix = entries.Count;
        foreach (var (key, pending) in pendingKeys)
        {
            if (Cache.ContainsKey(key)) continue;
            if (endExclusive is not null && string.Compare(key, endExclusive, StringComparison.Ordinal) >= 0) continue;
            if (beforeExclusive is not null && string.Compare(key, beforeExclusive, StringComparison.Ordinal) >= 0) continue;
            if (startInclusive is not null && string.Compare(key, startInclusive, StringComparison.Ordinal) < 0) continue;
            if (afterExclusive is not null && string.Compare(key, afterExclusive, StringComparison.Ordinal) <= 0) continue;
            var status = ResolveReadOutcome(outcomes, pending.txid, pendingKeys.Count);
            if (AtomicVisibilityGate.ResolveKey(status, IsRecentlyTerminal(pending.txid), pending.value.IsTombstone || pending.value.IsExpired(nowTicks)) != PendingReadOutcome.SurfacePrepared) continue;
            if (predicate is not null && !LatticePredicateEvaluator.Matches(pending.value.Value, predicate.Value, predicateFastPath)) continue;
            TrackEarliestExpiry(ref earliestExpiry, pending.value.ExpiresAtTicks);
            entries.Add(new KeyValuePair<string, byte[]>(key, pending.value.Value!));
        }
        if (entries.Count != orderedPrefix)
            entries.Sort(static (a, b) => StringComparer.Ordinal.Compare(a.Key, b.Key));
        PublishLeafExpiryHorizon(context.GrainId, earliestExpiry);
        // Issue #2823: see the sibling GetKeysAsync above.
        if (pendingKeys.Count > 0)
            PublishLeafTransactionalRead(context.GrainId);

        if (TryGetMovingHalf(scanEnd, out var sibling, out var movingFrom))
        {
            await AddMovedRowsAsync(
                entries,
                OwnDecisions(movingFrom, scanEnd, outcomes, pendingKeys, nowTicks),
                sibling,
                OrdinalStrings.MaxBound(movingFrom, scanStart)!,
                scanEnd,
                async (leaf, from) => (
                    await leaf.GetEntriesAsync(from, endExclusive, afterExclusive, beforeExclusive, predicate),
                    await leaf.GetKeyRangeAndNextSiblingAsync()),
                static entry => entry.Key);
        }

        var elapsedMs = (Stopwatch.GetTimestamp() - startTicks) * 1000.0 / Stopwatch.Frequency;
        LatticeMetrics.LeafScanDuration.Record(elapsedMs,
            LeafTreeTag(),
            new KeyValuePair<string, object?>(LatticeMetrics.TagOperation, "entries"),
            LeafTenantTag());
#if LATTICE_DIAG
        DiagLeafRead("entries", startInclusive, endExclusive, afterExclusive, entries.Count, entries.Count > 0 ? entries[0].Key : null, entries.Count > 0 ? entries[^1].Key : null, pendingKeys.Count);
#endif
        return entries;
    }

    public async Task<Dictionary<string, byte[]>> GetLiveEntriesAsync()
    {
        await AwaitReplayBarrierAsync();

        EnsureInternalOrigin(LatticeOperation.RangeRead);
        var nowTicks = DateTimeOffset.UtcNow.Ticks;
        var (outcomes, pendingKeys) = await SnapshotPendingForReadAsync();
        // Presize to the cached row count (the first loop's upper bound), mirroring
        // the sibling GetLiveRawEntriesAsync; the prior grow-from-empty map rehashed
        // its bucket and entry arrays repeatedly on a full-leaf read.
        var result = new Dictionary<string, byte[]>(Cache.Count);
        // Bounded windows rather than the whole-cache view. This read does
        // retain every live value, so its peak is inherently the live set -
        // but that set is released when the call returns, whereas HydrateAll
        // ends in DetachSnapshot and keeps the whole leaf resident and
        // unsheddable for the rest of the activation, which is what forfeits
        // the cheap frame-only division (issue #2368). The result is a
        // key-addressed map built from disjoint, exhaustive windows, so it is
        // identical to the one-pass walk this replaced.
        foreach (var (windowStart, windowEnd) in Cache.GetFullScanWindowsWithoutHydrating())
        {
            foreach (var (key, lww) in Cache.EnumerateRange(windowStart, windowEnd))
            {
                if (pendingKeys.TryGetValue(key, out var pending))
                {
                    var status = ResolveReadOutcome(outcomes, pending.txid, pendingKeys.Count);
                    var visibility = AtomicVisibilityGate.ResolveKey(status, IsRecentlyTerminal(pending.txid), pending.value.IsTombstone || pending.value.IsExpired(nowTicks));
                    if (visibility == PendingReadOutcome.Hidden) continue;
                    if (visibility == PendingReadOutcome.SurfacePrepared)
                    {
                        result[key] = pending.value.Value!;
                        continue;
                    }
                    // InFlight, Aborted, or already-terminal orphan - fall through to Entries
                    // (pre-saga visibility). See GetWithPendingAsync.
                }
                if (lww.IsTombstone || lww.IsExpired(nowTicks)) continue;
                result[key] = lww.Value!;
            }
        }
        foreach (var (key, pending) in pendingKeys)
        {
            if (Cache.ContainsKey(key)) continue;
            var status = ResolveReadOutcome(outcomes, pending.txid, pendingKeys.Count);
            if (AtomicVisibilityGate.ResolveKey(status, IsRecentlyTerminal(pending.txid), pending.value.IsTombstone || pending.value.IsExpired(nowTicks)) != PendingReadOutcome.SurfacePrepared) continue;
            result[key] = pending.value.Value!;
        }
        return result;
    }

    /// <summary>
    /// Every live (non-tombstoned, non-expired) entry in this leaf as a raw
    /// <see cref="LwwEntry"/>, preserving its version and absolute expiry. The
    /// core of <see cref="GetLiveRawEntriesAndNextSiblingAsync"/> and the
    /// bootstrap reads; not a grain call.
    /// </summary>
    internal async Task<List<LwwEntry>> GetLiveRawEntriesAsync()
    {
        await AwaitReplayBarrierAsync();
        // A copy must not get an old row of a key that the next leaf has newer or deleted (issue #7087).
        await CompareEndWithNextLeafAsync();
        await TryDropRowsAboveRangeAsync();

        EnsureInternalOrigin(LatticeOperation.RangeRead);
        await ApplyDecidedBatchesBeforeCopyAsync(static _ => true);
        var nowTicks = DateTimeOffset.UtcNow.Ticks;
        var (outcomes, pendingKeys) = await SnapshotPendingForReadAsync();
        var result = new List<LwwEntry>(Cache.Count);
        // Converted to a bounded windowed walk (issue #2834), matching the
        // sibling GetLiveEntriesAsync directly above. This was the last
        // whole-cache read seam on the leaf that could be converted at the call
        // site; the residue that remains is documented on the seams themselves.
        //
        // The conversion turns on WHICH merge-mode accessor the loop body uses,
        // and getting that wrong reintroduces two distinct faults:
        //
        //   1. Cache.GetMergeMode(key) is a key-addressed accessor and ends in
        //      TrimToBudget, which protects only the ONE block it touched.
        //      Under a windowed walk that block is not the window, so the trim
        //      can evict a block of the window currently being enumerated -
        //      structurally modifying the dictionary under the enumerator.
        //   2. Buffering the window and looking the modes up afterwards does
        //      not rescue it either: EvictBlock drops the evicted rows' entries
        //      from the merge-mode map, so a post-eviction lookup returns null
        //      where a mode exists and the ANSWER changes rather than merely
        //      the cost.
        //
        // Cache.GetMergeModeWithoutHydrating (added by #2835) avoids both: it
        // reads the merge-mode side-map directly and never hydrates, touches or
        // trims, and it is called inline on a key the walk has just yielded, so
        // the row is resident by construction. This is the same pattern
        // BPlusLeafGrain.FrozenBaseline.cs uses, for the same reason.
        //
        // What the conversion buys: the whole-cache view called HydrateAll,
        // which ends in DetachSnapshot and is irreversible for the activation.
        // A leaf divides cheaply only while its frame is attached, so reading
        // every live raw entry - an ordinary read, nothing to do with splitting
        // - permanently forfeited the bounded division for that activation.
        //
        // What it does NOT buy, and must not be read as buying: a bound on peak
        // residency when the hydration budget is not smaller than the leaf. The
        // windows are only as sheddable as TrimToBudget makes them, and an
        // operator who raises LeafHydrationResidentBytes towards MaxLeafBytes
        // gets a walk that is windowed in shape and whole-leaf in cost
        // (issue #2836). LatticeOptionsResolver warns about that configuration;
        // the frame itself is retained either way since #2843.
        foreach (var (windowStart, windowEnd) in Cache.GetFullScanWindowsWithoutHydrating())
        {
            foreach (var (key, lww) in Cache.EnumerateRange(windowStart, windowEnd))
            {
                if (pendingKeys.TryGetValue(key, out var pending))
                {
                    var status = ResolveReadOutcome(outcomes, pending.txid, pendingKeys.Count);
                    var visibility = AtomicVisibilityGate.ResolveKey(status, IsRecentlyTerminal(pending.txid), pending.value.IsTombstone || pending.value.IsExpired(nowTicks));
                    if (visibility == PendingReadOutcome.Hidden) continue;
                    if (visibility == PendingReadOutcome.SurfacePrepared)
                    {
                        result.Add(SayingItself(ToCopiedEntry(key, pending.txid, pending.value)));
                        continue;
                    }
                    // InFlight, Aborted, or already-terminal orphan - fall through to Entries
                    // (pre-saga visibility). See GetWithPendingAsync.
                }
                if (lww.IsTombstone || lww.IsExpired(nowTicks)) continue;
                result.Add(SayingItself(new LwwEntry(key, InItsPlace(key, lww), Cache.GetMergeModeWithoutHydrating(key))
                {
                    DeletedUpTo = DeletedUpTo(key, lww), OpenChanges = OpenChangesToName(key), OpenReplacements = OpenReplacementsToName(key),
                }));
            }
        }
        foreach (var (key, pending) in pendingKeys)
        {
            if (Cache.ContainsKey(key)) continue;
            var status = ResolveReadOutcome(outcomes, pending.txid, pendingKeys.Count);
            if (AtomicVisibilityGate.ResolveKey(status, IsRecentlyTerminal(pending.txid), pending.value.IsTombstone || pending.value.IsExpired(nowTicks)) != PendingReadOutcome.SurfacePrepared) continue;
            result.Add(SayingItself(ToCopiedEntry(key, pending.txid, pending.value)));
        }
        return result;
    }

    /// <inheritdoc />
    public async Task<LeafLiveRawEntriesPage> GetLiveRawEntriesAndNextSiblingAsync()
    {
        var entries = await GetLiveRawEntriesAsync();
        return new LeafLiveRawEntriesPage { Entries = entries, NextSibling = state.State.NextSibling, KeyRange = CurrentKeyRange() };
    }

    /// <summary>
    /// Returns all key-value entries in this leaf including tombstones,
    /// preserving the original <see cref="Orleans.Lattice.Primitives.LwwValue{T}"/> timestamps.
    /// Internal method for unit testing - not exposed on the grain interface
    /// to avoid Orleans generic type serialization issues.
    /// <para>
    /// Walks budget-sized windows rather than the whole-cache view (issue
    /// #2368). It does hand back a copy of every row, so its own peak is the
    /// whole leaf either way - but that copy is the caller's and is released
    /// with it, whereas the whole-cache view additionally ends in
    /// DetachSnapshot and leaves the CACHE fully resident for the rest of the
    /// activation. Residency is incidental to this operation, not required by
    /// it, so there is nothing here to keep resident afterwards.
    /// </para>
    /// </summary>
    internal Task<Dictionary<string, LwwValue<byte[]>>> GetAllRawEntriesAsync()
    {
        var result = new Dictionary<string, LwwValue<byte[]>>(Cache.Count);
        foreach (var (windowStart, windowEnd) in Cache.GetFullScanWindowsWithoutHydrating())
        {
            foreach (var (key, lww) in Cache.EnumerateRange(windowStart, windowEnd))
            {
                result[key] = lww;
            }
        }
        return Task.FromResult(result);
    }

    public Task<SplitResult?> MergeManyAsync(Dictionary<string, LwwValue<byte[]>> entries, bool isCrossShardMigration = false) =>
        MergeManyCoreAsync(entries, isCrossShardMigration, WalRoutingStamp.Unstamped);

    /// <inheritdoc />
    public Task<SplitResult?> MergeManyStampedAsync(Dictionary<string, LwwValue<byte[]>> entries, bool isCrossShardMigration, WalRoutingStamp routing) =>
        MergeManyCoreAsync(entries, isCrossShardMigration, StampedRouting(routing));

    private async Task<SplitResult?> MergeManyCoreAsync(Dictionary<string, LwwValue<byte[]>> entries, bool isCrossShardMigration, WalRoutingStamp routing)
    {
        var notes = CopyBatch.TakeNotes();
        using var routingMutation = EnterLeafRoutingMutation();
        await AwaitReplayBarrierAsync();

        EnsureInternalOrigin(LatticeOperation.Write);
        // The rows of another tree replace what is confirmed here and older, as a plain write does (issue #7131). A page that is joined says itself what it has.
        var confirmedElsewhere = isCrossShardMigration || LatticeCrdtJoinMergeContext.Current ? null : await ConfirmBeforeMergeAsync(entries);
        using var _mutationScope = EnterMutationScope();
        // Recovery: if a previous split was interrupted, complete it first.
        // The batch is then routed by the declared span below, not by
        // SplitKey / SplitSiblingId: a new division can start while this turn
        // is suspended in the recovery, and those fields would then name its
        // sibling before it is initialised, losing every entry forwarded there
        // (issue #3583). The span forward also carries the shadow markers for
        // the rows it moves (#3117), as the removed recovery-only forward did.
        // The recovered split is kept alongside whatever the batch produces
        // (issue #3523).
        SplitResult? recovered = null;
        if (NeedsSplitRecovery)
        {
            recovered = await RecoverSplitForWriteAsync();
        }

        if (entries.Count == 0)
        {
            return recovered;
        }

        // Declared-span admission (see BPlusLeafGrain.SpanAdmission.cs).
        //
        // This deliberately applies to cross-shard migration imports as well.
        // An earlier revision exempted them, reasoning that migration is a
        // topology-seeding operation whose coordinator places rows deliberately
        // and sets the destination's range as a separate step, so its keys are
        // legitimately outside the range at the moment they arrive. The premise
        // is sound but the exemption is not needed to honour it, because the
        // seeding shape is already admitted by two independent properties of
        // the admission path itself:
        //
        //   * a destination whose range has not been set yet has two null
        //     bounds, so HasDeclaredSpan is false and ContainsOutOfSpanKey
        //     returns false without a single comparison; and
        //   * a freshly-seeded destination has no chain pointers yet, so
        //     TryResolveSpanForwardTarget resolves nothing and
        //     ForwardOutOfSpanMergeAsync falls open to the local commit.
        //
        // On the seeding shape the exemption was therefore already a no-op, and
        // the only shape it actually changed was the one it was never meant to
        // cover: a leaf whose span was narrowed by its OWN split, receiving a
        // late import for a key that split moved to its sibling. There the
        // exemption re-created the key locally as an IsMigrated=true pre-saga
        // row on a leaf that no longer owns it. The asymmetric
        // migration-vs-foreground guard in MergeIntoStateAsync cannot suppress
        // that row, because that guard fires only when the destination already
        // holds a non-migrated entry for the key and split had removed the row
        // entirely. The next split then handed the stale row forward into the
        // live topology, where it was served as a torn read (issue #3117).
        //
        // Routing the import to the leaf that actually declares the key fixes
        // that at the seam where ownership is decided, and leaves the saga
        // machinery untouched.
        SplitResult? forwardedSplit = null;
        if (ContainsOutOfSpanKey(entries))
        {
            (entries, forwardedSplit) = await ForwardOutOfSpanMergeAsync(entries, isCrossShardMigration, routing, notes);
            if (entries.Count == 0)
            {
                return SplitResult.Combine(recovered, forwardedSplit);
            }
        }

        var (stranded, mergeAppended) = await MergeIntoStateAsync(entries, isCrossShardMigration, routing, notes, confirmedElsewhere);

        SplitResult? splitResult = null;
        var mergeOptions = await GetOptionsAsync();
        if (IsLeafOverCapacity(mergeOptions.MaxLeafKeys, mergeOptions.MaxLeafBytes))
        {
            state.State.DividesOnAfterMerge |= ShardRootGrain.HoldsMoreThanALeaf(entries, mergeOptions);
            splitResult = await SplitIfNeededUnderGateAsync(mergeOptions.MaxLeafKeys, mergeOptions.MaxLeafBytes, ownMutationScopes: 1);
        }

        if (stranded is not null)
        {
            forwardedSplit = SplitResult.Combine(
                forwardedSplit,
                await RelocateStrandedAsync(stranded, isCrossShardMigration));
        }

        // The batch is applied, its stranded rows relocated (issue #5572).
        if (mergeAppended)
        {
            ReleaseLiveAppendApplied();
        }

        return SplitResult.Combine(recovered, SplitResult.Combine(splitResult, forwardedSplit));
    }

    /// <summary>Whether <paramref name="entries"/> are the tombstones of one range delete, or could be.</summary>
    private static bool AreOneRangeDelete(Dictionary<string, LwwValue<byte[]>> entries)
    {
        if (entries.Count < 2)
            return false;

        LwwValue<byte[]>? first = null;
        foreach (var value in entries.Values)
        {
            first ??= value;
            if (!value.IsTombstone || value.IsMigrated || value.Timestamp != first.Value.Timestamp
                || value.OriginClusterId != first.Value.OriginClusterId || !AreEqual(value.VectorClock, first.Value.VectorClock))
                return false;
        }

        return true;

        static bool AreEqual(VersionVector? x, VersionVector? y) =>
            ReferenceEquals(x, y) || (x is not null && y is not null && x.DominatesOrEquals(y) && y.DominatesOrEquals(x));
    }

    /// <summary>
    /// Whether a migration brings a newer delete of a key that is deleted here already, as a range delete leaves it
    /// that also walks a merge's receiving shard. It is taken, or an atomic batch that was prepared between the two
    /// deletes would find only the older one here, and a scan would show its value (issue #7069). No value is lost by
    /// that. Not in a finalise drain: this shard owns the key by then, and what it has written is newer whatever the
    /// stamps say.
    /// </summary>
    private static bool IsNewerDeleteOfADeletedKey(in LwwValue<byte[]> existing, in LwwValue<byte[]> incoming) =>
        existing.IsTombstone && incoming.IsTombstone && incoming.Timestamp > existing.Timestamp && !LatticeFinaliseDrainContext.IsActive;

    /// <summary>
    /// Durably commits and applies a merge batch. Returns the entries a split
    /// interleaved with the WAL append has since moved out of this leaf's
    /// declared span, or <see langword="null"/> when there are none. The
    /// caller must hand them to <see cref="RelocateStrandedAsync"/>, and, when
    /// the batch was appended, then release its live-append count
    /// (<see cref="ReleaseLiveAppendApplied"/>).
    /// </summary>
    private async Task<(Dictionary<string, LwwValue<byte[]>>? Stranded, bool Appended)> MergeIntoStateAsync(
        Dictionary<string, LwwValue<byte[]>> entries, bool isCrossShardMigration, WalRoutingStamp routing, SplitTransferScope.Notes notes, Dictionary<string, List<Guid>>? confirmedElsewhere = null)
    {
        // Track the high-water timestamp of the incoming batch so we can
        // (a) advance state.State.Clock past it (audit bug #3), and (b)
        // publish it as Version[ReplicaId] so LeafCacheGrain delta checks
        // detect the new entries. See MergeEntriesAsync for the full
        // invariant.
        //
        // WAL-as-sole-commit-point: every accepted entry is durably
        // committed by appending a LatticeMutation { Kind = Set | Delete,
        // IsMerge = true, ... } to the per-shard WAL via ICommitLogWriter
        // before the in-memory projection mutation. The asymmetric
        // migration-vs-foreground guard runs first and silently drops
        // imports that lose to an authoritative foreground commit on
        // the destination - those skipped entries are not appended to
        // the WAL because they are not committed.
        //
        // A leaf that has opened since does not know by itself which batches have ended here.
        entries = AsLeftByEndedReplacements(RowNotes.TakeFrom(entries, OldestBatchStillOpen(), out var saidInRows), ref notes);
        if (notes.DeletesUnknownUpTo is null && MayNameInRows && (isCrossShardMigration || LatticeCrdtJoinMergeContext.Current))
            notes = NotesInRows(entries, saidInRows);
        if (notes.OpenChanges is not { Count: 0 } && (isCrossShardMigration || LatticeCrdtJoinMergeContext.Current))
            await EnsureTerminalWitnessHydratedAsync();

        var withEnds = (notes.OpenChanges is null || notes.Silent is { Count: > 0 }) && (isCrossShardMigration || LatticeCrdtJoinMergeContext.Current) ? KeysWithEnds(entries) : null;
        var writer = ResolveCommitLogWriter();
        var treeId = state.State.TreeId ?? string.Empty;
        var shardIndex = state.State.ShardIndex ?? 0;
        var maintenance = LatticeMaintenanceContext.Current;
        var transactionId = LatticeTransactionContext.Current;
        var maxIncoming = HybridLogicalClock.Zero;
        var appliedAny = false;
        Dictionary<string, LwwValue<byte[]>>? stranded = null;
        Dictionary<string, LatticeMergeMode>? joinedModes = null;
        // Copied deletes and plain values that find a batch's change open: its end waits for them, as for a delete of this leaf's own.
        List<DeleteBeingLogged>? overOpenChanges = null;
        List<(Guid Batch, string Key)>? settledElsewhere = null;
        // The changes that ended here and that a copy lacks: they are in the row it leaves.
        Dictionary<string, EndedChange[]>? lacking = null;
        // What each accepted row was joined with, or found: the stamp the row had then.
        List<(HybridLogicalClock Found, HybridLogicalClock? Delete, bool IsAnew)>? joinedWith = null;
        Dictionary<string, RaisedUnder>? raisedUnder = null;

        // step 0 (filter + build) - first pass classifies each incoming
        // entry under the asymmetric migration-vs-foreground rule
        // (described in detail below), and builds the per-entry mutation
        // envelope and post-stamping LwwValue used by both the WAL
        // append and the projection apply. The per-key WAL grain hop
        // that used to run inside this loop has been collapsed into a
        // single batched ICommitLogWriter.AppendManyAsync dispatch
        // below, matching the foreground SetManyAsync fast path and
        // the MergeEntriesAsync sibling fast path. Cross-shard migration
        // (the dominant caller, via online-reshard and shard splits)
        // gets the same O(1) grain-hop savings as the foreground path.
        //
        // Allocation note: the `accepted` work list is only materialised
        // on the cross-shard migration path, where (a) the asymmetric
        // guard may filter entries so step 2 cannot iterate `entries`
        // directly, and (b) each surviving entry's `toStore` value
        // differs from `incoming` (it carries IsMigrated=true). On the
        // non-migration path every incoming entry survives unchanged,
        // so step 2 iterates `entries` directly and the per-batch
        // `KeyValuePair<string, LwwValue<byte[]>>[]` backing array
        // (~64 B per entry, ~16 KiB on a default-size leaf) is not
        // allocated.
        WalRecord[]? walEntries = null;
        var walCount = 0;
        var walRented = false;
        var appended = false;
        List<KeyValuePair<string, LwwValue<byte[]>>>? accepted = null;
        // A split's migration import joins CRDT rows (issue #4613), and so does a
        // resize or snapshot mirror or drain that opts in (issue #4618).
        var joinCrdt = isCrossShardMigration || LatticeCrdtJoinMergeContext.Current;
        // What a peer's range delete, or one that a view follows, brings here: logged as one record
        // that lists the keys, like the range delete it comes from (issue #7055).
        // Row by row all the same if batches are open or have just ended, or a row here is newer: then a key can keep a change.
        // A row that loses to the one here replaces nothing. What a confirmed batch still brings is added to that one.
        var hasLost = false;
        foreach (var key in confirmedElsewhere?.Keys.Where(key => IsNewerChangeBeingLogged(key, entries[key].Timestamp)
            || (Cache.TryPeekRow(key, out var row, out _) && row.Timestamp >= entries[key].Timestamp)).ToArray() ?? [])
            hasLost |= confirmedElsewhere!.Remove(key);
        var isRangeDelete = !hasLost && !isCrossShardMigration && transactionId == Guid.Empty && AreOneRangeDelete(entries)
            && !(joinCrdt && (MayMeetChanges(notes) || entries.Any(entry => IsOutlivedByCrdtRow(entry.Key, entry.Value.Timestamp))));
        if (writer is not null && entries.Count > 0)
        {
            // Threshold-gated pooling, mirroring CommitSetManyAsync; see
            // MergeEntriesAsync for the rationale. The guard below can reject
            // entries, so the batch is tracked by write index rather than by
            // entries.Count.
            walRented = entries.Count >= CommitSetManyPoolThreshold;
            walEntries = walRented
                ? ArrayPool<WalRecord>.Shared.Rent(entries.Count)
                : new WalRecord[entries.Count];
        }
        if (joinCrdt && entries.Count > 0)
            accepted = new List<KeyValuePair<string, LwwValue<byte[]>>>(entries.Count);

        try
        {
        try
        {
        foreach (var (key, incoming) in entries)
        {
            // Asymmetric migration-vs-foreground rule. Only fires on the
            // cross-shard migration callsites (TreeShardSplitGrain
            // -> ForwardMovedSlotEntriesAsync, and ShardRootGrain.Split.cs
            // shadow-forward). When the destination already has a
            // non-migration entry for the key, that entry is an
            // authoritative post-split foreground commit (a direct Set,
            // a saga's prepared-bucket drain, or a saga's cross-migration
            // LWW backstop) and MUST NOT be overwritten by a migration
            // import regardless of LWW HLC comparison: the migrated
            // record's HLC reflects the SOURCE leaf's accumulated clock
            // at migration time, which can dominate the freshly-created
            // destination's Clock at the time the foreground write landed
            // - even though the foreground write is logically newer
            // (post-split-routing-update) and the destination is the new
            // owner of the key.
            //
            // Non-migration callers (cross-cluster replication, tree-merge,
            // snapshot restore, intra-shard sibling-merge) use the
            // symmetric LWW-by-HLC contract: the incoming entry wins iff
            // its HLC dominates, regardless of the existing entry's
            // IsMigrated flag. For those callers the asymmetric guard
            // would silently drop legitimate higher-HLC imports and
            // tombstones (see the cross-cluster LWW contract tests).
            //
            // The Fix-M backstop pre-advance (BPlusLeafGrain.PendingTx.cs)
            // already handles the migration-FIRST, terminal-SECOND
            // ordering by Ticking the stamp past existing migrated
            // Entries' HLCs. This guard handles the reverse ordering
            // (terminal-FIRST on a fresh leaf, migration-SECOND with
            // an inverted HLC).
            LwwValue<byte[]> toStore;
            LatticeMergeMode? joinedAs = joinCrdt && !incoming.IsTombstone ? LatticeMergeMode.LwwRegister : null;
            // One that is older than the delete it finds is refused below, and names nothing.
            Cache.TryPeekRow(key, out var under, out _);
            // A copy that names the deletes under it needs none of the rules that guess at them.
            NoteOlderMayBeUnderValues(key);
            var isTold = joinedAs is not null && notes.KnowsDeletesUnder(key, incoming.Timestamp);
            if (isTold && CompareByTrueStamp(key, under, notes) is { } raised)
                (raisedUnder ??= new(StringComparer.Ordinal))[key] = raised;
            var told = isTold ? notes.KindOf(key) : null;
            if (joinedAs is not null && !isTold && IsOlderThanCopyUnder(key, incoming.Timestamp))
                continue;
            if (saidInRows.TryGetValue(key, out var said))
                TakeBackPlainValue(key, said);
            var ownDelete = NotedDeleteUnder(key);
            var buildsOnDelete = joinedAs is null || (under.IsTombstone && incoming.Timestamp < under.Timestamp)
                ? null
                : DeleteUnder(key, under, incoming.Timestamp, notes.DeleteUnder(key), isPlain: isTold && told is null && !IsCrdtRow(key));
            // A sweep of v10.6.0 passes a decided batch's change on as a plain value, which has replaced all that is older. The copy has the stamp of that change, and knows better.
            var isThatChange = told is not null && incoming.Timestamp == under.Timestamp && ownDelete == under.Timestamp && !IsCrdtRow(key);
            // The other shard still holds what this one has deleted since.
            if (joinedAs is not null && !under.IsTombstone && !isThatChange
                && (isTold ? !StandsOn(incoming.Timestamp, notes.DeleteUnder(key), buildsOnDelete) : IsBelowDeleteUnder(key, incoming.Timestamp)))
                continue;
            // Or all of this one's row was deleted where the copy comes from. Not a plain value that was
            // written here after the move: it is the newer one, whatever its stamp says. In a resize it is not: this leaf's clock has passed every stamp that the source
            // had given before anybody could write here, so what is older came from there.
            var isOutdated = isTold && !under.IsTombstone && (under.IsMigrated || IsCrdtRow(key) || (joinCrdt && !isCrossShardMigration)) && !StandsOn(under.Timestamp, ownDelete, buildsOnDelete);
            var startsAnew = joinedAs is not null && AddsNothingTo(incoming, under);
            isOutdated |= startsAnew;
            if (startsAnew && !(buildsOnDelete >= under.Timestamp))
                buildsOnDelete = under.Timestamp;
            var settled = joinCrdt ? SettledWhereItComesFrom(key, incoming, notes) : null;
            // A plain value that was written here has replaced all that is older, in a tree that does not declare its kind. The copy says no more than what is over.
            // So has one that a move brought here, over what the tree before a resize still says of its row when a batch ends.
            // And one that this very move has brought, over its last page: a leaf there that has opened since the map changed can have added an old change to an old row, and says no more of it.
            var isPlainHere = joinCrdt && !IsCrdtTree && incoming.Timestamp < under.Timestamp && (HasReplacedWhatIsOlder(key, under) || ((!isCrossShardMigration || LatticeFinaliseDrainContext.IsActive) && IsOlderThanCopiedValue(key, incoming.Timestamp, under)));
            var stays = joinCrdt && (isPlainHere || (joinedAs is not null && AddsNothingTo(under, incoming)) || HasNothingToAdd(key, under, incoming, notes, withEnds));
            // As a copied delete that is older than what was written here.
            stays |= settled is not null && incoming.IsTombstone && !under.IsTombstone && under.Timestamp != default
                && (under.Timestamp > incoming.Timestamp || (isCrossShardMigration && !under.IsMigrated && !IsKeyMovedAway(key)))
                && !IsCopyWithEndedChanges(key, under);
            if (stays && (settled is null || !Cache.TryGetRow(key, out under)))
                continue;
            // The very row once more. Stored again it would lose what this leaf knows of its parts, and a batch's delete that ends later could not take the older ones out.
            var isThatRow = joinCrdt && isTold && settled is null && !under.IsTombstone && under.Timestamp >= incoming.Timestamp && NamedOpen(key, notes) is { Length: 0 } && !(notes.DeleteUnder(key) > ownDelete.GetValueOrDefault())
                && HasEndedSinceCopy(key, under) && under.Value.AsSpan().SequenceEqual(incoming.Value);
            if (isThatRow && _deletesFromPassedOnChanges?.Remove(key) != true)
                continue;
            // The log needs what the copy says of it all the same. But it keeps its stamp: what is written at the source stands on the one it has there, and would be refused here as older.
            isThatRow &= incoming.Timestamp == under.Timestamp && notes.DeleteUnder(key) == ownDelete;
            EndedChange[] kept = [];
            var kindOfAnew = LatticeMergeMode.LwwRegister;
            HybridLogicalClock replaces = default;
            HybridLogicalClock? replacedAt = null;
            var anew = joinCrdt && !stays ? MadeAnewFrom(key, under, incoming, notes, withEnds, ownDelete, isBehindSource: !isCrossShardMigration && notes.DeleteUnder(key) > ownDelete.GetValueOrDefault(), ref isOutdated, out kept, out kindOfAnew, out replaces) : null;
            if (kept.Length > 0)
                (lacking ??= new(StringComparer.Ordinal))[key] = kept;
            if (anew is { IsTombstone: false } && incoming.IsTombstone)
            {
                NoteDeleteUnder(key, incoming.Timestamp);
                buildsOnDelete = NotedDeleteUnder(key);
            }

            if (isCrossShardMigration && joinedAs is not null && !isTold && under.Timestamp == default)
                NoteWhatWasPassedOver(key, incoming.Timestamp);
            if (stays)
            {
                // Logged once more, above the copy: the record says which batches are over, and an opening reads their ends after it.
                toStore = under with { Timestamp = TreeShardConsolidationGrain.JustAbove(under.Timestamp > incoming.Timestamp ? under.Timestamp : incoming.Timestamp) };
                joinedAs = isPlainHere ? null : Cache.GetMergeMode(key) ?? ResolveMergeMode();
                buildsOnDelete = isPlainHere ? null : ownDelete;
                if (joinedAs is { } kindOfRow)
                    (joinedModes ??= new(StringComparer.Ordinal))[key] = kindOfRow;
            }
            else if (anew is { } made)
            {
                toStore = isCrossShardMigration ? made with { IsMigrated = true } : made;
                joinedAs = toStore.IsTombstone ? null : kindOfAnew;
                if (!toStore.IsTombstone && kindOfAnew != LatticeMergeMode.LwwRegister)
                    (joinedModes ??= new(StringComparer.Ordinal))[key] = kindOfAnew;
                // It replaces the row, whatever stamp that has. A plain value says so by its own stamp. This leaf has to know it too: it can read again
                // what it had logged before.
                if (!toStore.IsTombstone)
                    buildsOnDelete = kindOfAnew is LatticeMergeMode.LwwRegister ? toStore.Timestamp : replaces;
                // Not if the row that is here stays: a delete that is passed on later can have the very stamp, and is no older than that.
                if (!isThatRow && RemovedUpTo(key, incoming, notes) is { } removed && NoteReplacedAt(key, toStore.IsTombstone ? toStore.Timestamp : buildsOnDelete!.Value, removed))
                    replacedAt = removed;
            }
            else if (joinCrdt
                && !isOutdated
                && Cache.TryGetRow(key, out var existing)
                // The row had expired before the copy was written, but may hold a batch that is open there and over here. What it holds stays, since that cannot be told apart, and its expiry does not hide the copy.
                && TryJoinMigratedCrdtRow(key, startsAnew ? existing with { ExpiresAtTicks = 0 } : existing, incoming, told, isTold || notes.IsSilent(key), out var joined, out var joinedMode))
            {
                // Under a new stamp the row would outlive an open batch's delete that it is older than, and under its own an opening would drop it.
                if (IsCrdtTree && notes.IsSilent(key) && incoming.Timestamp <= existing.Timestamp && joined.Value.AsSpan().SequenceEqual(existing.Value))
                {
                    if (joined.ExpiresAtTicks == existing.ExpiresAtTicks)
                        continue;
                    // Only a later expiry comes with it.
                    joined = joined with { Timestamp = TreeShardConsolidationGrain.JustAbove(existing.Timestamp) };
                }

                // Issue #4613: a CRDT key whose copy here took its own
                // contribution (the saga terminal's fold, a backstop, a direct
                // apply after the swap) is joined with the imported state, never
                // replaced by it nor kept in its place - each copy can hold a
                // contribution the other lacks.
                // What is changed after this names the plain value that is here. An opening has to find it under the joined row then, or it drops that as older.
                if (existing.Timestamp > (buildsOnDelete ?? default) && !existing.IsTombstone && HasReplacedWhatIsOlder(key, existing))
                    buildsOnDelete = existing.Timestamp;
                toStore = joined;
                joinedAs = joinedMode;
                (joinedModes ??= new(StringComparer.Ordinal))[key] = joinedMode;
            }
            else if (isCrossShardMigration
                && Cache.TryGetRow(key, out existing)
                && !existing.IsMigrated
                && !isOutdated
                && !WasGivenAway(key)
                && !IsNewerDeleteOfADeletedKey(existing, incoming))
            {
                // A row in a slot this leaf still holds sealed is not a
                // post-split foreground commit: the shard has refused every
                // write to that slot since a split took it away, so the row
                // predates the split. When a fold returns the slot here, the
                // donor's copy descends from it and must win by last-writer-
                // wins, or every write since the split reverts (issue #5130).
                // Not in a finalise drain: a fold has returned the slot before it,
                // so here this shard has given the slot away since it wrote the
                // row, and the drain's row is the older one (issue #7067).
                continue;
            }
            else
            {
                // Stamp IsMigrated=true ONLY on the cross-shard migration
                // callsite. Non-migration callers preserve the incoming entry's
                // own IsMigrated flag verbatim - that flag is normally `false`
                // for foreground writes on the source and `true` only when the
                // source-side entry was itself a migration import being
                // re-replicated / re-merged forward.
                toStore = isCrossShardMigration ? (incoming with { IsMigrated = true }) : incoming;
                if (told is { } kind)
                {
                    joinedAs = kind;
                    (joinedModes ??= new(StringComparer.Ordinal))[key] = kind;
                }
            }

            if (isThatRow)
                (toStore, buildsOnDelete, replacedAt) = (under, ownDelete, null);
            // The row goes on standing on what a batch's end has raised, and the record says so, with the true stamp. Nothing else in the log may say it yet: an opening can have carried the batch out.
            if (raisedUnder?.TryGetValue(key, out var standsOn) == true && !toStore.IsTombstone && toStore.Timestamp > standsOn.Raised && !(buildsOnDelete >= standsOn.Raised))
                (buildsOnDelete, replacedAt) = (standsOn.Raised, standsOn.True);
            if (toStore.Timestamp > maxIncoming)
                maxIncoming = toStore.Timestamp;
            // What is written while the copy is logged comes after it.
            if (joinCrdt && toStore.Timestamp > state.State.Clock)
                state.State.Clock = toStore.Timestamp;
            if (accepted is not null)
            {
                accepted.Add(new KeyValuePair<string, LwwValue<byte[]>>(key, toStore));
                (joinedWith ??= new(entries.Count)).Add((Cache.TryPeekRow(key, out var found, out _) ? found.Timestamp : HybridLogicalClock.Zero, buildsOnDelete, anew is not null || startsAnew));
            }

            // Beside a row that is made anew nothing may land: it would be taken for a part of the old one. Nor beside a copy that replaces an expired row, which the log drops with all that is in it.
            // The record of a plain row says what it replaces, or that it has lost. One as new as the row here is that row again. A change that comes before such a row is stored waits, as beside a delete.
            var saysWhatItReplaces = !joinCrdt && toStore.Timestamp != under.Timestamp && (IsCrdtRow(key) || Cache.HasReplacedCrdtRow(key) || HasOpenChangeOf(key) || confirmedElsewhere?.ContainsKey(key) == true);
            if ((saysWhatItReplaces && toStore.Timestamp > under.Timestamp) || (joinCrdt && (anew is not null || startsAnew || ((toStore.IsTombstone || buildsOnDelete == toStore.Timestamp || settled is not null) && HasOpenChangeOf(key)))))
                (overOpenChanges ??= []).Add(NoteDeleteBeingLogged(key, endExclusive: null));
            foreach (var batch in settled ?? [])
            {
                (settledElsewhere ??= []).Add((batch, key));
                (_settledByCopiesBeingLogged ??= []).Add((batch, key));
            }

            if (joinCrdt && (toStore.IsTombstone || buildsOnDelete == toStore.Timestamp) && NamedOpen(key, notes) is not null)
                TakeInPreparesPassedOver(key);
            if (walEntries is not null && !isRangeDelete)
            {
                walEntries[walCount++] = new WalRecord
                {
                    TreeId = treeId,
                    Op = toStore.IsTombstone ? MutationKind.Delete : MutationKind.Set,
                    Key = key,
                    Value = toStore.IsTombstone ? null : toStore.Value,
                    Timestamp = toStore.Timestamp,
                    IsTombstone = toStore.IsTombstone,
                    ExpiresAtTicks = toStore.IsTombstone ? 0 : toStore.ExpiresAtTicks,
                    OriginClusterId = toStore.OriginClusterId,
                    VectorClock = toStore.VectorClock,
                    TransactionId = transactionId,
                    Category = maintenance,
                    IsPrepared = false,
                    IsMerge = true,
                    ShardIndex = shardIndex,
                    IsMigrated = toStore.IsMigrated,
                    JoinedAs = joinedAs,
                    BuildsOnDelete = buildsOnDelete,
                    KnowsDeletes = isTold || anew is not null || stays,
                    ReplacedAt = replacedAt,
                    // A batch's change is in the counter that a copied delete removes, or another cluster's delete or plain write. An opening
                    // reads the batch's end after it, also if another batch's plain value had replaced the counter before.
                    // So it is with a copied plain value that names its own stamp: it replaced the counter.
                    // It does so whatever is here, for this leaf can hold that value already, or not have read the changes yet.
                    // And a copy that says what is open where it comes from says it of all that is older than what it stands on.
                    DeleteScope = settled is not null || anew is not null || (joinCrdt && joinedAs is LatticeMergeMode.LwwRegister && buildsOnDelete == toStore.Timestamp)
                        || (isTold && buildsOnDelete is not null && NamedOpen(key, notes) is not null)
                        // A delete that is here already and comes once more: a change that it named as open the first time, and does not any more, has been removed since. Only this record tells an opening.
                        || (joinCrdt && _carriedPreparesUpTo is not null && toStore.IsTombstone && under is { IsTombstone: true } && under.Timestamp == toStore.Timestamp && NamedOpen(key, notes) is not null)
                        // An opening has to know such a batch, as this leaf does: the change that its end brings counts, although it is older than the copy.
                        || (joinCrdt && joinedAs is null or LatticeMergeMode.LwwRegister && NamedOpen(key, notes) is { Length: > 0 })
                        || saysWhatItReplaces
                        || ((joinCrdt ? toStore.IsTombstone : !string.IsNullOrEmpty(toStore.OriginClusterId))
                            && under is { IsTombstone: false } && under.Timestamp != default && (IsCrdtRow(key) || Cache.HasReplacedCrdtRow(key)))
                        ? WithNamedOpen(!toStore.IsTombstone && joinedAs is not (null or LatticeMergeMode.LwwRegister) ? ScopeOfOpenBatches(key, settled) : ScopeOfDelete(key, toStore.Timestamp, settled ?? confirmedElsewhere?.GetValueOrDefault(key)), key, notes) : null,
                };
                walEntries[walCount - 1] = WithToldReplacements(walEntries[walCount - 1], entries[key], notes);
            }
        }

        }
        finally
        {
            // The true stamps are only for the comparison. Until the copy is stored, and if it is passed over or cannot be logged, the rows stand on what they stood on.
            foreach (var (key, raised) in raisedUnder?.ToArray() ?? [])
            {
                if (CountByRaisedStamp(key, raised) is { } counted && accepted?.Exists(row => row.Key == key) == true)
                    raisedUnder![key] = counted;
                else
                    raisedUnder!.Remove(key);
            }
        }

        if (walEntries is not null && isRangeDelete)
        {
            List<string> keys = [.. entries.Keys.Order(StringComparer.Ordinal)];
            var scope = ScopeOfRangeDelete(keys, confirmedElsewhere?.Values.SelectMany(static batches => batches));
            foreach (var listed in WalRecordBuilder.ListsForDeleteRange(keys))
            {
                walEntries[walCount++] = WalRecordBuilder.ForDeleteRange(
                    treeId, shardIndex, listed[0], listed[^1] + "\0", entries[listed[0]], listed) with
                {
                    Category = maintenance,
                    Delta = null,
                    Principal = null,
                    IsMerge = true,
                    DeleteScope = scope,
                };
            }

            // As for every range delete that comes without a ticket of the tree's fence.
            routing = WalRoutingStamp.Unstamped;
        }

        // step 1 (wal) - one batched dispatch for the whole accepted
        // batch. Recorded once on LeafWriteDuration tagged kind=merge;
        // see MergeEntriesAsync for the per-batch-recording rationale.
        if (walCount > 0)
        {
            var walStartTicks = Stopwatch.GetTimestamp();
            try
            {
                var mergeOffsets = await AppendMergedAsync(writer!, walEntries!, walCount, routing);
                NoteLiveAppendOffsets(walEntries!, walCount, mergeOffsets);
                appended = true;
                for (var i = 0; joinCrdt && i < walCount; i++)
                {
                    // A row that a resize or a snapshot copies has no mark. Until the leaf knows it as a counter,
                    // its delete counts as not named, or a stored snapshot would leave it out.
                    if (isCrossShardMigration || walEntries![i].JoinedAs is not LatticeMergeMode.LwwRegister)
                        NoteDeleteNamed(walEntries![i].Key, walEntries[i].BuildsOnDelete);
                }
            }
            finally
            {
                var elapsedMs = (Stopwatch.GetTimestamp() - walStartTicks) * 1000.0 / Stopwatch.Frequency;
                LatticeMetrics.LeafWriteDuration.Record(elapsedMs,
                    new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                    new KeyValuePair<string, object?>(LatticeMetrics.TagKind, "merge"),
                    LatticeTenantLabel.ForTree(treeId));
            }
        }
        }
        finally
        {
            if (walRented)
            {
                // See MergeEntriesAsync: the written prefix is cleared so no
                // merged value's string / byte[] / VersionVector references
                // stay reachable from a pool slot between rents.
                walEntries!.AsSpan(0, walCount).Clear();
                ArrayPool<WalRecord>.Shared.Return(walEntries!);
            }

            // The rows are stored below with no await between.
            overOpenChanges?.ForEach(static copy => copy.Dispose());
            settledElsewhere?.ForEach(settled => _settledByCopiesBeingLogged!.Remove(settled));
        }

        // step 2 (apply) - per-key LWW merge into the projection. On
        // the cross-shard migration path we iterate the post-filter
        // `accepted` list so guard-rejected entries are not applied;
        // on the non-migration path every entry survives unchanged and
        // we iterate `entries` directly to avoid the per-batch work
        // list allocation.
        foreach (var (key, raised) in raisedUnder?.ToArray() ?? [])
        {
            // Not if the row has come to stand on something else while the copy was logged.
            if (NotedDeleteUnder(key) == raised.Raised)
                CountByTrueStamp(key, raised);
            else
                raisedUnder!.Remove(key);
        }

        foreach (var (batch, key) in settledElsewhere ?? [])
        {
            if (IsCrdtChange(batch, key))
                CancelChange(batch, key);
            else
                SettleElsewhere(batch, key);
        }

        if (accepted is not null)
        {
            if (accepted.Count > 0)
            {
                for (var i = 0; i < accepted.Count; i++)
                {
                    // A change may have landed while the copy was being logged (issue #7038). It is
                    // not in the joined value, so the copy is joined with what the row holds now. A
                    // delete still being logged has to stay above the row, and then removes both. One
                    // that has landed since removed the copy too, whatever came after it.
                    var (key, value) = accepted[i];
                    var sent = entries[key].Timestamp;
                    var isTold = !value.IsTombstone && notes.KnowsDeletesUnder(key, sent);
                    var standsOnRaised = raisedUnder?.TryGetValue(key, out var raised) == true ? raised : (RaisedUnder?)null;
                    var (known, named) = (NotedDeleteUnder(key), joinedWith![i].Delete);
                    if (Cache.TryPeekRow(key, out var row, out _) && row.Timestamp != joinedWith![i].Found
                        && !(value.Timestamp == sent && !isTold && IsOlderThanCopyUnder(key, sent))
                        && (isTold ? StandsOn(value.Timestamp, named, known) && StandsOn(row.Timestamp, known, named) : !IsBelowDeleteUnder(key, value.Timestamp))
                        && DeleteBeingLoggedOver(key) is null
                        && Cache.TryGetRow(key, out row)
                        && TryJoinMigratedCrdtRow(key, row, value, isTold ? notes.KindOf(key) : null, isTold || notes.IsSilent(key), out var again, out var againAs))
                    {
                        value = again;
                        (joinedModes ??= new(StringComparer.Ordinal))[key] = againAs;
                        if (again.Timestamp > maxIncoming)
                            maxIncoming = again.Timestamp;
                    }

                    if (!isTold && value.Timestamp != sent)
                        NoteCopyUnder(key, sent);
                    var wasKnown = IsCrdtRow(key);
                    var below = NoteThatOutlives(key, sent);
                    var meets = joinCrdt && MayMeetChanges(notes);
                    var (mine, stampBefore) = (ListsBeforeCopy(key, notes), RowNow(key)?.Stamp);
                    StoreAdmittedEntry(key, value, ref stranded, isMerge: true);
                    if (meets && Cache.TryGetRow(key, out var now))
                    {
                        // By what the row holds now: an older copy has changed nothing in it.
                        var lacks = lacking?.GetValueOrDefault(key) ?? [];
                        NoteCopyBesideOpenChanges(key, now.Timestamp, entries[key], IsNoMoreThanCopy(key, now, entries[key], lacks), lacks, notes);
                    }

                    if (joinCrdt)
                        MarkOpenWhereItComesFrom(key, entries[key].Timestamp, RemovedUpTo(key, entries[key], notes), notes);
                    AdoptOpenReplacements(key, entries[key], stampBefore, mine, notes);
                    NoteRowBelowOpenDelete(key, below);
                    appliedAny = true;
                    if (value.IsTombstone || !joinCrdt || !Cache.TryPeekRow(key, out row, out _) || row.IsTombstone)
                        continue;

                    // StoreEntry evicts a key's recorded merge mode; a joined row is
                    // still a CRDT row, so a later import of the key joins again.
                    if (joinedModes?.TryGetValue(key, out var mode) == true && (wasKnown || row.Timestamp == value.Timestamp))
                        Cache.SetMergeMode(key, mode);
                    // A snapshot stored while the copy was logged can have dropped the delete: there was no row then.
                    if (joinedWith![i].Delete is { } delete && (joinedWith[i].IsAnew || _deletesUnderRows?.ContainsKey(key) != true))
                    {
                        NoteDeleteUnder(key, delete);
                        if (isCrossShardMigration || IsCrdtRow(key))
                            NoteDeleteNamed(key, delete);
                    }

                    NoteWhatTheCopySaid(key, isTold);
                    if (isTold)
                        NoteWhatACopyStandsOn(key, notes.DeleteUnder(key) ?? default);
                    if (standsOnRaised is { } before && row.Timestamp > before.Raised)
                        NoteDeleteUnder(key, before.Raised);
                }
            }
        }
        else
        {
            foreach (var (key, incoming) in entries)
            {
                StoreAdmittedEntry(key, incoming, ref stranded, isMerge: true);
                if (confirmedElsewhere?.GetValueOrDefault(key) is { } confirmed && Cache.TryPeekRow(key, out var stored, out _) && stored.Timestamp == incoming.Timestamp)
                    SettleWithDelete(key, confirmed);
                appliedAny = true;
            }
        }

        if (appliedAny)
        {
            // Advance the local HLC past the highest incoming timestamp so
            // subsequent local writes dominate the merged values (audit bug #3).
            if (maxIncoming > state.State.Clock)
                state.State.Clock = maxIncoming;
            PublishVersionAdvance(maxIncoming);
            BumpLocalRevision();
        }

        // step 3 (observer) - publish each applied entry to the silo-wide
        // IMutationObserver seam so downstream consumers (the compiled
        // authorization-policy snapshot maintainer, the membership cache,
        // the replication sink nudge) react to a replication-apply /
        // tree-merge / snapshot-restore write exactly as they do to a
        // foreground commit. Without this the receiver of a replicated
        // reserved-tree write converges in state but never rebuilds the
        // per-silo snapshot the enforcement path reads, so a cross-cluster
        // grant or revoke lands durably yet is never enforced on the peer
        // until an unrelated event happens to rebuild it.
        //
        // The cross-shard migration path is intentionally excluded: a
        // migration is an internal topology move of an already-authored
        // value, not a new logical mutation, so it must stay observationally
        // silent (matching MergeEntriesAsync). The HasObservers guard keeps
        // the common single-cluster case (no auth, no replication - no
        // observer registered) at a single branch check with no added cost,
        // and local foreground writes never reach this method, so no write
        // is double-published. A bulk append that fills a leaf through this
        // method stays silent, as its seeded leaves are
        // (LatticeSilentMergeContext). The publish runs under a commit-log scope so
        // a replication-aware observer recognises the source and does not
        // treat the apply as a fresh local authored write.
        if (!isCrossShardMigration && appliedAny && mutationObservers.HasObservers && !LatticeSilentMergeContext.Current)
        {
            using (LatticeCommitLogContext.BeginScope())
            {
                foreach (var (key, incoming) in entries)
                {
                    var published = Cache.TryGetRow(key, out var committed) ? committed : incoming;
                    if (published.IsTombstone)
                        await PublishDeleteAsync(key, published);
                    else
                        await PublishSetAsync(key, published);
                }
            }
        }

        // Forward the projection-hash delta to the parent internal
        // node. See MergeEntriesAsync for the no-op semantics. CRDT
        // merge is a structural apply - bypass the c2-xxviii
        // coalescing window.
        await PublishDigestUpwardInlineAsync();
        return (stranded, appended);
    }

    /// <summary>
    /// Set once <see cref="ClearGrainStateAsync"/> has deleted this leaf's row.
    /// From then on <see cref="PersistAsync"/> refuses, so nothing on this
    /// activation can write the row back (issue #4419).
    /// </summary>
    private bool _leafStateCleared;

    public Task ClearGrainStateAsync() => ClearGrainStateCoreAsync(forPurge: false);

    /// <inheritdoc />
    public Task ClearGrainStateForPurgeAsync() => ClearGrainStateCoreAsync(forPurge: true);

    /// <inheritdoc />
    public async Task<GrainId?> ClearGrainStateAndGetNextSiblingAsync(bool forPurge)
    {
        var next = state.State.NextSibling;
        await ClearGrainStateCoreAsync(forPurge);
        return next;
    }

    private async Task ClearGrainStateCoreAsync(bool forPurge)
    {
        using var routingMutation = EnterLeafRoutingMutation();

        // The tree id is cleared with the row, but the append-epoch retirement
        // below needs it to address the tree's WAL partitions (epic #5605).
        var fenceTreeId = state.State.TreeId;

        // A purge commits to clearing this leaf before anything is cleared (issue
        // #4700): the mark is what lets a recovery of the tree re-create the leaf
        // empty, and tell it apart from a leaf whose row was lost. A failure here
        // clears nothing, and the purge retries.
        if (forPurge && RowRecord is { } purgeRecord)
        {
            await purgeRecord.MarkPurgeClearedAsync();
        }

        // Retire the replay BEFORE the clear (issue #2871). The replay now runs
        // concurrently with requests, so an in-flight one would otherwise
        // re-hydrate the cache from the WAL immediately after this clear -
        // resurrecting, in memory, exactly the state the purge was asked to
        // remove, in the window before the deactivation below takes effect.
        RetireReplayBarrier();

        // Retire the materialiser pins BEFORE the clear too, and for a stricter
        // reason than ordering hygiene (issue #3101). The pins' consumer ids are
        // derived from state.State.TreeId, which the clear nulls, so after it
        // they cannot be computed at all. A pin left behind here is a permanent
        // WAL retention floor: the GC resolves the leaf, activates it, finds no
        // tree id bound, and gets NotDriven for the life of the deployment.
        //
        // A purge only NAMES the pins here and retires them last, once the row is
        // gone (issue #4700). A purge interrupted between the two leaves the leaf
        // marked but rowful, and recovery hands its data back: had its pins gone
        // first, the WAL GC - floored by the tree's other leaves alone - could trim
        // past its durable checkpoint, and the recovered leaf would latch
        // LeafProjectionStaleException. Once the row is gone the pins protect
        // nothing; one left by an interruption is retired by the GC's orphan sweep,
        // which finds no tree id bound, or replaced by the block pin a re-create seeds.
        var pins = await ResolveMaterialiserPinRetirementAsync();
        if (!forPurge)
        {
            await RetireMaterialiserPinsAsync(pins);
        }

        // Stop any new snapshot capture, and let one already under way land,
        // before the snapshot storage is deleted below (issue #4383). A capture
        // suspended on its store write would otherwise land after the delete and
        // leave a fresh snapshot behind for a leaf that no longer exists.
        _snapshotStorageRetired = true;
        await WaitForSnapshotCaptureToDrainAsync();

        await _persistWriteGate.WaitAsync().ConfigureAwait(true);
        try
        {
            await state.ClearStateAsync();

            // Nothing may write the row back now (issue #4419). The deactivation
            // below runs the checkpoint-flush barrier, which used to persist an
            // advance still pending from before the clear onto the cleared, default
            // state: a row holding only the checkpoint, with no tree id, that nothing
            // references and nothing ever clears. The pending advance describes rows
            // that no longer exist, so it is discarded, and the latch makes any other
            // persist on this activation fail instead of re-creating the row. Both
            // are set only once the clear has succeeded: a failed clear leaves the
            // leaf intact and still able to persist. Both are set under the
            // persist-write gate, so an interleaved persist (issue #4914) waiting
            // on it observes the latch rather than re-creating the row.
            _pendingCheckpointOffsetsByPartition = null;
            _leafStateCleared = true;
        }
        finally
        {
            _persistWriteGate.Release();
        }

        try
        {
            // The leaf's snapshot lives in separate grain-state rows keyed by the
            // leaf's own identity: a manifest row and one row per segment. They
            // used to be left behind by every path that removes a leaf - purge,
            // retirement, empty-leaf reclaim and orphan repair all funnel through
            // here - so they accumulated in storage for good (issue #4383).
            //
            // Deleted only AFTER the leaf's own state, because a leaf that still
            // has state may still be activated and rehydrated from its snapshot,
            // and one whose snapshot is gone but whose checkpoint still claims the
            // trimmed prefix cannot activate at all - which would leave no way to
            // retry this clear. A cleared leaf has no tree id and never hydrates.
            //
            // A failure propagates. Every caller treats a throw as "clear still
            // owed" and retries - the shard root's owed-clear record for reclaim
            // and orphan repair, the tree-deletion retry for purge and retirement
            // - and re-running this method on a leaf whose state is already
            // cleared is idempotent and resumes the snapshot clear where it left off.
            await ClearSnapshotStorageAsync();

            // The applied-terminal witness sidecar is keyed by the leaf too
            // (issue #4545), and goes with it on the same terms.
            await ClearTerminalWitnessSidecarAsync();

            // The leaf's WAL append-epoch entries and epoch row go with it too
            // (epic #5605), whether or not the fence gate is open. Each partition
            // raises its retired floor to the higher of the entry and the epoch row
            // before deleting the entry (#5641), so neither a surviving duplicate nor
            // one that has written its row but not yet its entry can share an epoch
            // with a leaf re-created under this id. Best effort: a failure is logged
            // and leaves the rows in place, which is safe, and the WAL GC's
            // orphan-pin retirement retires what a failed clear left.
            await RetireAppendEpochAsync(fenceTreeId);

            // Its hand-off marker row goes with it too (epic #5605, member 2).
            await ClearHandOffMarkerAsync();

            // The row record goes last of all (issue #4654): until it is deleted, a
            // rowless activation of this leaf fails closed, so an interrupted clear
            // never leaves a leaf that reads as empty while its snapshot survives.
            // A purge keeps it, marked as cleared by the purge, for recovery to
            // find (issue #4700); the purge deletes it once the shard is purged.
            if (!forPurge)
            {
                await ClearRowRecordAsync();
            }

            // Not only for a purge: a leaf that was still opening can have reported its position after
            // its pins were taken back above, and that pin would hold the log until the WAL GC's orphan
            // sweep (issue #7121). Without a tree id it reports nothing any more.
            await RetireMaterialiserPinsAsync(pins);
        }
        finally
        {
            context.Deactivate(new DeactivationReason(DeactivationReasonCode.ApplicationRequested, "Tree purged"));
        }
    }

    /// <summary>
    /// Waits, for at most <see cref="SnapshotCaptureDrainTimeout"/>, for a
    /// snapshot capture already under way on this activation to finish.
    /// </summary>
    /// <exception cref="InvalidOperationException">The capture did not finish in time; the clear must be retried.</exception>
    private async Task WaitForSnapshotCaptureToDrainAsync()
    {
        if (_snapshotCaptureDrained is not { } drained)
        {
            return;
        }

        try
        {
            await drained.Task.WaitAsync(SnapshotCaptureDrainTimeout).ConfigureAwait(true);
        }
        catch (TimeoutException ex)
        {
            throw new InvalidOperationException(
                $"Leaf {context.GrainId} could not be cleared: a snapshot capture was still in flight after {SnapshotCaptureDrainTimeout}. The clear stays owed and is retried.",
                ex);
        }
    }

    /// <summary>
    /// Deletes this leaf's snapshot storage: the manifest row and every segment
    /// row (issue #4383). A leaf without a Guid key has no snapshot grain.
    /// </summary>
    private Task ClearSnapshotStorageAsync()
    {
        if (!context.GrainId.TryGetGuidKey(out var leafKey, out _))
        {
            return Task.CompletedTask;
        }

        return grainFactory.GetGrain<ILeafSnapshotStorageGrain>(leafKey).ClearAsync(CancellationToken.None);
    }
}
