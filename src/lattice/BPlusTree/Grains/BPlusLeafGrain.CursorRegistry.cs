using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Cursor-registry integration partial for <see cref="Orleans.Lattice.BPlusTree.Grains.BPlusLeafGrain"/>.
/// Reports the leaf's highest applied <see cref="HybridLogicalClock"/> to
/// the silo-scoped <see cref="ILeafCursorReporter"/> after every successful
/// projection-checkpoint persist so the per-shard WAL GC pins its trim
/// point under the slowest local consumer (the leaf-as-materialiser).
/// <para>
/// Lazy and zero-cost when nothing drives the projection: the helper is a
/// branch check + early return when <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.Clock"/> is
/// still <see cref="HybridLogicalClock.Zero"/>. The
/// <see cref="ILeafCursorReporter"/> is registered by default (an in-memory
/// reporter wired by <c>AddLattice</c>), so the leaf reports its applied
/// frontier into the always-on cursor registry on every host and the WAL
/// saturation sampler's drain-lag back-pressure is live for every write
/// workload. The durable-pin mirror on
/// <see cref="ILeafCursorReporter.NoteDurableMaterialiserFrontier"/> is a
/// no-op until the host opts into <c>AddWalCursorRegistry</c> (directly or
/// via the WAL GC / views / replication / storage packages), which swaps in
/// the durable-pin-aware reporter; until then the in-memory report still
/// flows and the WAL GC behaves identically to its pre-promotion baseline.
/// </para>
/// <para>
/// Failures to advance the cursor are logged-and-swallowed at warning
/// level: the cursor is monotonic by construction so the next successful
/// flush catches up, and a transient registry hiccup must not stall the
/// foreground write path or block the leaf's own checkpoint advance.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// Cached <see cref="ILeafCursorReporter"/> resolved from
    /// <see cref="IGrainContext.ActivationServices"/> on first use.
    /// Normally non-<c>null</c>: <c>AddLattice</c> registers an in-memory
    /// reporter by default. <c>null</c> only on a host that has stripped
    /// even that default registration, in which case the cursor-report
    /// path is a no-op.
    /// </summary>
    private ILeafCursorReporter? _cursorReporter;

    /// <summary>
    /// <see langword="true"/> once the lazy resolution of
    /// <see cref="_cursorReporter"/> has run. The resolution is a single
    /// dictionary lookup; caching the outcome (including the
    /// <c>null</c> result) avoids paying it on every successful flush.
    /// </summary>
    private bool _cursorReporterResolved;

    /// <summary>
    /// Cached consumer id template of the form
    /// <c>_lattice_materialiser_{treeId}_{leafGrainId}</c> for the
    /// single-partition shape, or the partition-suffixed form
    /// <c>_lattice_materialiser_{treeId}_{leafGrainId}_{partition}</c>
    /// when <see cref="LatticeOptions.WalPartitions"/> > 1. Computed
    /// once on first use; <c>null</c> when <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.TreeId"/>
    /// is unset (system-tree leaves and tests that bypass tree
    /// initialisation), in which case the cursor-report path is a
    /// no-op.
    /// </summary>
    private string? _cachedConsumerIdBase;

    /// <summary>
    /// <see langword="true"/> once this activation has published its first real
    /// (non-Zero) checkpoint frontier through
    /// <see cref="ILeafCursorReporter.FlushDurableMaterialiserFrontierAsync"/>.
    /// The first crossing from the seeded <see cref="HybridLogicalClock.Zero"/>
    /// block pin to a real frontier goes through the batched flush - one
    /// round-trip per routed pin shard - rather than the per-consumer debounced
    /// mirror, so the durable retention floor leaves Zero promptly instead of
    /// waiting on the debounce window. Every subsequent checkpoint advance falls
    /// back to the cheap debounced fire-and-forget mirror, so the steady-state
    /// checkpoint path stays allocation- and round-trip-light.
    /// </summary>
    private bool _durableFrontierBarriered;

    /// <summary>
    /// Per partition, the highest offset this activation has published through
    /// the awaited batched flush (<see cref="FlushDurableMaterialiserFrontierAsync"/>)
    /// and seen acknowledged, or <see langword="null"/> before the first such
    /// flush (issue #3599). The debounced mirror on
    /// <see cref="ReportCursorIfActiveAsync"/> never updates it: that mirror is
    /// fire-and-forget, so an offset it carried is not known to have landed.
    /// <see cref="IsDurablePinBehindBankableOffset"/> reads it so the
    /// coverage-lag tick republishes only when a partition's bankable pin,
    /// <c>min(persisted, coverage)</c>, is above what an awaited flush is known
    /// to have written.
    /// </summary>
    private long[]? _lastBankedDurablePinOffsets;

    /// <summary>
    /// Whether this deactivation's teardown tail has acknowledged a pin batch
    /// the <c>frontier_pin</c> barrier may elide against (issue #3643). Reset
    /// at the start of every graceful deactivation.
    /// </summary>
    private bool _deactivationPinAcknowledged;

    /// <summary>
    /// Per partition, the highest frontier this deactivation's tail has had
    /// acknowledged. Meaningful only while <see cref="_deactivationPinAcknowledged"/>;
    /// allocated once and reused.
    /// </summary>
    private HybridLogicalClock[]? _deactivationAckedFrontiers;

    /// <summary>
    /// Per partition, the highest offset this deactivation's tail has had
    /// acknowledged. Meaningful only while <see cref="_deactivationPinAcknowledged"/>;
    /// allocated once and reused.
    /// </summary>
    private long[]? _deactivationAckedOffsets;

    /// <summary>
    /// Reports the leaf's current projection HLC to the registered
    /// <see cref="ILeafCursorReporter"/>, lazy-gated on
    /// <c>state.State.Clock &gt; HybridLogicalClock.Zero</c>. Called from
    /// <see cref="FlushPendingCheckpointAsync"/> after every successful
    /// persist. Under multi-partition WAL the leaf reports
    /// one cursor per partition so the per-shard WAL GC trims each
    /// partition independently against its own slowest consumer.
    /// </summary>
    /// <remarks>
    /// A failed per-partition cursor report is contained and logged here. The
    /// method as a whole is NOT guaranteed never to throw (an earlier summary
    /// said it was): reading grain state, resolving options, and the durable
    /// pin flush can all throw, most notably "Attempt to access an invalid
    /// activation" once a deactivation deadline has torn the activation down
    /// (issue #3393). Its caller, the checkpoint-flush tail, contains and
    /// counts that.
    /// </remarks>
    /// <param name="publishDurablePin">
    /// Whether to follow the cursor report with the durable pin publish (the
    /// batched flush on the first real frontier, the debounced mirror
    /// thereafter). <see langword="false"/> only on the teardown persist's tail,
    /// which publishes the pin itself through the awaited batched flush -
    /// first before its snapshot recheck (issue #3393), then again after it
    /// only when the recheck's capture was kept (issue #3599) - so a
    /// fire-and-forget mirror queued behind it would be redundant work on a
    /// path with a deadline.
    /// </param>
    private async Task ReportCursorIfActiveAsync(bool publishDurablePin = true)
    {
        var clock = state.State.Clock;
        if (clock <= HybridLogicalClock.Zero)
        {
            return;
        }

        var reporter = ResolveCursorReporter();
        if (reporter is null)
        {
            return;
        }

        var idBase = ResolveConsumerIdBase();
        if (idBase is null)
        {
            return;
        }

        // Issue #6226: a leaf of a discarded physical tree (an undone resize's
        // destination) must not re-register what the discard deregistered. Only
        // the cached verdict is read here - no grain hop on a live tree's
        // checkpoint path; the probe runs once per activation, before the
        // replay (ProbeDiscardedTreeOnActivationAsync). The first report after a
        // discard verdict unregisters this leaf's consumers once, clearing what
        // an earlier activation re-published; it runs after the replay permit,
        // so its options read is a cache hit (issue #2871).
        if (_physicalTreeDiscarded)
        {
            await RetireDiscardedTreePinsOnceAsync();
            StandDownRetiredTreeLeaf();
            return;
        }

        var treeId = state.State.TreeId!;
        var options = await GetOptionsAsync();
        var partitionCount = Math.Max(1, options.WalPartitions);

        for (var partition = 0; partition < partitionCount; partition++)
        {
            var consumerId = BuildConsumerId(idBase, partition, partitionCount);
            try
            {
                // The registry's checkpoint offset is advisory: only the drain-lag
                // sampler reads it, never a retention floor (the durable pin below
                // keeps the persisted checkpoint). It is the APPLIED position, so a
                // born leaf whose hinted checkpoint is held back from persistence
                // until a capture covers it (#5877, H2) does not read as lagging
                // from the partition's first append (#5969). A partition the live
                // advance moved last reports its cursor - the WAL GC reads it - and
                // withdraws its offset: that checkpoint is no drain claim (#5981).
                if (IsLiveAdvancedPartition(partition))
                {
                    await reporter.ReportAsync(treeId, consumerId, clock, CancellationToken.None);
                    await reporter.ClearCheckpointAsync(treeId, consumerId, partition, CancellationToken.None);
                }
                else
                {
                    await reporter.ReportCheckpointAsync(treeId, consumerId, clock,
                        partition, GetCurrentCheckpointForPartition(partition), CancellationToken.None);
                }
            }
            catch (Exception ex)
            {
                var logger = context.ActivationServices?
                    .GetService<ILoggerFactory>()?
                    .CreateLogger<BPlusLeafGrain>();
                logger?.LogWarning(
                    ex,
                    "Failed to report leaf cursor for tree {TreeId} consumer {ConsumerId} at HLC {Cursor}; will retry on next checkpoint flush.",
                    treeId,
                    consumerId,
                    clock);
            }
        }

        // Durable pin mirror. The first time this activation crosses from the
        // seeded Zero block pin to a real frontier we publish through the
        // batched flush (one round-trip per routed pin shard) so the durable
        // retention floor leaves Zero promptly; every subsequent advance uses
        // the cheap per-consumer debounced mirror. The pin store coalesces the
        // durable write itself in both cases - a pin that lags the leaf's true
        // frontier only retains more WAL, which is always GC-safe. Skipped when
        // the caller has already published the pin itself (issue #3393).
        if (!publishDurablePin)
        {
            return;
        }

        if (_drivePinQuiet && _durableFrontierBarriered)
        {
            // #6166: a stall drive inside its pin-publish interval; see IsDrivePinPublishDue.
            return;
        }

        if (!_durableFrontierBarriered)
        {
            await FlushDurableMaterialiserFrontierAsync();
            _durableFrontierBarriered = true;
        }
        else
        {
            var partitionsWithLiveData = WithUnreplayedPartitionsLive(ComputePartitionsWithLiveData(partitionCount));
            var emptyClock = StoredClock(ClockBelowWritesInFlight(clock));
            var partitionsWithEmptyWal = await ComputeEmptyWalPartitionsAsync(
                partitionCount, partitionsWithLiveData, treeId);
            if (_leafStateCleared)
            {
                return;
            }

            for (var partition = 0; partition < partitionCount; partition++)
            {
                var consumerId = BuildConsumerId(idBase, partition, partitionCount);
                var (frontier, offset) = ResolveDurablePinForPartition(
                    partition, clock, emptyClock, partitionsWithLiveData, partitionsWithEmptyWal);
                reporter.NoteDurableMaterialiserFrontier(
                    treeId, consumerId, frontier, offset);
            }
        }
    }

    /// <summary>
    /// The <c>frontier_pin</c> graceful-deactivation barrier: publishes the
    /// durable pin through <see cref="FlushDurableMaterialiserFrontierAsync"/>,
    /// and SKIPS rather than faults once the deactivation deadline has torn the
    /// activation down (issue #3393).
    /// </summary>
    /// <remarks>
    /// <para>
    /// Before the fix this barrier threw "Attempt to access an invalid
    /// activation" from its first state read whenever an earlier barrier had
    /// consumed the deadline, which was the norm in the recorded drain. It now
    /// checks the token before that read and skips, and catches the same
    /// fault if the teardown lands mid-flush. Both are counted on the existing
    /// <c>frontier_pin</c> reason of
    /// <see cref="LatticeMetrics.LeafDeactivationBarrierFailures"/> and logged
    /// as a teardown skip.
    /// </para>
    /// <para>
    /// The catch is deliberately narrow: an <see cref="InvalidOperationException"/>
    /// only, only while the deadline token is cancelled, and never a
    /// <see cref="ILatticeDomainFault"/>, which is a real domain refusal rather
    /// than a torn-down activation. The same exception with the token NOT
    /// cancelled still propagates, into the barrier's own fault containment,
    /// so a genuine defect is still reported as a fault.
    /// </para>
    /// <para>
    /// Since issue #3643 the barrier resolves the pin exactly as before and
    /// then ELIDES the pin-store call when the resolved batch is dominated by
    /// what the teardown persist's tail acknowledged in this deactivation; see
    /// <see cref="IsDominatedByDeactivationPinAcknowledgement"/> for the rule
    /// and its safety and liveness argument. An elided barrier is counted on
    /// <see cref="LatticeMetrics.LeafDeactivationBarrierElided"/> and still
    /// records its duration.
    /// </para>
    /// </remarks>
    /// <param name="cancellationToken">The deactivation deadline.</param>
    internal async Task FlushDurableMaterialiserFrontierOnDeactivateAsync(CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            RecordDeactivationBarrierSkip(LatticeMetrics.DeactivationBarrierFrontierPin, fault: null);
            return;
        }

        try
        {
            await FlushDurableMaterialiserFrontierCoreAsync(DurablePinFlushPurpose.DeactivationBarrier, cancellationToken);
        }
        catch (InvalidOperationException ex)
            when (cancellationToken.IsCancellationRequested && ex is not ILatticeDomainFault)
        {
            RecordDeactivationBarrierSkip(LatticeMetrics.DeactivationBarrierFrontierPin, ex);
        }
    }

    /// <summary>
    /// Publishes this leaf's current real checkpoint frontier as a WAL
    /// retention pin (one per WAL partition) via
    /// <see cref="ILeafCursorReporter.FlushDurableMaterialiserFrontierAsync"/>,
    /// gated on <c>Clock &gt; Zero</c> except for the never-written release
    /// described below. Unlike the per-consumer debounced mirror
    /// on <see cref="ReportCursorIfActiveAsync"/>, the whole partition set goes
    /// in one batched round-trip per routed pin shard and is merged into the
    /// durable store's monotonic-max state immediately, so the trim floor
    /// reflects this leaf's checkpoint without waiting on a debounce window.
    /// <para>
    /// For a never-written leaf (<c>Clock == Zero</c>) the flush publishes only
    /// when at least one partition resolves to the <c>(Zero, X)</c> release of
    /// issue #3453 - a scanned-through <b>persisted</b> checkpoint <c>X &gt;= 0</c>
    /// on a partition with no live row - and is otherwise a no-op exactly as
    /// before. The in-memory registry is untouched on this path;
    /// <see cref="ReportCursorIfActiveAsync"/> keeps its <c>Clock &gt; Zero</c>
    /// guard, so the registry still never receives a Zero cursor.
    /// </para>
    /// The store's own durable write is coalesced (see
    /// <see cref="ILeafCursorReporter.FlushDurableMaterialiserFrontierAsync"/>);
    /// a pin that lags this leaf's true frontier only retains more WAL and is
    /// always GC-safe. Called on the first real-frontier checkpoint of an
    /// activation and again on graceful deactivation (after the final checkpoint
    /// flush) so a leaf that goes dormant leaves its frontier behind for the
    /// WAL GC. Idempotent (the pin store's monotonic-max merge no-ops a
    /// stale/equal frontier); a no-op when the host has no
    /// cursor reporter (pre-WAL), the tree id is unset, or the leaf has not
    /// checkpointed yet. It is NOT guaranteed never to throw (an earlier
    /// summary said it was): it reads grain state, which throws "Attempt to
    /// access an invalid activation" once the activation has been torn down,
    /// and the reporter honours the token. The deactivation barrier calls it
    /// through <see cref="FlushDurableMaterialiserFrontierOnDeactivateAsync"/>,
    /// which turns that teardown case into a counted skip (issue #3393); every
    /// other caller contains it itself.
    /// </summary>
    /// <param name="cancellationToken">
    /// Deadline for the flush. This runs on the deactivation path, where
    /// Orleans awaits <c>OnDeactivateAsync</c> under a deactivation deadline
    /// and reports a <c>TaskCanceledException</c> from its own frame when the
    /// hook overruns - so a flush that ignores the token cannot be interrupted,
    /// the grain never returns in time, and the caller's exception handling
    /// never gets the chance to swallow it (issue 1965). Passing the token
    /// through lets the flush abandon promptly. Abandoning is NOT made safe by
    /// a later re-report: a leaf that deactivates is typically not reactivated
    /// for a long time, and its last published pin holds the shared WAL's trim
    /// floor until it is. It is safe because the teardown persist publishes its
    /// own pin before this barrier runs: once before its snapshot recheck
    /// (issue #3393), and again after it when a capture the recheck kept
    /// restamped coverage (issue #3599), so an abandoned flush here leaves the
    /// pin at <c>min(final persisted checkpoint, coverage)</c> rather than at an
    /// older value; and a pin that lags only retains more WAL.
    /// </param>
    /// <remarks>
    /// <see langword="internal"/> rather than private so the #3476 clamp and
    /// #3453 never-written fixtures can drive the batched publisher directly
    /// with a pending advance above the persisted checkpoint. Since issue #3393
    /// no deactivation barrier reaches this with that shape - the expired-deadline
    /// publisher those fixtures used now skips - so a direct call is the only
    /// way to keep the clamp observable.
    /// </remarks>
    internal Task<int> FlushDurableMaterialiserFrontierAsync(CancellationToken cancellationToken = default)
        => FlushDurableMaterialiserFrontierCoreAsync(DurablePinFlushPurpose.Ordinary, cancellationToken);

    /// <summary>
    /// Why a batched durable pin flush is running, which decides whether its
    /// acknowledgement is recorded for, or checked against, the
    /// <c>frontier_pin</c> barrier elision (issue #3643).
    /// </summary>
    private enum DurablePinFlushPurpose
    {
        /// <summary>Any flush outside the graceful-deactivation hook. Banks on acknowledgement only.</summary>
        Ordinary,

        /// <summary>
        /// The teardown persist tail's publish (before and after its snapshot
        /// recheck). Its acknowledgement is the only one the barrier may elide against.
        /// </summary>
        DeactivationTail,

        /// <summary>The <c>frontier_pin</c> barrier. Elided when dominated by a <see cref="DeactivationTail"/> acknowledgement.</summary>
        DeactivationBarrier,
    }

    /// <summary>
    /// The body of <see cref="FlushDurableMaterialiserFrontierAsync"/>, with the
    /// deactivation elision of issue #3643 selected by <paramref name="purpose"/>.
    /// </summary>
    /// <param name="purpose">Which caller is flushing; see <see cref="DurablePinFlushPurpose"/>.</param>
    /// <param name="cancellationToken">As for <see cref="FlushDurableMaterialiserFrontierAsync"/>.</param>
    private async Task<int> FlushDurableMaterialiserFrontierCoreAsync(
        DurablePinFlushPurpose purpose,
        CancellationToken cancellationToken)
    {
        // Issue #3453: a never-written leaf (Clock == Zero) is no longer turned
        // away here unconditionally. Its release branches resolve to
        // (Zero, -1), which is byte-identical to the block pin, so for it the
        // only expressible release is (Zero, X) with X its PERSISTED
        // checkpoint - see the never-written arm of
        // ResolveDurablePinForPartition. The flush therefore still returns
        // without publishing unless at least one partition resolves through
        // that arm; every other Zero-clock outcome is exactly the pin the
        // activation seed already published, so skipping it keeps this path
        // byte-identical to before for every leaf the fix does not release.
        var clock = state.State.Clock;
        var neverWritten = clock <= HybridLogicalClock.Zero;

        var reporter = ResolveCursorReporter();
        if (reporter is null)
        {
            return 0;
        }

        var idBase = ResolveConsumerIdBase();
        if (idBase is null)
        {
            return 0;
        }

        // Issue #6226: a leaf already known to belong to a discarded physical tree
        // publishes nothing - the discard deregistered its pins, and a re-publish
        // would hold the shared WAL until a purge. Only the cached verdict is read
        // here (free); the probe itself runs once per activation, before the replay.
        if (_physicalTreeDiscarded)
        {
            return 0;
        }

        var treeId = state.State.TreeId!;
        var options = await GetOptionsAsync();
        var partitionCount = Math.Max(1, options.WalPartitions);

        // Issue #4634: the record that a snapshot was kept must be durable before
        // any pin that licenses the WAL GC to trim behind that snapshot.
        await PersistKeptSnapshotCoverageMarkerAsync();

        // An empty partition would keep its block pin, and with it the whole tree's log, if the leaf's row had
        // never been stored with a clock (issue #7059). At most once in the life of a leaf.
        if (!neverWritten && _clockInRow <= HybridLogicalClock.Zero)
            await PersistAsync();

        var partitionsWithLiveData = WithUnreplayedPartitionsLive(ComputePartitionsWithLiveData(partitionCount));
        var emptyClock = StoredClock(ClockBelowWritesInFlight(clock));
        if (neverWritten && !HasNeverWrittenScannedThroughPartition(partitionCount, partitionsWithLiveData))
        {
            return 0;
        }

        var partitionsWithEmptyWal = await ComputeEmptyWalPartitionsAsync(
            partitionCount, partitionsWithLiveData, treeId);

        // Its pins have been taken back; a report from before that must not bring them back (issue #7121).
        if (_leafStateCleared)
        {
            return 0;
        }

        var reports = new MaterialiserPinReport[partitionCount];
        var releases = 0;
        for (var partition = 0; partition < partitionCount; partition++)
        {
            var consumerId = BuildConsumerId(idBase, partition, partitionCount);
            var (frontier, offset) = ResolveDurablePinForPartition(
                partition, clock, emptyClock, partitionsWithLiveData, partitionsWithEmptyWal,
                releaseNeverWrittenScannedThrough: true);
            reports[partition] = new MaterialiserPinReport(consumerId, frontier, offset);

            if (neverWritten)
            {
                // Issue #3453: count the partitions released as (Zero, X), for
                // the same reason the #3103 releases below are counted - the
                // drive's replay-based predicate cannot score a release whose
                // leaf has no applied data. The #3103 arm is NOT counted for a
                // never-written leaf: it resolves to (Zero, -1), the block pin.
                // Nor is a scanned-through partition with no durable snapshot
                // coverage: it keeps the block until a capture covers it (issue
                // #4523).
                if (offset >= 0 && IsNeverWrittenScannedThroughPartition(partition, partitionsWithLiveData))
                {
                    releases++;
                }

                continue;
            }

            // Count the partitions this flush released under the #3103 rule -
            // ones that held live rows and no checkpoint, and so would have
            // published a permanent block pin, but whose WAL turned out to be
            // empty. The starvation drive needs this to answer honestly whether
            // it lifted anything, because its replay-based predicate cannot
            // see a release it did not reach through a replay.
            if (partitionsWithEmptyWal is not null
                && partition < partitionsWithEmptyWal.Length
                && partitionsWithEmptyWal[partition]
                && partitionsWithLiveData[partition]
                && GetCurrentCheckpointForPartition(partition) < 0)
            {
                releases++;
            }
        }

        // Issue #4523: a never-written leaf none of whose scanned-through
        // partitions is snapshot-covered resolves every partition to the block
        // pin the activation seed already published, so it publishes nothing -
        // the same no-op as the #3453 early return above.
        if (neverWritten && releases == 0)
        {
            return 0;
        }

        // Issue #3643: the frontier_pin barrier elides the pin-store call when
        // the batch it just resolved - exactly as it always has - is dominated
        // on both axes, partition by partition, by what this deactivation's
        // tail had acknowledged. Checked after the #3453 early return above and
        // after the release counting, so neither changes shape.
        if (purpose == DurablePinFlushPurpose.DeactivationBarrier
            && IsDominatedByDeactivationPinAcknowledgement(reports))
        {
            RecordDeactivationBarrierElision();
            return releases;
        }

        var acknowledged = await reporter.FlushDurableMaterialiserFrontierAsync(
            treeId, reports, cancellationToken);

        // Issue #3643 (clarification A): the reporter swallows a faulted shard
        // write, so returning normally is NOT acknowledgement. Bank - and so
        // stand down the #3599 coverage-lag trigger that reads the bank - only
        // when every shard write for this batch landed.
        if (acknowledged)
        {
            RecordBankedDurablePinOffsets(reports);
            if (purpose == DurablePinFlushPurpose.DeactivationTail)
            {
                RecordDeactivationPinAcknowledgement(reports);
            }
        }

        return releases;
    }

    /// <summary>
    /// Discards any acknowledgement recorded for the <c>frontier_pin</c>
    /// elision, so the barrier can elide only against a publish of the
    /// deactivation now starting (issue #3643).
    /// </summary>
    private void ResetDeactivationPinAcknowledgement() => _deactivationPinAcknowledged = false;

    /// <summary>
    /// Records a batch the pin store acknowledged from this deactivation's
    /// teardown tail, merged by per-partition maximum on each axis
    /// independently, exactly as the pin store merges it (issue #3643).
    /// </summary>
    /// <remarks>
    /// A later tail publish that is NOT acknowledged leaves the record as it
    /// was: the earlier batch did land, so it is still a true lower bound on
    /// what the pin store holds, and the barrier's dominance check compares
    /// the fresh resolution against it anyway.
    /// </remarks>
    private void RecordDeactivationPinAcknowledgement(MaterialiserPinReport[] reports)
    {
        var frontiers = _deactivationAckedFrontiers;
        var offsets = _deactivationAckedOffsets;
        var fresh = !_deactivationPinAcknowledged;
        if (frontiers is null || offsets is null || frontiers.Length != reports.Length || offsets.Length != reports.Length)
        {
            frontiers = new HybridLogicalClock[reports.Length];
            offsets = new long[reports.Length];
            _deactivationAckedFrontiers = frontiers;
            _deactivationAckedOffsets = offsets;
            fresh = true;
        }

        for (var i = 0; i < reports.Length; i++)
        {
            var report = reports[i];
            if (fresh)
            {
                frontiers[i] = report.Frontier;
                offsets[i] = report.CheckpointOffset;
            }
            else
            {
                if (report.Frontier > frontiers[i])
                {
                    frontiers[i] = report.Frontier;
                }

                offsets[i] = Math.Max(offsets[i], report.CheckpointOffset);
            }
        }

        _deactivationPinAcknowledged = true;
    }

    /// <summary>
    /// Whether the <c>frontier_pin</c> barrier's freshly resolved
    /// <paramref name="reports"/> are dominated by the pin batch this
    /// deactivation's teardown tail had acknowledged, so publishing them would
    /// be a no-op merge (issue #3643).
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>The rule.</b> Every partition must have an in-deactivation
    /// acknowledgement, and its resolved pin must be dominated on BOTH axes:
    /// frontier HLC and offset, each <c>&lt;=</c> the acknowledged value.
    /// The pin store merges the two axes by independent monotonic maximum, so
    /// a report dominated on both changes nothing, and one exceeding either
    /// does. One partition that is not dominated - a capture raised its
    /// coverage, a write advanced the clock, or a #3103 / #3453 release
    /// resolved above the acknowledged record - sends the FULL batch, never a
    /// partial one. With no acknowledgement recorded (no pending advance, so
    /// no tail ran; or every tail publish faulted, was cancelled, or went
    /// unacknowledged) the barrier always publishes.
    /// </para>
    /// <para>
    /// <b>Safety.</b> Eliding cannot cost data. It skips only a report the
    /// pin store's merge would have discarded; and even where the store's
    /// durable copy has regressed below the acknowledgement, a lower durable
    /// pin is always GC-safe - it can only retain more WAL, never let the GC
    /// trim past this leaf's durable checkpoint or coverage.
    /// </para>
    /// <para>
    /// <b>Liveness, and why only THIS deactivation counts.</b> The pin store's
    /// durable write is coalesced, so a pin-store activation lost inside its
    /// coalescing window after acknowledging a merge can regress the durable
    /// pin. The barrier's re-merge is what heals that, and a leaf that
    /// deactivates may stay dormant for a long time with nothing else ever
    /// republishing it. Trusting an acknowledgement from earlier in the
    /// activation's life, possibly hours old, would remove that last healing
    /// publish; trusting only the tail's acknowledgement from moments earlier
    /// in the same teardown bounds the exposure to one coalescing window. The
    /// cost of that bound is WAL retention, never correctness.
    /// </para>
    /// <para>Allocates nothing: it compares against arrays allocated once and reused.</para>
    /// </remarks>
    /// <param name="reports">The batch the barrier resolved, one report per partition.</param>
    private bool IsDominatedByDeactivationPinAcknowledgement(MaterialiserPinReport[] reports)
    {
        if (!_deactivationPinAcknowledged)
        {
            return false;
        }

        var frontiers = _deactivationAckedFrontiers;
        var offsets = _deactivationAckedOffsets;
        if (frontiers is null || offsets is null
            || frontiers.Length != reports.Length || offsets.Length != reports.Length)
        {
            return false;
        }

        for (var i = 0; i < reports.Length; i++)
        {
            if (reports[i].Frontier > frontiers[i] || reports[i].CheckpointOffset > offsets[i])
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Records the offsets an acknowledged batched flush published, merged by
    /// per-partition maximum exactly as the pin store merges them (issue #3599).
    /// </summary>
    private void RecordBankedDurablePinOffsets(MaterialiserPinReport[] reports)
    {
        var banked = _lastBankedDurablePinOffsets;
        if (banked is null || banked.Length < reports.Length)
        {
            var grown = new long[reports.Length];
            for (var i = 0; i < grown.Length; i++)
            {
                grown[i] = banked is not null && i < banked.Length ? banked[i] : -1L;
            }

            banked = grown;
            _lastBankedDurablePinOffsets = grown;
        }

        for (var i = 0; i < reports.Length; i++)
        {
            banked[i] = Math.Max(banked[i], reports[i].CheckpointOffset);
        }
    }

    /// <summary>
    /// Whether any partition's bankable durable pin,
    /// <c>min(persisted checkpoint, durable snapshot coverage)</c>, is a real
    /// offset above the highest offset this activation's awaited batched flush
    /// is known to have published for it (issue #3599).
    /// </summary>
    /// <remarks>
    /// <para>
    /// This is the coverage-lag tick's trigger for the permit-free republish.
    /// The bankable value is the same clamp <see cref="ResolveDurablePinForPartition"/>
    /// applies to a data-bearing partition, so a <see langword="true"/> answer
    /// means a flush now would publish something higher than any acknowledged
    /// flush has, and a <see langword="false"/> answer means it could not.
    /// </para>
    /// <para>
    /// It deliberately does not trust the debounced mirror: an offset carried
    /// only by that fire-and-forget write may never have landed, which is how a
    /// write-idle leaf's pin froze below its persisted checkpoint. It allocates
    /// nothing and makes no call, so it is cheap enough to evaluate on every tick.
    /// </para>
    /// </remarks>
    /// <param name="partitionCount">The configured WAL partition count.</param>
    private bool IsDurablePinBehindBankableOffset(int partitionCount)
    {
        var banked = _lastBankedDurablePinOffsets;
        for (var partition = 0; partition < partitionCount; partition++)
        {
            var bankable = Math.Min(
                GetPersistedCheckpointForPartition(partition),
                DurableSnapshotCoverageForPartition(partition));
            if (bankable < 0)
            {
                continue;
            }

            var published = banked is not null && partition < banked.Length ? banked[partition] : -1L;
            if (bankable > published)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Whether <paramref name="partition"/> of a never-written leaf
    /// (<c>Clock == Zero</c>) has a durable scanned-through checkpoint it may
    /// publish as a <c>(Zero, X)</c> release (issue #3453), decided by
    /// <see cref="LeafDurablePinCore.IsNeverWrittenScannedThrough"/> on the
    /// <b>persisted</b> checkpoint, never the pending one
    /// (<see cref="GetCurrentCheckpointForPartition"/>).
    /// </summary>
    private bool IsNeverWrittenScannedThroughPartition(int partition, bool[] partitionsWithLiveData)
        => LeafDurablePinCore.IsNeverWrittenScannedThrough(
            partitionsWithLiveData[partition],
            GetPersistedCheckpointForPartition(partition));

    private bool HasNeverWrittenScannedThroughPartition(int partitionCount, bool[] partitionsWithLiveData)
    {
        for (var partition = 0; partition < partitionCount; partition++)
        {
            if (IsNeverWrittenScannedThroughPartition(partition, partitionsWithLiveData))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Seeds the durable WAL materialiser pin store with this leaf's
    /// persisted checkpoint frontier (which may be
    /// <see cref="HybridLogicalClock.Zero"/> for a leaf that has activated
    /// but never checkpointed). Unlike <see cref="ReportCursorIfActiveAsync"/>
    /// this is <b>not</b> gated on <c>Clock &gt; Zero</c>: a Zero seed is a
    /// deliberate "block" pin that keeps the WAL head retained for a
    /// never-checkpointed leaf across a restart, closing the edge where a
    /// leaf has applied and shipped a write but never produced a checkpoint.
    /// Reports to the in-memory registry are skipped for the Zero case (a
    /// Zero cursor would either be rejected or pin the trim point at offset
    /// zero); only the durable, GC-floor-only pin is seeded. The seed uses
    /// the same per-partition consumer-id shape as
    /// <see cref="ReportCursorIfActiveAsync"/> so a later real-frontier
    /// report advances the same key rather than orphaning the Zero seed.
    /// Never throws.
    /// <para>
    /// The offset half of the seed is coverage-gated through
    /// <see cref="ResolveDurablePinForPartition"/>, exactly as
    /// <see cref="ReportCursorIfActiveAsync"/> and
    /// <see cref="FlushDurableMaterialiserFrontierAsync"/> are, and for the same
    /// reason. The two dimensions of the pin merge <b>independently</b> and both
    /// monotonically (<c>WalMaterialiserPinGrain.Merge</c>), so a Zero frontier
    /// does <em>not</em> neutralise an over-reported offset: the offset is
    /// recorded permanently and no later, correctly-gated report can lower it.
    /// A leaf can hold a checkpoint at or past a WAL offset its durable snapshot
    /// does not cover while its clock is still Zero - replay bumps the
    /// per-partition checkpoint for entries it <em>skips</em> because they route
    /// to another leaf's key range, which never advances this leaf's clock - so
    /// seeding the raw checkpoint publishes an offset floor beyond durable
    /// coverage. That floor outlives the Zero block: once the leaf takes real
    /// data and its first gated flush releases the frontier, the stale
    /// over-advanced offset is still the merged maximum, and the shared-shard
    /// WAL GC is authorised to trim a prefix no cold rebuild can replay
    /// (<c>LeafProjectionStaleException</c>).
    /// </para>
    /// <para>
    /// Note that the frontier half is inert at this seam - the sole caller
    /// (<c>OnActivateAsync</c>) invokes this only when
    /// <c>Clock &lt;= HybridLogicalClock.Zero</c>, and every branch of
    /// <see cref="ResolveDurablePinForPartition"/> returns either that clock or
    /// the literal Zero, so the seeded frontier is Zero either way. The gate is
    /// therefore doing offset work only, which is precisely why its absence here
    /// was survivable rather than harmless.
    /// </para>
    /// <para>
    /// The seed deliberately does <b>not</b> opt in to the never-written
    /// <c>(Zero, X)</c> release of issue #3453, although it runs only for a
    /// Zero-clock leaf. That release publishes the <b>persisted</b>
    /// scanned-through checkpoint and is reserved for the flush paths - the
    /// starvation drive, which persists the replay's advance before it
    /// publishes, and the deactivation barrier. At activation the seed has no
    /// such ordering to rely on, and the hazard described above is precisely a
    /// Zero-clock offset published from this seam; keeping the seed on the
    /// coverage-gated arms leaves its behaviour byte-identical to before.
    /// </para>
    /// </summary>
    private async Task SeedDurableMaterialiserFrontierAsync()
    {
        // Issue #6226: a discarded tree's leaf seeds no block pin either.
        if (_physicalTreeDiscarded)
        {
            return;
        }

        var reporter = ResolveCursorReporter();
        if (reporter is null)
        {
            return;
        }

        var idBase = ResolveConsumerIdBase();
        if (idBase is null)
        {
            return;
        }

        var treeId = state.State.TreeId!;
        var clock = state.State.Clock;
        var options = await GetOptionsAsync();
        var partitionCount = Math.Max(1, options.WalPartitions);
        var partitionsWithLiveData = WithUnreplayedPartitionsLive(ComputePartitionsWithLiveData(partitionCount));
        var emptyClock = StoredClock(ClockBelowWritesInFlight(clock));
        var partitionsWithEmptyWal = await ComputeEmptyWalPartitionsAsync(
            partitionCount, partitionsWithLiveData, treeId);
        if (_leafStateCleared)
        {
            return;
        }

        for (var partition = 0; partition < partitionCount; partition++)
        {
            var consumerId = BuildConsumerId(idBase, partition, partitionCount);
            var (frontier, offset) = ResolveDurablePinForPartition(
                partition, clock, emptyClock, partitionsWithLiveData, partitionsWithEmptyWal);
            reporter.NoteDurableMaterialiserFrontier(
                treeId, consumerId, frontier, offset);
        }
    }

    /// <summary>
    /// Whether <see cref="ProbeDiscardedTreeOnActivationAsync"/> has already run
    /// for this activation, so the retention probe costs at most one hop per
    /// activation and never one per checkpoint.
    /// </summary>
    private bool _physicalRetentionProbedOnActivation;

    /// <summary>
    /// Whether this activation has already unregistered its consumers after a
    /// discard verdict, so the report path does it once (issue #6226).
    /// </summary>
    private bool _discardedTreePinsRetired;

    /// <summary>
    /// Unregisters this leaf's materialiser consumers once per activation after a
    /// <see cref="PhysicalTreeRetention.Discarded"/> verdict (issue #6226),
    /// clearing whatever it re-published after the discard deregistered the
    /// tree. Never called for a deleted (recoverable) tree, whose pins still
    /// protect the log its leaves would replay. Fault-contained: a failed
    /// retirement is logged and left to the WAL GC's discarded-tree sweep.
    /// </summary>
    private async Task RetireDiscardedTreePinsOnceAsync()
    {
        if (_discardedTreePinsRetired)
        {
            return;
        }

        _discardedTreePinsRetired = true;
        await RetireMaterialiserPinsAsync(await ResolveMaterialiserPinRetirementAsync());
    }

    /// <summary>
    /// Probes the physical tree's retention once per activation, before the
    /// activation replay can persist a checkpoint and so before any cursor
    /// report, pin seed, or durable pin flush (issue #6226). A leaf of a
    /// discarded tree (an undone resize's destination) that is activated after
    /// the discard - by a WAL GC drive, a sweep, or a stray call - would
    /// otherwise re-register the cursors and re-publish the durable pins the
    /// discard deregistered, and nothing clears them again until a purge. On
    /// <see cref="PhysicalTreeRetention.Discarded"/> the verdict is cached and
    /// every publish path reads only that flag; the first report then
    /// unregisters the leaf's own consumers and stands it down. This method
    /// reads no options, because it runs before the replay permit warms them
    /// (issue #2871). Fails open: a faulted probe reads as live. Only a resize
    /// copy (<c>{logical}/resized/{op}</c>) can be discarded, so an ordinary
    /// tree's activation makes no hop, and a cold start or bulk load of a large
    /// tree does not fan every leaf into its tree deletion grain.
    /// </summary>
    private async Task ProbeDiscardedTreeOnActivationAsync()
    {
        if (_physicalRetentionProbedOnActivation)
        {
            return;
        }

        _physicalRetentionProbedOnActivation = true;
        var treeId = state.State.TreeId;
        if (string.IsNullOrEmpty(treeId) || TreeDeletionGrain.ResizeLogicalTreeId(treeId) is null)
        {
            return;
        }

        await ProbePhysicalTreeRetentionAsync();
    }

    /// <summary>
    /// Re-probes retention on a full coverage-lag pass for a leaf of a resize
    /// copy (issue #6226). A leaf resident across the discard probed live at
    /// activation, and its tick would otherwise bank a checkpoint and re-publish
    /// the cursors and pins the discard deregistered. Only a resize copy
    /// (<c>{logical}/resized/{op}</c>) can be discarded, so an ordinary tree
    /// never probes here, and a full pass runs at most once per coverage-lag
    /// bound. On <see cref="PhysicalTreeRetention.Discarded"/> the leaf clears
    /// its own consumers and stands down; any other verdict, or a fault, leaves
    /// the tick unchanged. The re-probe stops for good once
    /// <see cref="IsResizeCopyBeyondUndoAsync"/> shows no undo can discard the
    /// copy any more, so a promoted tree pays nothing after that.
    /// </summary>
    /// <returns><see langword="true"/> when the leaf stood down.</returns>
    private async Task<bool> StandDownIfDiscardedResizeCopyAsync()
    {
        if (_resizeCopyRetentionSettled)
        {
            return false;
        }

        var treeId = state.State.TreeId;
        if (string.IsNullOrEmpty(treeId) || TreeDeletionGrain.ResizeLogicalTreeId(treeId) is not { } logicalTreeId)
        {
            _resizeCopyRetentionSettled = true;
            return false;
        }

        var retention = await ProbePhysicalTreeRetentionAsync();
        if (retention == PhysicalTreeRetention.Discarded)
        {
            _resizeCopyRetentionSettled = true;
            await RetireDiscardedTreePinsOnceAsync();
            StandDownRetiredTreeLeaf();
            return true;
        }

        if (retention == PhysicalTreeRetention.Live
            && await IsResizeCopyBeyondUndoAsync(logicalTreeId, treeId))
        {
            _resizeCopyRetentionSettled = true;
        }

        return false;
    }

    /// <summary>
    /// Whether this activation has settled that its resize copy can no longer be
    /// discarded (or has already handled the discard), so
    /// <see cref="StandDownIfDiscardedResizeCopyAsync"/> never probes again.
    /// </summary>
    private bool _resizeCopyRetentionSettled;

    /// <summary>
    /// Whether the live resize copy <paramref name="treeId"/> is past the point an
    /// undo could discard it: its resize coordinator still names it, and no
    /// longer holds shard migrations - the replaced copy's mirror is gone, which
    /// happens only once that copy is purged (after which an undo is refused) or
    /// an undo has finished (which discards the copy and is seen as
    /// <see cref="PhysicalTreeRetention.Discarded"/> first). An unnamed copy is
    /// not settled, because the WAL GC discards a copy no resize names (issue
    /// #3930). Fails toward probing again: any fault reads as not settled.
    /// </summary>
    private async Task<bool> IsResizeCopyBeyondUndoAsync(string logicalTreeId, string treeId)
    {
        try
        {
            var resize = grainFactory.GetGrain<ITreeResizeGrain>(logicalTreeId);
            if (!await resize.ReferencesPhysicalTreeAsync(treeId).WaitAsync(PhysicalRetentionProbeBudget))
            {
                return false;
            }

            return !await resize.HoldsShardMigrationsAsync().WaitAsync(PhysicalRetentionProbeBudget);
        }
        catch (Exception ex)
        {
            ResolveLogger()?.LogDebug(ex,
                "Could not establish whether resize copy {TreeId} is beyond undo; its coverage-lag tick keeps probing.",
                treeId);
            return false;
        }
    }

    /// <summary>
    /// Durably seeds a <see cref="HybridLogicalClock.Zero"/> "block" pin for
    /// this leaf and <b>awaits</b> the write, closing the window in which a
    /// freshly-born data-capable leaf can have its WAL trimmed past its
    /// un-materialised frontier before it registers any pin. Called at the two
    /// tree-id birth seams - a split sibling's
    /// <see cref="InitializeSiblingAsync"/> and a root/bulk-load leaf's
    /// <see cref="SetTreeIdAsync"/> - <em>before</em> the inherited/routed
    /// writes that follow (<see cref="MergeEntriesAsync"/>) make the leaf's data
    /// reachable in the WAL. Seeds <see cref="HybridLogicalClock.Zero"/> (not the
    /// current clock) because the leaf has checkpointed none of its data yet, so
    /// its entire range is un-materialised; a Zero pin disables the WAL GC's
    /// cursor-trim branch for the tree until the leaf produces its first durable
    /// checkpoint and advances the pin past Zero. Idempotent and never throws
    /// (the awaited seam swallows transient failures); a no-op when the host has
    /// no cursor reporter (pre-WAL) or the tree id is unset.
    /// <para>
    /// <b>The offset half is not a sentinel when the caller knows the birth
    /// frontier (issue #3094).</b> A pin reporting the "-1" no-offset sentinel
    /// is deliberately excluded from the WAL GC's offset coverage set, so it is
    /// protected <i>only</i> by the Zero-HLC block-pin branch - and that branch
    /// does not block one partition, it disables the cursor trim for the whole
    /// tree. Leaf keys hash across every WAL partition
    /// (<see cref="WalPartitionHash"/> is FNV-1a over the entire key), so one
    /// newborn leaf blocks all of them; and splits admit newborns continuously,
    /// so a growing tree never stops having one. The measured consequence is a
    /// WAL that grows monotonically while every trim pass short-circuits before
    /// a single shard is scanned.
    /// </para>
    /// <para>
    /// When <paramref name="walHeadsAtBirth"/> is supplied - the split path,
    /// where the donor captured the per-partition heads before handing the rows
    /// over - each partition's pin carries that head as a real checkpoint
    /// offset instead. This is <b>not</b> a relaxation of the retention
    /// guarantee: the sibling's rows are appended at or above the captured head,
    /// and the WAL GC's offset floor refuses to trim any entry ABOVE the floor
    /// even when it is HLC-eligible, so the rows the seed exists to protect stay
    /// protected on the offset axis. What changes is that the pin now sits
    /// inside the offset coverage set, so it no longer has to disable the cursor
    /// branch tree-wide to be safe.
    /// </para>
    /// <para>
    /// <b>A pin that cannot be stored fails the birth (issue #7008).</b> Repeating
    /// the birth writes it again. A division then stays open and is resumed, and the
    /// donor keeps its rows until it is.
    /// </para>
    /// <para>
    /// A head of <c>0</c> or less is not a usable checkpoint offset and falls
    /// back to the sentinel, mirroring the <c>donorHead &gt; 0</c> guard
    /// <c>CompleteSplitAsync</c> applies to the same array. The root/bulk-load
    /// seam passes nothing and keeps the sentinel: it is a one-time bounded
    /// event at tree creation rather than a continuous admission source.
    /// </para>
    /// </summary>
    private async Task SeedDurableMaterialiserBlockPinAsync(long[]? walHeadsAtBirth = null)
    {
        var reporter = ResolveCursorReporter();
        if (reporter is null)
        {
            return;
        }

        var idBase = ResolveConsumerIdBase();
        if (idBase is null)
        {
            return;
        }

        var treeId = state.State.TreeId!;
        var options = await GetOptionsAsync();
        var partitionCount = Math.Max(1, options.WalPartitions);
        var reports = new MaterialiserPinReport[partitionCount];
        for (var partition = 0; partition < partitionCount; partition++)
        {
            var consumerId = BuildConsumerId(idBase, partition, partitionCount);

            // Only a read position the donor actually captured for THIS partition
            // is usable. A short array (a donor configured with fewer partitions
            // than this leaf resolves) contributes nothing rather than reading
            // another partition's offset space. The positions are checkpoints, one
            // below the heads (issue #5760), so 0 is "applied through offset 0", a
            // real offset; only a negative one - an empty WAL - is the sentinel.
            var offset = walHeadsAtBirth is { } heads
                && partition < heads.Length
                && heads[partition] >= 0
                    ? heads[partition]
                    : -1;

            reports[partition] = new MaterialiserPinReport(consumerId, HybridLogicalClock.Zero, offset);
        }

        _birthPinOwed = true;
        if (!await reporter.SeedDurableMaterialiserBlockManyAsync(treeId, reports, CancellationToken.None))
        {
            throw new TimeoutException(
                $"Leaf {context.GrainId} of tree '{treeId}' could not store its birth pins, so the WAL could be trimmed past it. "
                + "The leaf is not put into use; the write that created it may be retried (issue #7008).");
        }

        _birthPinOwed = false;
    }

    /// <summary>Whether this activation bound the leaf but has not stored its birth pins (issue #7008).</summary>
    private bool _birthPinOwed;

    /// <summary>
    /// Names every one of this leaf's materialiser cursors, for
    /// <see cref="RetireMaterialiserPinsAsync"/> to deregister - the death
    /// seam that mirrors <see cref="SeedDurableMaterialiserBlockPinAsync"/>'s
    /// birth seam (issue #3101).
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Why this exists.</b> A leaf's materialiser pin is a WAL retention
    /// <i>floor</i>: until it resolves to a real offset, the GC cannot trim past
    /// it. Registration is birth-gated - <see cref="ResolveConsumerIdBase"/>
    /// returns <see langword="null"/> while the tree id is unset, so only a leaf
    /// with a persisted tree id can ever hold a pin - but nothing retired the
    /// pin at death. A reclaimed leaf therefore left its pin behind, and the pin
    /// pinned the WAL forever.
    /// </para>
    /// <para>
    /// <b>Why it must run before the state clear.</b> The consumer ids are
    /// derived from <c>state.State.TreeId</c>, which
    /// <c>state.ClearStateAsync()</c> nulls. Deregistering afterwards is not
    /// merely late, it is impossible: the ids can no longer be computed. The
    /// ordering is the whole correctness of the fix, so
    /// <see cref="ClearGrainStateAsync"/> calls this first. A purge retires the
    /// pins only after the row is gone (issue #4700), so one interrupted before
    /// that leaves a leaf whose data recovery hands back still pinned. Any other
    /// clear retires them before, and once more after (issue #7121).
    /// </para>
    /// <para>
    /// <b>Why it is safe.</b> This runs only from
    /// <see cref="ClearGrainStateAsync"/>, which is terminal by construction -
    /// it clears durable state and deactivates. That is exactly the "leaf
    /// eviction during a purge" case
    /// <see cref="ILeafCursorReporter.UnregisterAsync"/> reserves itself for.
    /// Routine deactivation does not come here and must never deregister, or the
    /// GC could trim entries the next activation still needs to replay.
    /// </para>
    /// <para>
    /// <b>Failures are swallowed.</b> The caller has already committed the fold
    /// that removed this leaf from the chain, so throwing here would report a
    /// completed structural change as failed. A missed deregistration degrades
    /// to the pre-fix behaviour - a retained WAL prefix - rather than to
    /// corruption, and the GC's own orphan sweep retires the pin independently.
    /// </para>
    /// </remarks>
    /// <returns>The pins to retire, or <see langword="null"/> when there are none.</returns>
    private async Task<MaterialiserPinRetirement?> ResolveMaterialiserPinRetirementAsync()
    {
        var reporter = ResolveCursorReporter();
        if (reporter is null)
        {
            return null;
        }

        var idBase = ResolveConsumerIdBase();
        if (idBase is null)
        {
            return null;
        }

        var treeId = state.State.TreeId!;

        int partitionCount;
        try
        {
            var options = await GetOptionsAsync();
            partitionCount = Math.Max(1, options.WalPartitions);
        }
        catch (Exception ex)
        {
            ResolveLogger()?.LogWarning(
                ex,
                "Leaf {Leaf} of tree '{TreeId}' could not resolve its WAL partition count while retiring its materialiser pins; the pins are left registered and the WAL GC's orphan sweep will retire them instead.",
                context.GrainId,
                treeId);
            return null;
        }

        var consumerIds = new string[partitionCount];
        for (var partition = 0; partition < partitionCount; partition++)
        {
            consumerIds[partition] = BuildConsumerId(idBase, partition, partitionCount);
        }

        return new MaterialiserPinRetirement(reporter, treeId, consumerIds);
    }

    /// <summary>Retires the pins <see cref="ResolveMaterialiserPinRetirementAsync"/> named.</summary>
    /// <param name="retirement">The pins to retire; <see langword="null"/> when there are none.</param>
    private async Task RetireMaterialiserPinsAsync(MaterialiserPinRetirement? retirement)
    {
        // Retiring the pins drops their override holds too (issue #4641), so
        // nothing this activation raised may be assumed to stand afterwards.
        _overrideHoldRaised = null;
        if (retirement is null)
        {
            return;
        }

        foreach (var consumerId in retirement.ConsumerIds)
        {
            try
            {
                await retirement.Reporter.UnregisterAsync(retirement.TreeId, consumerId, CancellationToken.None);
            }
            catch (Exception ex)
            {
                ResolveLogger()?.LogWarning(
                    ex,
                    "Leaf {Leaf} of tree '{TreeId}' failed to retire materialiser pin {Consumer}; the WAL prefix behind it stays retained until the WAL GC's orphan sweep retires it.",
                    context.GrainId,
                    retirement.TreeId,
                    consumerId);
            }
        }
    }

    /// <summary>The materialiser pins a leaf clear retires, named while its tree id was bound.</summary>
    /// <param name="Reporter">The cursor reporter that registered them.</param>
    /// <param name="TreeId">The tree id they were registered under.</param>
    /// <param name="ConsumerIds">One consumer id per WAL partition.</param>
    private sealed record MaterialiserPinRetirement(ILeafCursorReporter Reporter, string TreeId, string[] ConsumerIds);

    private ILeafCursorReporter? ResolveCursorReporter()
    {
        if (_cursorReporterResolved)
            return _cursorReporter;

        _cursorReporterResolved = true;
        _cursorReporter = context.ActivationServices?.GetService<ILeafCursorReporter>();
        return _cursorReporter;
    }

    private string? ResolveConsumerIdBase()
    {
        if (_cachedConsumerIdBase is not null)
            return _cachedConsumerIdBase;

        var treeId = state.State.TreeId;
        if (string.IsNullOrEmpty(treeId))
            return null;

        _cachedConsumerIdBase = $"{ILeafCursorReporter.MaterialiserConsumerIdPrefix}{treeId}_{context.GrainId}";
        return _cachedConsumerIdBase;
    }

    /// <summary>
    /// Builds the per-partition consumer id. The single-partition shape
    /// (<paramref name="partitionCount"/> == 1) returns the legacy
    /// unsuffixed form for wire compatibility with hosts that have
    /// never enabled multi-partition WAL replay; the multi-partition
    /// shape suffixes <c>_{partition}</c> so each partition's cursor
    /// is tracked independently.
    /// </summary>
    private static string BuildConsumerId(string idBase, int partition, int partitionCount)
        => partitionCount == 1 ? idBase : $"{idBase}_{partition}";

    /// <summary>
    /// Whether this activation's WAL replay has latched: completed, retired, or
    /// never required. Until then the cache does not show every row the leaf owns,
    /// and after a projection rebuild has emptied it, it never does again
    /// (issue #6961).
    /// </summary>
    private bool IsReplayLatched
        => (_replayBarrierSatisfied || _replayBarrierRetired || !_replayBarrierArmed) && !_projectionDiscarded;

    /// <summary>
    /// Treats every partition as holding live rows until this activation's replay
    /// has latched (issue #4669). A cold
    /// activation's cache is empty for a partition its replay has not read yet, so
    /// a pin published meanwhile - by the checkpoint flush tail of a partition the
    /// replay swept first - would resolve that partition as an empty release, a
    /// real frontier with no offset, which licenses the WAL GC to trim writes the
    /// leaf owns and has not replayed. Treated as live, the partition keeps its
    /// block pin unless its WAL is proven empty, and is released by the first
    /// publish after the replay latches. The same holds for the activation a
    /// projection rebuild has emptied (issue #6961): the pin store keeps the
    /// maximum, so an empty release published on its way out would lift the block
    /// of a leaf whose rows only the log holds, before the next activation has
    /// replayed them. A partition this leaf still owes a read above an open append
    /// (<see cref="OwesReadAboveGap(int)"/>, issue #6979) is treated the same way, and
    /// so is one whose rows a division under way has handed over (<see cref="_handedOver"/>).
    /// </summary>
    private bool[] WithUnreplayedPartitionsLive(bool[] partitionsWithLiveData)
    {
        if (IsReplayLatched)
        {
            for (var p = 0; p < partitionsWithLiveData.Length; p++)
            {
                partitionsWithLiveData[p] |= OwesReadAboveGap(p) || HasHandedOver(p);
            }

            return partitionsWithLiveData;
        }

        Array.Fill(partitionsWithLiveData, true);
        return partitionsWithLiveData;
    }

    /// <summary>
    /// Computes, in a single cache pass, which WAL partitions this leaf holds
    /// live data for - any cache row (a live value or a not-yet-reaped
    /// tombstone) whose key routes to the partition via
    /// <see cref="WalPartitionHash.Compute"/>. Used by
    /// <see cref="ResolveDurablePinForPartition"/> to distinguish a genuinely
    /// empty partition (safe to release its WAL trim block) from one that holds
    /// committed-but-not-yet-checkpointed data (which still depends on the whole
    /// WAL and must keep its block).
    /// <para>
    /// Walks keys only. The answer depends on nothing but the keys, so pulling
    /// the payload of a lazily hydrated snapshot through this - on a path that
    /// runs on every checkpoint flush and at deactivation - would force a leaf
    /// to materialise itself in full to answer a question about routing, which
    /// is exactly the cost bounded hydration exists to avoid.
    /// A caller may supply its activation-local partition buffer to avoid a
    /// fresh allocation; its flags are cleared before every walk.
    /// The key walk still pays the sorted dictionary enumerator's traversal
    /// stack allocation; removing it requires a different cache enumeration seam.
    /// </para>
    /// </summary>
    private bool[] ComputePartitionsWithLiveData(int partitionCount, bool[]? reusable = null)
    {
        var hasData = reusable is { } buffer && buffer.Length == partitionCount
            ? buffer
            : new bool[partitionCount];
        if (ReferenceEquals(hasData, reusable))
            Array.Clear(hasData);
        var remaining = partitionCount;
        foreach (var key in Cache.EnumerateKeysUnordered())
        {
            var partition = WalPartitionHash.Compute(key, partitionCount);
            if (!hasData[partition])
            {
                hasData[partition] = true;
                if (--remaining == 0)
                    break;
            }
        }
        return hasData;
    }

    /// <summary>
    /// Per-activation memo of WAL partitions observed to hold at least one
    /// entry. A partition's head offset is the next sequence number to be
    /// assigned, so it is monotonic and <c>head &gt; 0</c> is a one-way
    /// transition: once a partition is known non-empty it can never become
    /// empty again, and re-probing it is pure cost. Lazily allocated because
    /// the probe itself only runs for the rare state that needs it.
    /// </summary>
    private bool[]? _partitionWalKnownNonEmpty;

    /// <summary>
    /// Resolves which WAL partitions are <b>empty</b> (next offset <c>0</c>,
    /// i.e. no entry was ever appended; a readable head of <c>0</c> alone may hide
    /// records stored behind a first append that is still open, issue #6979) among those that would otherwise
    /// publish a permanent block pin, or <c>null</c> when no partition is in
    /// that state and the probe can be skipped entirely.
    /// <para>
    /// This exists for issue #3103. A partition that holds live cache rows but
    /// has never durably checkpointed (<c>checkpoint &lt; 0</c>) publishes the
    /// <see cref="HybridLogicalClock.Zero"/> block pin, and that pin is
    /// <b>permanent</b> when the partition's WAL is empty: there is nothing to
    /// replay, so the starved-checkpoint drive returns <c>NoAdvance</c> for
    /// ever, the checkpoint never advances, and the coverage repair's
    /// "checkpointed WITHOUT coverage" predicate stays unreachable. Because a
    /// block pin is tree-wide, one such partition strands every other leaf in
    /// the tree and its WAL can never be trimmed again. The state is reached by
    /// a WAL reset that preserves snapshots: the leaf rehydrates rows from the
    /// surviving blob while the partition's WAL is empty.
    /// </para>
    /// <para>
    /// An empty WAL holds no committed prefix, so the block protects nothing
    /// and costs only liveness - which is exactly the reasoning the existing
    /// genuinely-empty-partition branch already applies. This probe is what
    /// lets that branch tell "empty WAL" from "unapplied prefix". It is
    /// deliberately <b>not</b> a claim of coverage: a partition whose WAL holds
    /// unapplied entries still keeps its block, preserving the #1535 no-loss
    /// invariant and the #945 fall-off guard.
    /// </para>
    /// <para>
    /// Fails closed. A probe that throws returns <c>null</c>, which keeps every
    /// block pin exactly as it was - retaining more WAL is always safe, so a
    /// transient read failure can never authorise a trim.
    /// </para>
    /// </summary>
    private async Task<bool[]?> ComputeEmptyWalPartitionsAsync(
        int partitionCount, bool[] partitionsWithLiveData, string treeId)
    {
        var known = _partitionWalKnownNonEmpty;
        var needsProbe = false;
        for (var p = 0; p < partitionCount; p++)
        {
            if (!partitionsWithLiveData[p] || GetCurrentCheckpointForPartition(p) >= 0)
                continue;
            if (known is not null && p < known.Length && known[p])
                continue;
            needsProbe = true;
            break;
        }
        if (!needsProbe)
            return null;

        long[] heads;
        try
        {
            heads = await CaptureWalHeadsByPartitionAsync(treeId);
            for (var p = 0; p < heads.Length; p++)
            {
                if (heads[p] == 0)
                {
                    heads[p] = await grainFactory.GetGrain<IWalShardGrain>($"{treeId}/{p}").GetNextSequenceAsync(CancellationToken.None);
                }
            }
        }
        catch (Exception)
        {
            // Fail closed: keep every block pin. Retaining WAL is always safe.
            return null;
        }

        if (known is null || known.Length < partitionCount)
        {
            var grown = new bool[partitionCount];
            if (known is not null)
                Array.Copy(known, grown, Math.Min(known.Length, partitionCount));
            _partitionWalKnownNonEmpty = known = grown;
        }

        var empty = new bool[partitionCount];
        for (var p = 0; p < partitionCount; p++)
        {
            if (p >= heads.Length)
                continue;
            if (heads[p] > 0)
                known[p] = true;
            else
                empty[p] = true;
        }
        return empty;
    }

    /// <summary>
    /// Resolves the durable materialiser pin (frontier HLC and checkpoint
    /// offset) this leaf reports for <paramref name="partition"/>. This is the
    /// coverage-gated trim floor: the pin may only authorise the shared-shard
    /// WAL GC to trim as far as the checkpointed prefix is durably
    /// recoverable, which for a data-bearing partition means as far as a
    /// durable leaf snapshot actually covers.
    /// <para>
    /// The decision folds two block regimes into one coherent rule so the
    /// WAL GC never trims a prefix a cold rebuild could not replay:
    /// </para>
    /// <list type="bullet">
    /// <item><description>
    /// <b>Genuinely empty partition</b> (no cache key routes to it <em>and</em>
    /// it has never durably checkpointed, so <c>checkpoint &lt; 0</c>): nothing
    /// to lose, so it releases any block and reports the real
    /// <c>(clock, checkpoint)</c> frontier exactly as before - keeping WAL trim
    /// live for the ubiquitous empty-partition pins a multi-partition leaf
    /// produces. The <c>checkpoint &lt; 0</c> guard is essential: emptiness is
    /// read from the transient in-memory cache, which does not reflect durable
    /// data before the cache is hydrated (a cold reactivation with no snapshot,
    /// or after tombstone reaping / compaction), so a durably-checkpointed
    /// partition is never released on the strength of a momentarily empty cache.
    /// </description></item>
    /// <item><description>
    /// <b>Data-bearing with an empty WAL</b> (issue #3103): the partition holds
    /// live cache rows and has never checkpointed, but its WAL head is
    /// <c>0</c>, so no entry was ever appended and the block protects nothing.
    /// Reached by a WAL reset that preserves snapshots - the leaf rehydrates
    /// rows from the surviving blob while the WAL behind them is gone. Left
    /// blocking, the pin is <em>permanent</em>: there is nothing to replay, so
    /// the checkpoint can never advance and the coverage repair can never
    /// become reachable, and because a block pin is tree-wide one such
    /// partition strands the whole tree's WAL for ever. Released, exactly as
    /// the genuinely-empty-partition case is released and on the same
    /// reasoning. See <see cref="ComputeEmptyWalPartitionsAsync"/>.
    /// </description></item>
    /// <item><description>
    /// <b>Never-written, scanned through</b> (issue #3453, only when
    /// <paramref name="releaseNeverWrittenScannedThrough"/> is set): the leaf's
    /// clock is <see cref="HybridLogicalClock.Zero"/>, the partition holds no
    /// live row, and its <b>persisted</b> checkpoint <c>X &gt;= 0</c> records
    /// only entries the replay skipped as another leaf's work. Resolves to
    /// <c>(Zero, min(X, covered))</c> when a durable snapshot covers the
    /// partition, and to the block pin otherwise (issues #4456 and #4523): a
    /// release is never published above durable snapshot coverage. For such a
    /// leaf every release above collapses to
    /// <c>(Zero, -1)</c>, the block pin itself, so this is the only release its
    /// encoding can express. Only the flush paths opt in; the activation seed
    /// does not (see <see cref="SeedDurableMaterialiserFrontierAsync"/>).
    /// </description></item>
    /// <item><description>
    /// <b>Data-bearing, not durably recoverable</b>: the partition holds live
    /// data whose only durable copy is the WAL prefix from offset 0, because
    /// it either never durably checkpointed (offset <c>&lt; 0</c>, the
    /// original #1490 un-checkpointed-data case) or checkpointed but has no
    /// snapshot covering the checkpointed prefix (the residual cold-restart
    /// prefix-loss case). Both retain the <see cref="HybridLogicalClock.Zero"/>
    /// block pin so the whole prefix stays replayable.
    /// </description></item>
    /// <item><description>
    /// <b>Data-bearing and snapshot-covered</b>: a durable snapshot covers the
    /// checkpointed prefix, so the pin authorises trimming up to
    /// <c>min(persistedCheckpoint, coveredOffset)</c> - never past what the
    /// snapshot durably holds. The guaranteed cadence capture (see
    /// <c>MaybeRunPeriodicSnapshotRecheckAsync</c>) ensures a block pin always
    /// has a bounded path to coverage and trim, so retention stays bounded.
    /// </description></item>
    /// </list>
    /// <para>
    /// <b>Invariant (issue #3476): a published offset never exceeds the
    /// partition's persisted projection checkpoint.</b> The <c>checkpoint &lt; 0</c>
    /// release tests above read the current checkpoint (persisted or pending),
    /// but the offset a data-bearing partition publishes is bounded by the
    /// PERSISTED checkpoint alone. A pending advance lives only in this
    /// activation's memory, while every replay starts from the persisted offset
    /// and faults when the WAL tail has passed persisted + 1, so a pin above it
    /// authorises exactly the trim that latches the leaf. Snapshot coverage
    /// above the persisted checkpoint does not relax the bound: a live
    /// activation's replay does not rehydrate from the blob, and the pin
    /// store's monotonic-max merge means an over-reported offset can never be
    /// withdrawn.
    /// </para>
    /// </summary>
    private (HybridLogicalClock Frontier, long Offset) ResolveDurablePinForPartition(
        int partition, HybridLogicalClock clock, HybridLogicalClock emptyClock, bool[] partitionsWithLiveData,
        bool[]? partitionsWithEmptyWal = null,
        bool releaseNeverWrittenScannedThrough = false)
    {
        // The decision is LeafDurablePinCore's, where the reasoning behind every
        // arm now lives; this method gathers its inputs and maps the verdict onto
        // the published frontier. The Zero frontier is reserved for the block pin
        // and the never-written release, exactly as before the extraction.
        var decision = LeafDurablePinCore.Resolve(
            GetCurrentCheckpointForPartition(partition),
            GetPersistedCheckpointForPartition(partition),
            DurableSnapshotCoverageForPartition(partition),
            partitionsWithLiveData[partition],
            partitionsWithEmptyWal is not null
                && partition < partitionsWithEmptyWal.Length
                && partitionsWithEmptyWal[partition],
            releaseNeverWrittenScannedThrough && clock <= HybridLogicalClock.Zero);

        // A release without an offset promises that whatever the leaf writes here is stamped above it, also after a
        // crash. So it carries a clock from before the writes in flight that the leaf is sure to open with.
        return (decision.HasZeroFrontier ? HybridLogicalClock.Zero : decision.Offset < 0 ? emptyClock : clock, decision.Offset);
    }
}