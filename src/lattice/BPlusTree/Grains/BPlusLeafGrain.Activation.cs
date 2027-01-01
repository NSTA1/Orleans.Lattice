using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Internal;
using Orleans.Lattice.Internal.Cgroups;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Activation-hook partial for <see cref="Orleans.Lattice.BPlusTree.Grains.BPlusLeafGrain"/>. Runs the
/// activation-time WAL materialiser that rebuilds the in-memory
/// projection (the per-activation runtime entry cache and the
/// per-leaf saga pending-tx machinery) from the durable per-shard
/// write-ahead log, then publishes the leaf's projection cursor so the
/// per-shard WAL GC sees the leaf the moment activation completes.
/// <para>
/// The materialiser is the activation-time WAL recovery seam, gated
/// by the persisted <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.ProjectionCheckpointOffset"/>:
/// every WAL entry strictly after the checkpoint is replayed back
/// through <see cref="ILeafProjection.Apply(in LatticeMutation)"/>, the
/// pending-tx map is reconstructed deterministically from prepared
/// mutations whose terminals have not yet replayed, and the persisted
/// checkpoint is advanced under
/// <see cref="ILeafProjection.SetCheckpointOffsetAsync(long, CancellationToken)"/>'s
/// per-partition <c>MinUnresolvedPrepareOffsetForPartition - 1</c> clamp so the next activation
/// never silently advances past a prepare whose terminal is still
/// outstanding.
/// </para>
/// <para>
/// Replay short-circuits to a no-op on two preconditions: the tree id
/// must have been seeded (system-tree leaves and pre-init activations
/// are skipped); and the WAL head must strictly exceed the persisted
/// checkpoint (otherwise there is nothing to replay). The
/// commit-log adapter (<see cref="ICommitLogReader"/>) is registered
/// unconditionally by <c>AddLattice</c> via the in-core
/// <c>WalCommitLogReader</c> default, so the activation hook can
/// always rely on it being resolvable from DI.
/// </para>
/// <para>
/// Before reading any WAL slice the materialiser consults
/// <see cref="ILatticeFallOffLogDetector"/> to classify the gap
/// between the persisted checkpoint and the WAL head/tail. If the
/// detector returns anything other than
/// <see cref="FallOffLogDecision.TailReplay"/> (WAL trimmed past the
/// checkpoint, replay budget exceeded, or projection retention
/// elapsed), the materialiser surfaces
/// <see cref="LeafProjectionStaleException"/> immediately. V1 does
/// not integrate the snapshot-then-WAL or full-rebuild recovery
/// paths; those are tracked as a follow-up so this commit can land
/// the dominant correctness path (tail replay) without taking on
/// snapshot-storage integration in the same change.
/// </para>
/// <para>
/// Replay failures propagate. A leaf that comes online with a stale
/// projection silently violates the saga reader-isolation contract
/// (a continuous reader could observe a half-applied saga across a
/// reactivation), so the activation hook surfaces the exception
/// rather than swallowing it. Cursor-publish errors remain swallowed
/// (the cursor is monotonic and the next foreground flush retries
/// via the lazy-on-flush path) - that contract did not change.
/// </para>
/// <para>
/// V1 single-partition assumption: the materialiser reads WAL
/// partition <c>0</c> only. The existing core test cluster and the
/// single-cluster production deployment configure
/// <c>LatticeReplicationOptions.ReplogPartitions = 1</c>, so every
/// per-key write and every saga terminal-mark for every chain shard
/// lands in partition 0 and the single-partition read recovers the
/// full state. Multi-partition fan-out (i.e. iterating
/// <c>[0, ReplogPartitions)</c> on activation, or hoisting the
/// materialiser into a per-shard driver that dispatches by leaf
/// ownership) is deliberately out of scope for this commit and
/// tracked as a follow-up so the saga reader-isolation promotion
/// can land without taking on the full WAL-routing reconciliation
/// in the same change.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// Whether THIS activation replayed the whole readable WAL window (cold)
    /// rather than resuming above a snapshot or cache anchor (warm). Latched
    /// from the same replay-start override that tags
    /// <see cref="LatticeMetrics.LeafActivationReplays"/>, so the deactivation
    /// observation and the activation counter can never disagree about which
    /// arm an activation belongs to (issue #2280). Defaults to <c>false</c>:
    /// an activation that took no replay permit is counted on neither arm by
    /// the activation counter and is reported as warm here.
    /// </summary>
    private bool _activationWasCold;

    /// <summary>
    /// Exact post-filter count of entries THIS activation took through the
    /// projection rebuild seam, accumulated across every WAL partition it
    /// replayed. Reported on the deactivation log line (issue #2280) so a
    /// reader can tell "banked nothing because it did no work" from "banked
    /// nothing because it did not pass its existing checkpoint" - which on a
    /// cold replay is the arithmetically forced case, not a fault.
    /// <para>
    /// Also reported by <see cref="ReportReplayProgressAtActivationFailure"/>
    /// on the activation-FAILURE path (issue #2411), which is the only path a
    /// cancelled replay takes. Orleans does not run <c>OnDeactivateAsync</c>
    /// when <c>OnActivateAsync</c> throws, so the deactivation line above is
    /// structurally blind to every cancelled replay - and a cancelled replay
    /// is the population whose distance travelled decides whether resuming one
    /// from a banked prefix is worth building at all.
    /// </para>
    /// <para>
    /// <b>Incremented at the apply site, one entry at a time</b>, which is
    /// load-bearing rather than stylistic. It was previously added once per
    /// partition after that partition's slice loop, so a cancellation landing
    /// INSIDE a partition - the shape the field sees - threw past the
    /// accumulation and discarded everything that partition had applied,
    /// leaving this field at zero for a replay that had done a great deal of
    /// work. Keep the increment beside the apply.
    /// </para>
    /// </summary>
    private long _replayEntriesAppliedThisActivation;

    /// <summary>
    /// V1 WAL partition the activation-time replay reads from. Retained
    /// as a name for the legacy single-partition shape (default
    /// <see cref="LatticeOptions.WalPartitions"/> = 1); under multi-
    /// partition replay the activation hook iterates
    /// <c>[0, WalPartitions)</c> and threads each partition through
    /// <see cref="LatticeApplyOffsetContext.BeginScope(int, long)"/>
    /// so the per-partition projection-checkpoint clamp can scope to
    /// the correct partition's offset space.
    /// </summary>
    private const int ReplayWalPartition = 0;

    /// <summary>
    /// Per-silo (process-wide) ceiling on concurrent activation-time leaf
    /// materialiser replays, lazily sized from
    /// <see cref="LatticeOptions.WalMaterialiserMaxConcurrentReplays"/> on the
    /// first activation that resolves options. A reactivation storm (issue
    /// #1030) would otherwise fan out an unbounded number of WAL replays and
    /// starve the foreground request path; this semaphore bounds the in-flight
    /// replay count so the storm queues instead of stampeding the thread pool.
    /// </summary>
    private static SemaphoreSlim? _replayConcurrencyGate;

    /// <summary>Initialisation guard for <see cref="_replayConcurrencyGate"/>.</summary>
    private static readonly object _replayConcurrencyGateLock = new();

    /// <summary>
    /// Test-only view of the process-wide replay concurrency gate, or
    /// <see langword="null"/> before the first activation with a tree id has
    /// sized it. Exposed so a regression test can assert that a fault raised
    /// after a permit is acquired does not permanently reduce the gate (issue
    /// #2256): the gate is sized once and never re-created, so a lost permit is
    /// lost for the lifetime of the process and its exhaustion is silent.
    /// </summary>
    internal static SemaphoreSlim? ReplayConcurrencyGateForTest => Volatile.Read(ref _replayConcurrencyGate);

    /// <summary>
    /// The ceiling <see cref="_replayConcurrencyGate"/> was sized to, or
    /// <c>0</c> before it is sized. Captured because a <see cref="SemaphoreSlim"/>
    /// does not expose its own maximum, and the withholding floor below is
    /// expressed relative to it.
    /// </summary>
    private static int _replayConcurrencyCeiling;
    private static int _starvationReplayPermits;

    /// <summary>
    /// <see cref="Stopwatch.GetTimestamp"/> reading of the most recent WAL GC
    /// sweep drive this process refused, or <c>0</c> when no refused sweep drive
    /// is outstanding. Cleared when a sweep drive is next admitted (issue #3575).
    /// <para>
    /// Consulted only while the GC share is a single slot, where nothing can be
    /// reserved for the sweep without starving the coverage-lag timer outright.
    /// There a refused sweep drive makes timer drives yield the slot until the
    /// sweep is admitted again, or until <see cref="SweepDriveRefusalTimerYield"/>
    /// has passed since the refusal.
    /// </para>
    /// </summary>
    private static long _sweepDriveRefusedAt;

    /// <summary>
    /// How long coverage-lag timer drives yield a single-slot GC share after a
    /// WAL GC sweep drive is refused (issue #3575).
    /// <para>
    /// The scheduler retries a refused touch after one to one and a half
    /// minutes, and can only act on that at its next pass over the tree, so this
    /// covers the retry with room to spare. Every further refusal restarts it
    /// and the next sweep admission ends it, so the timer yields only while the
    /// sweep is actually asking, and never for longer than this after it stops.
    /// </para>
    /// </summary>
    internal static readonly TimeSpan SweepDriveRefusalTimerYield = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Count of activations that have <b>entered</b> the wait on
    /// <see cref="_replayConcurrencyGate"/> and not yet left it, incremented
    /// immediately before the wait and decremented in a <c>finally</c> once it
    /// ends by any route.
    /// <para>
    /// <b>This is arrivals in flight, not activations blocked.</b> The increment
    /// is unconditional and precedes <c>WaitAsync</c>, so an activation that
    /// finds a free permit and acquires without ever blocking is counted here
    /// for the whole of its acquire window. The blocked set is therefore a
    /// <b>subset</b> of this count, and the difference is bounded by
    /// <see cref="_replayConcurrencyCeiling"/>, since only that many activations
    /// can hold a permit without having decremented yet. Measured on the
    /// integration fixture of issue #3290 the inflation reached 2 against a
    /// ceiling of 4. That is small against the admission bound but it is the
    /// <b>whole</b> of the Interactive reservation, which is also exactly
    /// <see cref="_replayConcurrencyCeiling"/> slots wide, so the reservation
    /// must not be relied on to deliver protection until an arrival counted
    /// here is distinguished from an activation actually waiting.
    /// </para>
    /// <para>
    /// This is the <b>un-terminated</b> set, and nothing else in this file can
    /// see it. Both existing recording sites - the cancel arm and the acquire
    /// arm of <c>orleans.lattice.wal.replay.permit_queue_wait</c> - run
    /// <b>downstream</b> of <c>WaitAsync</c>, so an activation that is still
    /// queued records nothing at all: not its wait, not its replay start. A gate
    /// that is permanently saturated therefore renders byte-identically to a
    /// gate nobody has ever asked for a permit from, which is the ambiguity that
    /// left 47% of the deployed estate's stranding uninterpretable (issue
    /// #3047).
    /// </para>
    /// <para>
    /// The decrement lives in a <c>finally</c> rather than being mirrored onto
    /// the two recording sites, and that placement is load-bearing. The catch
    /// below handles <see cref="OperationCanceledException"/> <b>only</b>, so a
    /// mirrored decrement would leak on any other exception escaping the wait.
    /// This is a process-wide static that is never rebuilt, so a single missed
    /// decrement is permanent and presents as a large standing backlog on an
    /// idle gate - a false positive for the exact condition the instrument
    /// exists to detect.
    /// </para>
    /// </summary>
    private static int _queuedReplayPermitWaiters;

    /// <summary>
    /// Replay gate waits currently retained on this silo (issue #6006): refused
    /// replays whose wait stayed parked. Counted inside
    /// <see cref="_queuedReplayPermitWaiters"/>, and declared above
    /// <see cref="QueuedReplayPermitWaitersGauge"/>, which reads it.
    /// </summary>
    private static int _retainedReplayWaiters;

    /// <summary>
    /// Interactive replay gate waits currently pending on this silo, ordinary
    /// and retained alike (issue #6596). A Bulk wait that acquires a permit
    /// while this is positive hands the permit back and requeues behind them,
    /// so background replays never hold the gate ahead of foreground ones.
    /// </summary>
    private static int _queuedInteractiveReplayWaiters;

    /// <summary>
    /// Exponentially-weighted mean of the <b>observed</b> permit queue wait, in
    /// <see cref="TimeSpan"/> ticks, updated as each wait terminates by either
    /// route. Zero until the first wait terminates.
    /// <para>
    /// This is the demand-side term the admission bound of issue #3284 lacked.
    /// That bound was <c>ceiling * queueDepthPerPermit</c>: <c>ceiling</c> is
    /// <c>min(ProcessorCount, ContainerCpuGrant)</c>, a <b>supply</b> quantity
    /// describing how fast this silo can drain the queue, and
    /// <c>queueDepthPerPermit</c> is dimensionless, so the product carried no
    /// arrival term and no latency term at all. The queue is filled by
    /// cluster-wide fan-out, which contains no CPU term, so the bound was
    /// derived entirely from supply and fed entirely by demand - loosest on a
    /// large host that copes easily, tightest on a small one that does not.
    /// Issue #3290 measured both halves: the same fan-out peaked at 31 waiters
    /// against a bound of 64 on a 16-processor host and at 40 against a bound of
    /// 16 on a 4-processor one, refusing ordinary activations on the second.
    /// </para>
    /// <para>
    /// Measuring the wait <b>directly</b> rather than estimating it closes that
    /// gap without reintroducing the term that caused it. Little's Law would
    /// have predicted the wait as <c>depth * meanServiceTime / ceiling</c>, in
    /// which <c>ceiling</c> appears correctly as a service-rate denominator
    /// rather than as a bare multiplier; observing the wait that actually
    /// occurred absorbs the supply term into the measurement, so <c>ceiling</c>
    /// need not appear in the predicate at all and cannot be reintroduced as a
    /// multiplier by a later refactor.
    /// </para>
    /// <para>
    /// Both outcomes feed the mean deliberately. A wait that ended in
    /// cancellation is the <b>strongest</b> available evidence of the harm the
    /// bound exists to prevent: it is an activation that burned its request
    /// deadline in the queue and is about to enqueue a replacement, which is
    /// precisely the 87-waiter regime measured on issue #3284.
    /// </para>
    /// </summary>
    private static long _replayPermitWaitEwmaTicks;

    /// <summary>
    /// <see cref="Stopwatch.GetTimestamp"/> reading of the most recent sample
    /// folded into <see cref="_replayPermitWaitEwmaTicks"/>, or <c>0</c> before
    /// any. It is what makes that mean <b>expire</b>, and issue #3306 is what
    /// happens when it does not.
    /// <para>
    /// The mean is updated only as waits <b>terminate</b>, so it has no clock of
    /// its own and no way to grow stale. Left unbounded it therefore answers a
    /// question nobody asked - "how long were the last few waits this process
    /// ever completed" - and
    /// <see cref="IsReplayPermitQueueNotDraining(TimeSpan)"/> reads that answer
    /// as though it described the present. A process that survives one cold
    /// replay storm carries the storm's mean for the rest of its life: issue
    /// #3306 measured 300,044 ms against a
    /// <see cref="LatticeOptions.WalReplayPermitMaxQueueWait"/> of 5,000 ms, on
    /// a gate that was by then idle.
    /// </para>
    /// <para>
    /// <b>That is a latch, not merely a stale reading</b>, which is why it
    /// persists rather than decaying away. A refusal records no sample - the
    /// wait never happened - so the only thing that can move the mean back down
    /// is the admission the mean itself is suppressing. The 1/8 smoothing needs
    /// roughly thirty-one samples to bring a sixty-fold overshoot back under the
    /// bound, and the mechanism denies itself those samples. Process B of that
    /// issue shed 434 activations across an eleven-minute lifetime while process
    /// C, identical but never having seen a storm, shed none under a sustained
    /// 65 records/s.
    /// </para>
    /// <para>
    /// This is the same defect issue #3290 fixed on the other arm, on the other
    /// field: a timestamp made stale by quietness, then read as evidence of
    /// harm. It was fixed there and missed here, and because the two arms are
    /// disjoined, an unguarded mean defeats a guarded stall arm outright.
    /// </para>
    /// </summary>
    private static long _replayPermitWaitSample;

    /// <summary>
    /// <see cref="Stopwatch.GetTimestamp"/> reading of the most recent
    /// <b>progress</b> on <see cref="_replayConcurrencyGate"/>, or <c>0</c>
    /// before any. Distinguishes a deep queue that is draining from one that is
    /// not: <see cref="_replayPermitWaitEwmaTicks"/> is updated only as waits
    /// terminate, so a fully stalled gate produces no new samples and would
    /// otherwise keep reporting the healthy mean it last observed.
    /// <para>
    /// <b>Progress is an acquisition OR the start of a queueing epoch</b> - the
    /// moment <see cref="_queuedReplayPermitWaiters"/> rises from zero. Issue
    /// #3290 originally stamped acquisitions only, which conflated the two
    /// states a long silence can mean: a gate <b>wedged</b> with every permit
    /// held by a stuck replay, and a gate simply <b>idle</b> with every permit
    /// free. The first is the harm; the second is the healthiest state the
    /// system has, and it is the common one - a quiet period longer than
    /// <see cref="LatticeOptions.WalReplayPermitMaxQueueWait"/> is ordinary.
    /// A burst arriving after one would then be judged against a timestamp made
    /// stale by the very quietness that proves the gate is free, and refused
    /// while nothing whatsoever was holding it up.
    /// </para>
    /// <para>
    /// Stamping the epoch start closes that without weakening the wedge signal,
    /// because the two states differ in exactly this: an idle gate's queue
    /// reached zero, and a wedged gate's queue never does. <b>Resetting to
    /// <c>0</c> on drain instead would be strictly wrong</b>, and the trap is
    /// worth stating because it is the obvious repair. A wedged queue never
    /// returns to zero, so once a wedge began after an idle period the field
    /// would sit at <c>0</c> - reading as <i>cold</i>, which admits - for as
    /// long as the wedge lasted, and no wait would ever terminate to move the
    /// mean either. Both arms would fall silent together in precisely the
    /// 87-waiter regime of issue #3284 that they exist to catch.
    /// </para>
    /// <para>
    /// Only the <b>empty-to-non-empty</b> transition stamps. A later arrival
    /// joining an already-occupied queue must not, or a wedge fed by continuous
    /// arrivals would refresh its own timestamp forever and never be detected.
    /// </para>
    /// </summary>
    private static long _lastReplayPermitProgress;

    /// <summary>
    /// Count of permits currently <b>withheld</b> from
    /// <see cref="_replayConcurrencyGate"/> by memory, service-rate or storage-pressure
    /// backpressure, so the effective ceiling is
    /// <c>_replayConcurrencyCeiling - _withheldReplayPermits</c>.
    /// <para>
    /// Withholding is not a resize. The gate is sized once and never re-created,
    /// so backpressure works by <b>declining to return</b> a permit the failing
    /// replay already holds, and recovery works by returning one extra permit on a
    /// clean replay. That gives the mechanism its load-bearing property: it can
    /// only ever put <b>fewer</b> permits into circulation than the configured
    /// ceiling, never more, for <b>any</b> sequence of inputs.
    /// </para>
    /// <para>
    /// This matters beyond tidiness. The dispositions reached on issues
    /// #2278/#2279 left the core library declining to silently defeat an
    /// operator's
    /// <see cref="LatticeOptions.WalMaterialiserMaxConcurrentReplays"/> or
    /// <c>DOTNET_PROCESSOR_COUNT</c>, and a reviewer who remembers that will reach
    /// for the objection on sight. A dynamic floor <b>beneath</b> the configured
    /// ceiling is not an override of it: the operator sets the headroom this
    /// process may take, and this mechanism declines headroom the heap or store
    /// cannot currently afford. It never takes headroom the operator did not grant.
    /// (Issue #2816 later narrowed the <c>DOTNET_PROCESSOR_COUNT</c> half of that
    /// disposition on the same reasoning - the default ceiling is now the lesser
    /// of that figure and the enforced container CPU grant, which can only lower
    /// it - but the principle stated here is unchanged. Read the citation note on
    /// <see cref="ResolveDefaultReplayCeiling"/> before quoting #2279 for any of
    /// this: what that issue itself says, and what this file has attributed to it,
    /// are not the same text.)
    /// </para>
    /// </summary>
    private static int _withheldReplayPermits;
    private static int _serviceWithheldReplayPermits;
    private static long _replayPermitsServed;
    private static ReplayServiceRateController? _replayServiceRateController;
    private static readonly KeyValuePair<string, object?> ServiceTimeTrigger =
        new(LatticeMetrics.TagTrigger, "service_time");

    /// <summary>
    /// Permits withheld by the storage-pressure governor (issue #5877), a
    /// ledger of their own inside <see cref="_withheldReplayPermits"/> that only
    /// the governor restores, as the service-time ledger is only restored by the
    /// service-rate controller.
    /// </summary>
    private static int _storageWithheldReplayPermits;
    private static ReplayStoragePressureGovernor? _replayStoragePressureGovernor;
    private static readonly KeyValuePair<string, object?> StorageThrottleTrigger =
        new(LatticeMetrics.TagTrigger, "storage_throttle");
    private static readonly KeyValuePair<string, object?> ReplayLatencyTrigger =
        new(LatticeMetrics.TagTrigger, "replay_latency");
    private static readonly KeyValuePair<string, object?> StorageRecoveryTrigger =
        new(LatticeMetrics.TagTrigger, "storage_recovery");
    private static readonly KeyValuePair<string, object?> StorageIdleTrigger =
        new(LatticeMetrics.TagTrigger, "storage_idle");

    /// <summary>
    /// Publishes the <b>live</b> withheld-permit level - the running value of
    /// <see cref="_withheldReplayPermits"/> - as an observable gauge.
    /// <para>
    /// This exists because the two counter arms of
    /// <c>orleans.lattice.wal.replay.permit_adaptations_total</c> cannot, on their
    /// own, show what a restart destroyed. The level is derivable from them as
    /// <c>withheld - restored</c>, but both are process-lifetime counters: when
    /// the process dies with adaptation in force, they reset to zero together and
    /// the difference silently becomes zero too. Nothing in the series marks the
    /// discontinuity, so a reader cannot distinguish "the gate had adapted and the
    /// restart threw that away" from "the gate never adapted", which is exactly
    /// the ambiguity issue #2784 was filed against.
    /// </para>
    /// <para>
    /// A gauge supplies the missing <b>boundary</b> rather than a new number. The
    /// last sample before the gap is the level that was discarded; the step to
    /// zero across the gap is the discard itself. That is the reading a successor
    /// process cannot produce for itself - it has no access to its predecessor's
    /// static - so it has to be published continuously by the process that holds
    /// the state, not emitted once by the one that inherits none of it.
    /// </para>
    /// <para>
    /// It is deliberately <b>not</b> a substitute for the counters. A gauge is
    /// sampled, so a withhold and its matching restore landing between two scrapes
    /// are invisible to it and visible to them; the counters remain the record of
    /// how often the mechanism fired. This series answers only "how much headroom
    /// is being declined right now".
    /// </para>
    /// <para>
    /// Tagged with the platform tenant label and <b>nothing else</b>, matching its
    /// sibling counter. There is no <c>tree</c> tag because the gate is a
    /// process-wide static: every tree activating on this silo draws permits from
    /// the same pool, so a per-tree series would report the same figure under many
    /// names and invite a reader to sum them.
    /// </para>
    /// <para>
    /// Declared <b>below</b> <see cref="_withheldReplayPermits"/>, which its
    /// callback reads. Instrument publication runs a class's static initialiser
    /// re-entrantly and part-way through, so any field declared beneath the
    /// instrument is still null or default at that moment. The ordering is the
    /// rule, not a preference.
    /// </para>
    /// </summary>
    private static readonly ObservableGauge<int> WithheldReplayPermitsGauge =
        LatticeMetrics.Meter.CreateObservableGauge(
            LatticeMetrics.WalReplayPermitsWithheldName,
            static () => new Measurement<int>(
                Volatile.Read(ref _withheldReplayPermits),
                LatticeTenantLabel.Platform),
            unit: "{permit}",
            description:
                "Replay permits currently withheld from the WAL replay concurrency gate by memory or service-rate "
                + "backpressure. Equal to the live difference between the withheld and restored arms of "
                + "orleans.lattice.wal.replay.permit_adaptations_total, published directly so that the "
                + "step to zero across a process restart marks adaptation the restart discarded (issue "
                + "#2784).");

    /// <summary>
    /// Publishes the ceiling <see cref="_replayConcurrencyGate"/> was sized to.
    /// <para>
    /// This is the <b>denominator</b> that every other permit series is missing.
    /// One permit withheld from a ceiling of sixteen is noise; one withheld from
    /// a ceiling of two is half this silo's replay throughput; on a scrape the
    /// two read identically. A <see cref="SemaphoreSlim"/> does not expose its
    /// own maximum, and the gate is sized once from
    /// <see cref="ResolveGateSizing"/> and never re-created or topped up, so
    /// nothing in the estate could recover the figure after the fact.
    /// </para>
    /// <para>
    /// <c>0</c> is an unambiguous sentinel for <b>not yet sized</b>, not a
    /// degenerate reading. <see cref="ResolveGateSizing"/> returns the configured
    /// value when it is positive and otherwise the derived default, and both
    /// are at least one, so a sized gate can never publish zero here.
    /// </para>
    /// <para>
    /// Declared <b>below</b> <see cref="_replayConcurrencyCeiling"/>, which its
    /// callback reads, for the reason given on
    /// <see cref="WithheldReplayPermitsGauge"/>.
    /// </para>
    /// </summary>
    private static readonly ObservableGauge<int> ReplayConcurrencyCeilingGauge =
        LatticeMetrics.Meter.CreateObservableGauge(
            LatticeMetrics.WalReplayPermitCeilingName,
            static () => new Measurement<int>(
                Volatile.Read(ref _replayConcurrencyCeiling),
                LatticeTenantLabel.Platform),
            unit: "{permit}",
            description:
                "Ceiling the per-silo WAL replay concurrency gate was sized to, or 0 before the first "
                + "activation sizes it. The denominator for orleans.lattice.wal.replay.permits_withheld "
                + "and orleans.lattice.wal.replay.permits_available, neither of which is interpretable "
                + "without it (issue #3047).");

    /// <summary>
    /// Publishes the permits currently available on
    /// <see cref="_replayConcurrencyGate"/> - the headroom a new activation
    /// arriving now would find.
    /// <para>
    /// <b>Never read alone.</b> A zero here is ambiguous between a gate that has
    /// not been sized and a gate that is fully saturated, and only
    /// <see cref="ReplayConcurrencyCeilingGauge"/> separates the two. Saturation
    /// is the reading this instrument exists for, which is why the pair lands
    /// together and is documented as a pair.
    /// </para>
    /// <para>
    /// It also does not measure the queue. <see cref="SemaphoreSlim.CurrentCount"/>
    /// saturates at zero and reports the same figure whether one activation or a
    /// thousand are waiting behind it;
    /// <see cref="QueuedReplayPermitWaitersGauge"/> is the instrument for that.
    /// </para>
    /// </summary>
    private static readonly ObservableGauge<int> AvailableReplayPermitsGauge =
        LatticeMetrics.Meter.CreateObservableGauge(
            LatticeMetrics.WalReplayPermitsAvailableName,
            static () => new Measurement<int>(
                Volatile.Read(ref _replayConcurrencyGate)?.CurrentCount ?? 0,
                LatticeTenantLabel.Platform),
            unit: "{permit}",
            description:
                "Permits currently available on the per-silo WAL replay concurrency gate. Zero is "
                + "ambiguous between an unsized gate and a saturated one and must be read against "
                + "orleans.lattice.wal.replay.permit_ceiling; it does not measure queue depth, for "
                + "which see orleans.lattice.wal.replay.permits_queued (issue #3047).");

    /// <summary>
    /// Publishes the replay permits currently in circulation - the walked
    /// ceiling: <see cref="_replayConcurrencyCeiling"/> less every withheld
    /// permit, memory, service-time and storage-pressure alike (issue #5877).
    /// Zero before the gate is sized; at least one once it is, because every
    /// withholding path leaves one permit circulating. Declared below both
    /// statics its callback reads.
    /// </summary>
    private static readonly ObservableGauge<int> EffectiveReplayPermitsGauge =
        LatticeMetrics.Meter.CreateObservableGauge(
            LatticeMetrics.WalReplayPermitsEffectiveName,
            static () => new Measurement<int>(
                Math.Max(0, Volatile.Read(ref _replayConcurrencyCeiling) - Volatile.Read(ref _withheldReplayPermits)),
                LatticeTenantLabel.Platform),
            unit: "{permit}",
            description:
                "Replay permits currently in circulation on the per-silo WAL replay concurrency gate: "
                + "orleans.lattice.wal.replay.permit_ceiling less every withheld permit; replay_latency steps count "
                + "slice-read latency including in-process queueing. The step reasons "
                + "are the trigger tags on orleans.lattice.wal.replay.permit_adaptations; storage-pressure steps count "
                + "throttle retries on every storage request this process makes, appends included (issue #5877).");

    /// <summary>
    /// Publishes the activations that have entered the wait on
    /// <see cref="_replayConcurrencyGate"/> and not yet left it. See
    /// <see cref="_queuedReplayPermitWaiters"/>: this is arrivals in flight,
    /// not activations blocked.
    /// <para>
    /// This is the only series in the estate that can see a gate <b>admitting
    /// nothing</b>. Every other permit instrument records at a terminal
    /// outcome - a wait that acquired, a wait that was cancelled - so an
    /// activation that never terminates is absent from all of them by
    /// construction, and its absence is indistinguishable from a tree that
    /// never activated a leaf at all.
    /// </para>
    /// <para>
    /// Declared <b>below</b> <see cref="_queuedReplayPermitWaiters"/>, which its
    /// callback reads, for the reason given on
    /// <see cref="WithheldReplayPermitsGauge"/>.
    /// </para>
    /// </summary>
    private static readonly ObservableGauge<int> QueuedReplayPermitWaitersGauge =
        LatticeMetrics.Meter.CreateObservableGauge(
            LatticeMetrics.WalReplayPermitsQueuedName,
            static () => ObserveQueuedReplayPermitWaiters(),
            unit: "{activation}",
            description:
                "Activations that have entered the wait for a permit on the per-silo WAL replay "
                + "concurrency gate and not yet left it. This counts arrivals in flight, not activations "
                + "blocked: the count is incremented before the wait, so an activation that acquires "
                + "without ever blocking is included for its acquire window, and the blocked set is a "
                + "subset exceeded by at most orleans.lattice.wal.replay.permit_ceiling (issue #3290). "
                + "The only series that observes the un-terminated set: the queue-wait "
                + "histogram records at acquisition or cancellation, so an activation that never "
                + "terminates is invisible to it (issue #3047). Tagged retained=true for refused Interactive "
                + "replays whose wait kept its gate position and retained=false for every other wait (issue #6006); "
                + "sum over the tag for the whole queue.");

    /// <summary>
    /// The queued waits split by <see cref="LatticeMetrics.TagRetained"/>. Both
    /// series are always published, so each reads a measured zero rather than an
    /// absent series, and their sum is the figure this gauge published before
    /// the tag.
    /// </summary>
    private static Measurement<int>[] ObserveQueuedReplayPermitWaiters()
    {
        var queued = Volatile.Read(ref _queuedReplayPermitWaiters);
        var retained = Math.Min(queued, Volatile.Read(ref _retainedReplayWaiters));
        return
        [
            new Measurement<int>(queued - retained, LatticeTenantLabel.Platform, LatticeMetrics.ReplayPermitWaitNotRetained),
            new Measurement<int>(retained, LatticeTenantLabel.Platform, LatticeMetrics.ReplayPermitWaitRetained),
        ];
    }

    /// <summary>
    /// Test-only view of <see cref="_withheldReplayPermits"/>.
    /// </summary>
    internal static int WithheldReplayPermitsForTest => Volatile.Read(ref _withheldReplayPermits);

    /// <summary>
    /// Test-only view of <see cref="_queuedReplayPermitWaiters"/>. Exposed so a
    /// fixture can assert the counter returns to zero after a wait ends by
    /// cancellation as well as by acquisition: this is a process-wide static
    /// that is never rebuilt, so a leak on the cancel path would be permanent.
    /// </summary>
    internal static int QueuedReplayPermitWaitersForTest => QueuedReplayPermitWaiters;

    /// <summary>
    /// Current silo-wide replay queue depth. This is pressure evidence, not
    /// proof that any particular leaf is waiting for a replay permit.
    /// </summary>
    internal static int QueuedReplayPermitWaiters => Volatile.Read(ref _queuedReplayPermitWaiters);

    /// <summary>
    /// Test-only view of <see cref="_replayConcurrencyCeiling"/>. Exposed so a
    /// fixture can assert the gate is <b>quiescent</b> before it perturbs it -
    /// a withholding test whose baseline was already depressed would compare
    /// against the wrong number and could pass for the wrong reason.
    /// </summary>
    internal static int ReplayConcurrencyCeilingForTest => Volatile.Read(ref _replayConcurrencyCeiling);

    /// <summary>
    /// Resets the memory-adaptive backpressure state. Test-only: the gate and its
    /// withholding are process-wide statics, so a fixture that exercises one must
    /// be able to return the process to its unsized state.
    /// <para>
    /// The heap reader is cleared here too (issue #2862). A fixture that simulated
    /// pressure and left the reader installed would silently pressure every later
    /// test in the process, and the symptom - permits quietly withheld from an
    /// unrelated fixture's baseline - reads as a flake rather than as leakage.
    /// </para>
    /// </summary>
    internal static void ResetReplayConcurrencyGateForTest()
    {
        lock (_replayConcurrencyGateLock)
        {
            _replayConcurrencyGate = null;
            _replayConcurrencyCeiling = 0;
            Volatile.Write(ref _starvationReplayPermits, 0);
            Volatile.Write(ref _timerCutDrives, 0);
            Volatile.Write(ref _sweepDriveRefusedAt, 0);
            Volatile.Write(ref _withheldReplayPermits, 0);
            _serviceWithheldReplayPermits = 0;
            _replayPermitsServed = 0;
            _replayServiceRateController = null;
            _storageWithheldReplayPermits = 0;
            _replayStoragePressureGovernor = null;
            Volatile.Write(ref _publishedEstateLoadGate, null);
            _replayProcessCpu = RealProcessCpu;
            Volatile.Write(ref _queuedReplayPermitWaiters, 0);
            Volatile.Write(ref _retainedReplayWaiters, 0);
            Volatile.Write(ref _queuedInteractiveReplayWaiters, 0);
            Volatile.Write(ref RetainedReplayFaultForTest, null);
            Interlocked.Increment(ref _replayGateGeneration);
            RetainedReplayMaxAgeForTest = null;
            Volatile.Write(ref _replayPermitWaitEwmaTicks, 0);
            Volatile.Write(ref _replayPermitWaitSample, 0);
            Volatile.Write(ref _postCollectionHeapAtMemoryWithhold, 0);
            Volatile.Write(ref ReplayHeapPressure.PostCollectionReaderForTest, null);
            LeafResidentWorkingSet.Shared.Pages.ClearHeapPressureForTest();
            Volatile.Write(ref _lastReplayPermitProgress, 0);
            Volatile.Write(ref _lastReplayHolderProgress, 0);
            Volatile.Write(ref ReplayHeapPressure.ReaderForTest, null);
        }

        ResetReplayAdmissionRefusalLogForTest();
        ResetReplayPermitCensusForTest();
    }

    /// <summary>
    /// Sets the resolved ceiling and admitted-waiter count directly. Test-only:
    /// the admission bound of issue #3284 is a pure function of those two
    /// process-wide statics, and a fixture that had to reach the interesting state
    /// by activating dozens of real leaves would be measuring the harness rather
    /// than the bound - and would be unable to reach the saturated state at all on
    /// a machine whose CPU grant sized the ceiling high.
    /// </summary>
    /// <param name="ceiling">The resolved permit ceiling to simulate.</param>
    /// <param name="queued">The admitted-waiter count to simulate.</param>
    internal static void SeedReplayAdmissionStateForTest(int ceiling, int queued)
    {
        lock (_replayConcurrencyGateLock)
        {
            _replayConcurrencyCeiling = ceiling;
            Volatile.Write(ref _queuedReplayPermitWaiters, queued);
        }
    }

    /// <summary>
    /// Sets the withheld-permit count directly. Test-only: the GC share of
    /// issue #3610 is sized from the ceiling less this count, and reaching a
    /// withheld state for real needs a simulated heap cycle that says nothing
    /// about the share arithmetic under test.
    /// </summary>
    /// <param name="withheld">The withheld-permit count to simulate.</param>
    internal static void SeedWithheldReplayPermitsForTest(int withheld)
        => Volatile.Write(ref _withheldReplayPermits, withheld);

    /// <summary>
    /// Sets the storage-pressure governor's ledger directly. Test-only: the GC
    /// share of issue #6914 takes those permits from the GC share first, and
    /// reaching them for real needs a governor window. Seed the combined count,
    /// which includes them, with <see cref="SeedWithheldReplayPermitsForTest"/>.
    /// </summary>
    /// <param name="storageWithheld">The storage-withheld permit count to simulate.</param>
    internal static void SeedStorageWithheldReplayPermitsForTest(int storageWithheld)
        => Volatile.Write(ref _storageWithheldReplayPermits, storageWithheld);

    /// <summary>
    /// Decides whether the caller's replay permit should be <b>withheld</b> rather
    /// than returned, because the heap cannot currently afford the concurrency the
    /// gate is configured for (issues #2781 and #2862).
    /// Returns <see langword="true"/> when the caller must <b>not</b> release.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The trigger is a <b>required</b> parameter rather than a defaulted one, and
    /// that is deliberate (issue #2883). This method owns the accounting and the
    /// floor; the caller owns the reason. Making the reason mandatory turns the
    /// compiler into the guard against a future withholding site that records an
    /// unattributable increment - the precise defect #2883 exists to correct, and
    /// the failure mode a default value would quietly reintroduce.
    /// </para>
    /// <para>
    /// At least one permit always stays in circulation. Withholding the last one
    /// would convert a memory stall into a total stall, and a gate that admits
    /// nothing can never observe the clean replay that recovers it - the mechanism
    /// would latch, exactly the defect issue #2783 reports elsewhere.
    /// </para>
    /// </remarks>
    /// <param name="trigger">
    /// Which mechanism decided to withhold:
    /// <see cref="LatticeMetrics.PermitAdaptationTriggerFault"/> when the replay
    /// escaped with a memory verdict (#2781), or
    /// <see cref="LatticeMetrics.PermitAdaptationTriggerOccupancy"/> when heap
    /// occupancy had reached the withholding band (#2862).
    /// </param>
    internal static bool TryWithholdReplayPermitOnPressure(KeyValuePair<string, object?> trigger)
    {
        lock (_replayConcurrencyGateLock)
        {
            if (_withheldReplayPermits >= _replayConcurrencyCeiling - 1)
                return false;

            Volatile.Write(ref _withheldReplayPermits, _withheldReplayPermits + 1);
            _replayServiceRateController?.Reset();
        }
        RecordReplayPermitAdaptation(LatticeMetrics.PermitAdaptationWithheld, trigger);
        Volatile.Write(ref _postCollectionHeapAtMemoryWithhold, ReadPostCollectionHeapOrZero());
        return true;
    }

    /// <summary>
    /// The heap the last collection had left when the memory arm last withheld a permit
    /// (issue #6166), or 0 when none was read; compared by <see cref="IsMemoryPlateauRestorable"/>.
    /// </summary>
    private static long _postCollectionHeapAtMemoryWithhold;

    /// <summary>The heap the last collection left, or 0 when it cannot be read; never throws.</summary>
    private static long ReadPostCollectionHeapOrZero()
    {
        try
        {
            return ReplayHeapPressure.ReadPostCollectionHeapBytes();
        }
        catch
        {
            return 0;
        }
    }

    /// <summary>
    /// Whether a clean replay may restore a memory-withheld permit although occupancy is
    /// still above the restore threshold (issue #6166): the heap is below the withholding
    /// threshold, and the heap the last collection left has not risen since the arm last
    /// withheld. Withholding admits fewer replays; it cannot shrink memory the replays do
    /// not hold. A silo whose resident heap settled inside the band - every silo at 6M keys
    /// - kept all but one permit withheld for good, because occupancy never fell below the
    /// restore threshold. A heap still climbing, as run 10's did, restores nothing. Both
    /// readings refine the model's <c>Restore</c>, whose guard is only <c>~pressure</c>.
    /// Reads the collected heap only when a memory permit is withheld.
    /// </summary>
    /// <param name="heap">The occupancy reading the release judged by.</param>
    internal static bool IsMemoryPlateauRestorable(ReplayHeapReading heap)
    {
        if (heap.CeilingBytes <= 0 || ReplayHeapPressure.IsPressured(heap))
            return false;

        if (Volatile.Read(ref _withheldReplayPermits) - Volatile.Read(ref _serviceWithheldReplayPermits)
            - Volatile.Read(ref _storageWithheldReplayPermits) <= 0)
            return false;

        var atWithhold = Volatile.Read(ref _postCollectionHeapAtMemoryWithhold);
        if (atWithhold <= 0)
            return false;

        var now = ReadPostCollectionHeapOrZero();
        return now > 0 && now <= atWithhold;
    }

    /// <summary>
    /// Moves the replay page cache's pressure cap with the heap reading (issue #6166):
    /// pages give way while the heap is pressured and come back once it is not. Never throws.
    /// </summary>
    private static void AdjustReplayPagesForHeapPressure(bool pressured)
    {
        try
        {
            var pages = LeafResidentWorkingSet.Shared.Pages;
            var now = Stopwatch.GetTimestamp();
            if (pressured)
                pages.YieldToHeapPressure(now);
            else
                pages.RecoverFromHeapPressure(now);
        }
        catch
        {
            // Advisory: the permit's disposition must not depend on the cache.
        }
    }

    /// <summary>
    /// Reads the process's heap occupancy for the proactive half of the gate's
    /// backpressure (issue #2862), never throwing.
    /// </summary>
    /// <remarks>
    /// The swallow is load-bearing rather than defensive, because this runs in
    /// the <c>finally</c> that returns the replay permit. An exception escaping
    /// from there would <b>replace</b> the activation's real fault with a
    /// diagnostic one - destroying the failure the caller needs to see, and
    /// doing so precisely under the memory exhaustion that makes an incidental
    /// allocation most likely to fail. An unreadable heap degrades to
    /// <see cref="ReplayHeapReading"/> with an unknown ceiling, which both
    /// predicates read as "no verdict", leaving the gate behaving exactly as it
    /// did before this change. The same reasoning already governs
    /// <see cref="LogResolvedReplayConcurrencyGate"/> on this path (issue #2256).
    /// </remarks>
    private static ReplayHeapReading ReadReplayHeapPressure()
    {
        try
        {
            return ReplayHeapPressure.Read();
        }
        catch
        {
            return default;
        }
    }

    /// <summary>
    /// Decides whether a clean replay should return one <b>extra</b> permit to the
    /// gate, restoring capacity previously withheld under pressure (issue #2781).
    /// Returns <see langword="true"/> when the caller must release one more than it
    /// acquired.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Records no trigger tag for memory restores</b> (issue
    /// #2883). Memory permits are fungible, so this method cannot know whether the
    /// permit it is handing back was withheld by the fault trigger or the
    /// occupancy one. Tagging it would fabricate an attribution that does not
    /// exist, and would invite the invalid reading
    /// <c>withheld{trigger="fault"} - restored</c>. The only meaningful level is
    /// the memory total, summed over fault and occupancy. Service-time permits
    /// have their own ledger and can only be restored by the service controller.
    /// </para>
    /// <para>
    /// The guard is <c>withheld &gt; serviceWithheld</c>, and it is the invariant rather than a
    /// nicety. Each withheld permit is one the gate never got back, so the gate's
    /// count is at most <c>ceiling - withheld</c> and returning exactly
    /// memory-owned extras restores it to <c>ceiling - serviceWithheld</c> and no further. Should
    /// that accounting ever be wrong in the dangerous direction, the
    /// <see cref="SemaphoreSlim"/> was constructed with a maximum and throws
    /// <see cref="SemaphoreFullException"/> rather than silently over-admitting -
    /// the failure mode is loud, which is why the ceiling is passed to the
    /// constructor at all.
    /// </para>
    /// </remarks>
    internal static bool TryRestoreWithheldReplayPermit()
    {
        lock (_replayConcurrencyGateLock)
        {
            if (_withheldReplayPermits <= _serviceWithheldReplayPermits + _storageWithheldReplayPermits)
                return false;

            Volatile.Write(ref _withheldReplayPermits, _withheldReplayPermits - 1);
            _replayServiceRateController?.Reset();
        }
        RecordReplayPermitAdaptation(LatticeMetrics.PermitAdaptationRestored);
        return true;
    }

    /// <summary>
    /// Lazily resolves the per-silo replay concurrency gate from
    /// <paramref name="options"/>. A zero
    /// <see cref="LatticeOptions.WalMaterialiserMaxConcurrentReplays"/>, or the
    /// auto default on a silo whose WAL store is not remote (issue #5957), resolves
    /// to the lesser of <see cref="Environment.ProcessorCount"/> and the
    /// container's enforced CPU grant; auto on a remote store resolves to
    /// <see cref="LatticeOptions.RemoteWalMaterialiserMaxConcurrentReplays"/>.
    /// The gate is sized once on first use and is
    /// a process-wide structural constant thereafter.
    /// <para>
    /// <b><see cref="Environment.ProcessorCount"/> does not always honour the
    /// container CPU quota, and this gate is where that bites (issue #2278).</b>
    /// It is cgroup-aware <em>by default</em>, but <c>DOTNET_PROCESSOR_COUNT</c>
    /// (and <c>System.GC.HeapCount</c> under a configured heap count) is an
    /// explicit override that takes precedence over the cgroup-derived value.
    /// A host that sets it higher than the quota - which is an ordinary thing to
    /// do, and invisible from inside the process - sizes this gate above the CPU
    /// the process can actually obtain, and every permit it hands out is a
    /// concurrent WHOLE-WINDOW replay: a CPU-bound deserialise-and-apply loop.
    /// Observed in the deployed repo-context host at 16 permits against a
    /// 6-CPU quota (2.67x) under workstation GC, which produced thread-pool
    /// starvation, activations cancelled by the runtime mid-replay, and - because
    /// an interrupted rebuild latches neither capture signal in
    /// <c>TryCaptureSnapshotOnDeactivateAsync</c> - leaves that could never bank
    /// a snapshot and so re-entered a cold whole-window replay on every
    /// activation. Oversubscribing this gate is therefore not merely slow: it is
    /// self-reinforcing, because the replay it makes too slow is the very work
    /// whose completion would have made the next one cheap.
    /// </para>
    /// <para>
    /// <b>The default now takes the minimum of the two figures</b>
    /// (issue #2816):
    /// <c>Math.Min(Environment.ProcessorCount, ContainerCpuGrant.Read())</c>,
    /// treating an unreadable or unlimited quota as <em>unknown</em> and
    /// therefore as no constraint at all, rather than as zero. This reverses the
    /// earlier behaviour of this site, which declined to read the quota here at
    /// all, and the reversal is worth stating plainly because the earlier
    /// reasoning is otherwise sound and would be re-derived by the next reader.
    /// </para>
    /// <para>
    /// <b>Citation note (issue #2784).</b> The reasoning set out below was, until
    /// that issue, attributed here to issue #2279. It is not in that issue's text.
    /// The chain runs: a code comment stated the argument; issue #2816 cited the
    /// comment; issue #2821's change carried the attribution into this summary;
    /// and by then it read as a settled ruling with an issue number behind it. The
    /// argument is repeated below on its merits because it is a good argument and
    /// the next reader would otherwise re-derive it - but it is presented as
    /// reasoning, not as a citation, because nobody has been able to point at
    /// where #2279 makes it. The one reference retained below names the
    /// <em>disposition</em> that issue reached, which is a matter of record.
    /// </para>
    /// <para>
    /// The argument runs thus. <c>DOTNET_PROCESSOR_COUNT</c> is a documented,
    /// supported
    /// override, so library code reaching past it would silently defeat an
    /// operator instruction every other .NET subsystem obeys and leave the
    /// process holding two conflicting beliefs about its own CPU count. That
    /// argument holds exactly as far as <em>replacing</em> the figure, and it is
    /// why this does not replace it. <b>A minimum can only ever lower this
    /// ceiling, never raise it</b>, so an operator who lowers
    /// <c>DOTNET_PROCESSOR_COUNT</c> is still obeyed to the letter; what the
    /// minimum refuses is to exceed a ceiling the kernel enforces on this process
    /// whatever the process believes. The thread pool, the GC heap count, and
    /// every other subsystem keep reading the overridden figure untouched, so no
    /// second belief about the CPU count is introduced anywhere: this is one
    /// admission gate declining to admit more concurrent replays than the cgroup
    /// will schedule in parallel.
    /// </para>
    /// <para>
    /// The conflation that reasoning made is between <em>how many threads to
    /// run</em> -
    /// which is properly the operator's call, and which the override rightly
    /// settles - and <em>how many concurrent replays to admit</em>,
    /// which is bounded by the CPU the cgroup will actually schedule and is not a
    /// matter of belief. The remedy #2279's disposition prescribed (pin
    /// <see cref="LatticeOptions.WalMaterialiserMaxConcurrentReplays"/> on a
    /// constrained host) is still available, still takes precedence, and is still
    /// the right tool for a deliberate value; it is simply not an acceptable
    /// <em>default</em>, because it requires an operator to already know about a
    /// failure whose whole character is that it is invisible from inside the
    /// process. The same shape was settled for the memory half of this gate on
    /// issue #2788: prefer the container's grant when the runtime's figure
    /// exceeds it, and treat unreadable or unlimited as unknown.
    /// </para>
    /// <para>
    /// <b>The ceiling is CPU-derived; the resource that exhausts first is memory
    /// (issue #2784).</b> Both inputs to this default are CPU quantities, and
    /// until #2784 this file asserted in two places that a whole-window WAL replay
    /// is "CPU bound". That is false, and it was falsified by measurement rather
    /// than argument: issues #2781/#2804 built an adaptive gate on the premise,
    /// and issue #2862 recorded a run in which the premise's consequence - 625
    /// managed <c>OutOfMemoryException</c> in 31 minutes, the process dying twice -
    /// arrived without the CPU-derived ceiling ever binding. Each permit admits a
    /// whole-window, multi-MiB-buffered replay, so the gate is a memory admission
    /// gate sized by a CPU figure. The adaptive layer of #2862 makes the system
    /// survive that mismatch; it does not make the default correct, and #2784
    /// remains open on the default itself.
    /// </para>
    /// <para>
    /// <b>Nor is the CPU figure right when replays are bound on the grain store
    /// (issue #3921).</b> A store that serialises its writes serves replays at a
    /// fixed rate however many run at once, so on such a deployment more permits
    /// only lengthen each hold, and a longer hold is exactly what trips the
    /// admission gate's no-progress arm. Measured there, raising the ceiling from
    /// the derived 6 to 16 raised saturation refusals by nearly half and stopped
    /// a cold open that had completed at 6 from completing within 45 minutes. The derived
    /// value is therefore only an initial guess: on a store-bound deployment it
    /// must be tuned to the store's write parallelism, using
    /// <c>orleans.lattice.wal.replay.permit_hold</c> and
    /// <c>orleans.lattice.wal.replay.permits_served</c> to tell the two regimes
    /// apart. Sizing the ceiling from measured service time instead is tracked
    /// as issue #3933.
    /// </para>
    /// <para>
    /// <b>Why no memory-derived default is offered here.</b> Deriving one needs a
    /// per-replay byte figure to divide the heap ceiling by, and this repository
    /// does not contain one. The nearest candidate,
    /// <see cref="LatticeOptions.WalReplaySliceBudget"/>, is denominated in
    /// <em>entries</em>, and an entry has no fixed width. Guessing the divisor
    /// fails in both directions and neither failure is visible from inside the
    /// process: too small a figure collapses the ceiling to one permit and
    /// serialises every activation on the silo, while too large a figure yields a
    /// bound above the CPU-derived one, is therefore never the minimum, and
    /// becomes a dead clause that looks like a memory bound while being none. The
    /// missing figure is the blocker, and it is recorded here so the next reader
    /// knows the gap is measurement and not attention.
    /// </para>
    /// <para>
    /// Two deliberate non-decisions. The grant's ceiling rounding is left alone:
    /// <c>ContainerCpuGrant.Read()</c> rounds a fractional grant up
    /// (<c>--cpus=4.5</c> yields 5), which is mildly oversubscribed by design and
    /// is depended on by its other caller, so this site consumes that contract
    /// rather than quietly imposing a floor on it; taking the minimum with
    /// <see cref="Environment.ProcessorCount"/> still lowers the ceiling wherever
    /// the two disagree, which is the property that matters here. And no
    /// lower clamp is applied to the result, because both inputs are already
    /// positive at their source: <see cref="Environment.ProcessorCount"/> is
    /// documented as at least 1, and a non-null grant is at least 1 by the
    /// reader's own final clamp. A defensive <c>Math.Max(1, ...)</c> here would
    /// be unreachable, and an unreachable clause that looks like a safety net is
    /// worse than none.
    /// </para>
    /// <para>
    /// The resolved ceiling remains observable: it is logged once alongside the
    /// configured option, <see cref="Environment.ProcessorCount"/>, and the
    /// quota-derived grant, so an operator diagnosing a replay storm can read the
    /// figure the process actually chose and the two figures it chose between.
    /// </para>
    /// </summary>
    private static SemaphoreSlim ResolveReplayConcurrencyGate(
        LatticeOptions options, Func<bool> walStoreIsRemote, Func<ILogger?> loggerAccessor)
    {
        var existing = Volatile.Read(ref _replayConcurrencyGate);
        if (existing is not null)
            return existing;

        // Resolved outside the lock: it reads the silo's service provider.
        var remote = options.WalMaterialiserMaxConcurrentReplays == LatticeOptions.AutoWalMaterialiserMaxConcurrentReplays
            && walStoreIsRemote();

        bool sizedHere;
        int max;
        int? containerCpuGrant;
        lock (_replayConcurrencyGateLock)
        {
            if (_replayConcurrencyGate is null)
            {
                // One statement, deliberately. The grant is read in the same
                // statement that reads the processor count, so the repository-wide
                // ProcessorCountPoolSizingGuardTests sees the consultation textually
                // and this site needs no grant-exempt marker to satisfy it. Routing
                // the read through a local would have needed one, which would have
                // exempted the very site this issue is about.
                (max, containerCpuGrant) = ResolveGateSizing(
                    options.WalMaterialiserMaxConcurrentReplays,
                    Environment.ProcessorCount,
                    ContainerCpuGrant.Read(),
                    remote);
                var ceilingCap = Volatile.Read(ref ReplayCeilingCapForTest);
                if (ceilingCap > 0 && max > ceilingCap)
                    max = ceilingCap;
                _replayConcurrencyGate = new SemaphoreSlim(max, max);
                _replayConcurrencyCeiling = max;
                Volatile.Write(ref _withheldReplayPermits, 0);
                _serviceWithheldReplayPermits = 0;
                _replayPermitsServed = 0;
                _replayServiceRateController = options.WalReplayServiceRateControllerEnabled
                    ? new ReplayServiceRateController(ReplayServiceRateController.DefaultWindowTicks)
                    : null;
                _storageWithheldReplayPermits = 0;
                _replayStoragePressureGovernor = options.WalReplayServiceRateControllerEnabled
                    ? new ReplayStoragePressureGovernor(ReplayStoragePressureGovernor.DefaultWindowTicks)
                    : null;
                sizedHere = true;
            }
            else
            {
                (sizedHere, max, containerCpuGrant) = (false, 0, null);
            }
        }

        if (sizedHere)
        {
            LogResolvedReplayConcurrencyGate(
                max,
                options.WalMaterialiserMaxConcurrentReplays,
                containerCpuGrant,
                static () => ReplayHeapPressure.Read().CeilingBytes,
                loggerAccessor);

            // Zero-prime every arm of the backpressure counter (issue #2781,
            // discipline of #2764, trigger split of #2883). This is the one site
            // that proves the gate was created, so priming here - and nowhere
            // earlier - distinguishes "backpressure is present and has never
            // engaged" from "this build has no backpressure", which an absent
            // series cannot.
            //
            // BOTH trigger arms are primed, not just the counter as a whole. An
            // unprimed trigger arm would make "this trigger never fired" and
            // "this build predates the trigger split" identical on a scrape -
            // which is #2883's own defect reproduced one level down, and would
            // defeat the entire point of adding the dimension.
            LatticeMetrics.WalReplayPermitAdaptations.Add(
                0,
                LatticeMetrics.PermitAdaptationWithheld,
                LatticeMetrics.PermitAdaptationTriggerFault,
                LatticeTenantLabel.Platform);
            LatticeMetrics.WalReplayPermitAdaptations.Add(
                0,
                LatticeMetrics.PermitAdaptationWithheld,
                LatticeMetrics.PermitAdaptationTriggerOccupancy,
                LatticeTenantLabel.Platform);
            LatticeMetrics.WalReplayPermitAdaptations.Add(
                0,
                LatticeMetrics.PermitAdaptationRestored,
                LatticeTenantLabel.Platform);
            if (options.WalReplayServiceRateControllerEnabled)
            {
                LatticeMetrics.WalReplayPermitAdaptations.Add(
                    0, LatticeMetrics.PermitAdaptationWithheld, ServiceTimeTrigger, LatticeTenantLabel.Platform);
                LatticeMetrics.WalReplayPermitAdaptations.Add(
                    0, LatticeMetrics.PermitAdaptationRestored, ServiceTimeTrigger, LatticeTenantLabel.Platform);
                LatticeMetrics.WalReplayPermitAdaptations.Add(
                    0, LatticeMetrics.PermitAdaptationWithheld, StorageThrottleTrigger, LatticeTenantLabel.Platform);
                LatticeMetrics.WalReplayPermitAdaptations.Add(
                    0, LatticeMetrics.PermitAdaptationWithheld, ReplayLatencyTrigger, LatticeTenantLabel.Platform);
                LatticeMetrics.WalReplayPermitAdaptations.Add(
                    0, LatticeMetrics.PermitAdaptationRestored, StorageRecoveryTrigger, LatticeTenantLabel.Platform);
                LatticeMetrics.WalReplayPermitAdaptations.Add(
                    0, LatticeMetrics.PermitAdaptationRestored, StorageIdleTrigger, LatticeTenantLabel.Platform);
            }

            // The gate's service count (issue #3921), primed here for the same
            // reason: a flat served series on a sized gate is the no-progress
            // regime, and it must not read the same as a build without it.
            LatticeMetrics.WalReplayPermitsServed.Add(0, LatticeTenantLabel.Platform);
        }

        return Volatile.Read(ref _replayConcurrencyGate)!;
    }

    /// <summary>
    /// Resolves the <em>default</em> replay ceiling (the one used when
    /// <see cref="LatticeOptions.WalMaterialiserMaxConcurrentReplays"/> is
    /// unset) from the two figures that bound it: the CPU count the runtime
    /// reports, and the CPU grant the container's cgroup actually enforces.
    /// </summary>
    /// <param name="processorCount">The runtime's reported processor count,
    /// which <c>DOTNET_PROCESSOR_COUNT</c> may have overridden upward.</param>
    /// <param name="containerCpuGrant">The enforced container CPU grant, or
    /// <see langword="null"/> when no quota is enforced or none could be read.
    /// Null means <em>unknown</em>, and therefore no constraint - never
    /// zero.</param>
    /// <returns>The lesser of the two, which is
    /// <paramref name="processorCount"/> whenever the grant is unknown.</returns>
    /// <remarks>
    /// Pure and parameterised so the whole decision is testable without a
    /// container: the gate itself is sized once per process and has no reset
    /// seam, so a fixture that tried to observe it by driving a real activation
    /// would pass or fail on test-execution order. Deliberately has no lower
    /// clamp - see the argument on
    /// <see cref="ResolveReplayConcurrencyGate"/> for why one would be
    /// unreachable.
    /// </remarks>
    internal static int ResolveDefaultReplayCeiling(int processorCount, int? containerCpuGrant)
        => Math.Min(processorCount, containerCpuGrant ?? int.MaxValue);

    /// <summary>
    /// Resolves both figures the gate's one-per-process record needs: the
    /// ceiling the semaphore is sized to, and the container CPU grant that was
    /// read while deciding it.
    /// </summary>
    /// <param name="configured">
    /// <see cref="LatticeOptions.WalMaterialiserMaxConcurrentReplays"/> as the
    /// operator set it. A positive value supersedes both derived figures;
    /// <see cref="LatticeOptions.AutoWalMaterialiserMaxConcurrentReplays"/>
    /// resolves by <paramref name="walStoreIsRemote"/>; <c>0</c> is always
    /// CPU-derived.</param>
    /// <param name="processorCount">The runtime's reported processor count.</param>
    /// <param name="containerCpuGrant">The enforced container CPU grant, or
    /// <see langword="null"/> when unknown.</param>
    /// <param name="walStoreIsRemote">Whether the silo's registered WAL
    /// provider reports <see cref="IWalStorageProvider.IsRemote"/>. Read only
    /// for the auto sentinel (issue #5957).</param>
    /// <returns>The resolved ceiling, and the grant that was read.</returns>
    /// <remarks>
    /// <para>
    /// The grant is returned <b>whether or not it constrained the ceiling</b>,
    /// and that is the point of this method existing rather than the caller
    /// branching inline. An operator who has pinned the option is exactly the
    /// operator most likely to have pinned it to the wrong number, and the
    /// disagreement between the pin and the grant is the thing worth writing
    /// down. Reading the grant only on the defaulting path would suppress the
    /// record precisely in the case where it is most diagnostic.
    /// </para>
    /// <para>
    /// Returning the grant rather than reading it at the call site is also what
    /// makes that behaviour testable. The gate is sized once per process behind
    /// a static latch, and a non-Linux or unquotaed host reads a null grant, so
    /// a fixture driving the real sizing path could not distinguish "reported
    /// the grant it read" from "reported null because it read nothing". As a
    /// parameterised pure function it is falsifiable on any host.
    /// </para>
    /// </remarks>
    internal static (int Ceiling, int? ContainerCpuGrant) ResolveGateSizing(
        int configured, int processorCount, int? containerCpuGrant, bool walStoreIsRemote = false)
        => (configured > 0
                ? configured
                : configured == LatticeOptions.AutoWalMaterialiserMaxConcurrentReplays && walStoreIsRemote
                    ? LatticeOptions.RemoteWalMaterialiserMaxConcurrentReplays
                    : ResolveDefaultReplayCeiling(processorCount, containerCpuGrant),
            containerCpuGrant);

    /// <summary>
    /// Emits the one-per-process record of the resolved gate ceiling.
    /// <para>
    /// Three properties of this method are load-bearing rather than stylistic.
    /// It runs <b>outside</b> the initialisation lock, because a logging sink is
    /// arbitrary code and holding the lock across it would serialise every other
    /// activation racing to resolve the same gate behind a slow sink. It takes
    /// the logger as a <see cref="Func{TResult}"/> and invokes it only on the
    /// sizing path, so the overwhelming majority of activations - which find the
    /// gate already built and return before reaching here - never resolve a
    /// logger for it at all; that also keeps the permit-leak regression fixture
    /// for issue #2256 measuring what it claims to, since resolving a logger
    /// earlier on the acquisition path would move that fixture's injected fault
    /// to before the permit is taken and quietly void its instrument. And it
    /// swallows everything, because issue #2256 established here that a throwing
    /// logging sink is a real environmental fault on this exact path; an
    /// observability improvement that can itself fail an activation is a
    /// regression, not an improvement.
    /// </para>
    /// <para>
    /// Exposed as <c>internal</c> rather than <c>private</c> so the swallow can
    /// be pinned by a test. The gate itself is sized once per process and has no
    /// reset seam, so a fixture that tried to observe this line by driving a
    /// real activation would pass or fail on test-execution order - the same
    /// order-dependent flake shape the meter-field convention exists to prevent.
    /// Calling the emitter directly is deterministic and tests the property that
    /// can actually regress.
    /// </para>
    /// <para>
    /// The heap ceiling arrives as a <see cref="Func{TResult}"/> for two separate
    /// reasons, and both matter. It is <b>invoked after</b> the level check, so a
    /// host with information logging disabled pays nothing for a figure it will
    /// not print - the same discipline the logger accessor already follows. And it
    /// is invoked <b>inside</b> the existing swallow, because a probe of the
    /// process heap is environmental code on the leaf activation path: issue #2256
    /// established here that observability must not be able to fail the path it
    /// observes, and a heap read is no more exempt from that than a logging sink.
    /// </para>
    /// </summary>
    internal static void LogResolvedReplayConcurrencyGate(
        int max,
        int configured,
        int? containerCpuGrant,
        Func<long> heapCeilingAccessor,
        Func<ILogger?> loggerAccessor)
    {
        try
        {
            var logger = loggerAccessor();
            if (logger is null || !logger.IsEnabled(LogLevel.Information))
                return;

            var heapCeilingBytes = heapCeilingAccessor();

            logger.LogInformation(
                "Leaf WAL replay concurrency gate sized to {MaxConcurrentReplays} permit(s) for this silo. "
                + "Configured WalMaterialiserMaxConcurrentReplays={ConfiguredMaxConcurrentReplays} "
                + "(-1 is auto: 32 when the registered WAL storage provider is remote, otherwise as 0; 0 means the ceiling is the lesser of "
                + "Environment.ProcessorCount and the enforced container CPU grant), "
                + "Environment.ProcessorCount reports {ProcessorCount}, and the container CPU grant read "
                + "from the cgroup filesystem is {ContainerCpuGrant}. Each permit admits one whole-window "
                + "WAL replay, so a ceiling above the CPU this process can actually obtain "
                + "oversubscribes it. Environment.ProcessorCount honours a container CPU quota only while "
                + "DOTNET_PROCESSOR_COUNT does not override it, which is why the default takes the minimum "
                + "rather than trusting the runtime figure alone; an explicit "
                + "WalMaterialiserMaxConcurrentReplays still takes precedence over both. The gate is sized "
                + "once per process and is never re-created or topped up. Note that both figures above are "
                + "CPU quantities while a whole-window replay exhausts the managed heap first, so the "
                + "resolved heap ceiling this gate is measured against is {ReplayHeapCeilingBytes}; that "
                + "dimension mismatch is issue #2784, and the measurements establishing the binding "
                + "resource are issues #2781, #2804 and #2862.",
                max,
                configured,
                // grant-exempt: reporting the resolved processor count in a diagnostic, not sizing a pool.
                Environment.ProcessorCount,
                containerCpuGrant?.ToString(CultureInfo.InvariantCulture)
                    ?? "unreadable or unlimited, so it did not constrain the ceiling",
                heapCeilingBytes > 0
                    ? string.Create(
                        CultureInfo.InvariantCulture, $"{heapCeilingBytes} byte(s)")
                    : "unknown, so heap occupancy yields no verdict and the adaptive layer cannot "
                        + "engage on it");
        }
        catch
        {
            // Deliberately swallowed - see the summary above.
        }
    }

    /// <summary>
    /// Decides whether an activation may <b>join</b> the replay permit queue at
    /// all (issue #3284), and reports the bound it was judged against.
    /// </summary>
    /// <param name="queueDepthPerPermit">
    /// <see cref="LatticeOptions.WalReplayPermitQueueDepthPerPermit"/>. Zero or
    /// negative admits an unbounded queue, the historical shape.
    /// </param>
    /// <param name="admissionClass">The caller's ambient admission class.</param>
    /// <param name="admitted">The admitted-waiter count the decision was taken against.</param>
    /// <param name="bound">The bound applied, or <c>0</c> when the queue is unbounded.</param>
    /// <returns><see langword="true"/> when the caller may queue.</returns>
    /// <remarks>
    /// <para>
    /// <b>The bound is derived from the permits still in circulation.</b>
    /// The gate is a process-wide static sized from this silo's own CPU grant.
    /// Withheld permits are subtracted from the resolved ceiling, so memory
    /// backpressure shrinks the queue with its service capacity (issue #4071).
    /// A bound expressed as "N per circulating permit" needs no retuning between
    /// a 2-vCPU box and a 64-vCPU one. Silo count is deliberately not an input: scaling out
    /// adds pools rather than dividing one, so scaling this bound by cluster size
    /// would shrink aggregate replay capacity exactly as capacity was being added,
    /// and the resources the gate protects - local CPU, the local managed heap -
    /// have no cluster-wide term at all.
    /// </para>
    /// <para>
    /// <b>Bulk is refused one circulating pool's worth of queue earlier than
    /// interactive, and that reservation is what makes this a priority and not
    /// merely a cap.</b> A bound that refused both classes at the same depth would
    /// refuse the interactive read as readily as the <c>O(corpus)</c> walk that
    /// filled the queue - the walk would simply win the race more often, because
    /// it arrives in bulk. Reserving one slot per circulating permit for interactive
    /// work means a saturated gate still admits a circulating pool of foreground reads
    /// while background fan-out is turned away.
    /// </para>
    /// <para>
    /// <b>The read-then-decide is deliberately not atomic with the increment that
    /// follows it.</b> This is back-pressure, not a correctness invariant: a race
    /// can admit a few waiters past the bound, which costs nothing, while a lock
    /// on the arrival path of a reactivation storm would be a new contention point
    /// in exactly the regime the bound exists to relieve.
    /// </para>
    /// <para>
    /// An unsized gate (<c>ceiling == 0</c>) admits unconditionally. Nothing has
    /// queued yet by definition, so there is no backlog to refuse, and refusing
    /// the very activation that is about to size the gate would be a deadlock.
    /// </para>
    /// </remarks>
    internal static bool TryAdmitReplayPermitWaiter(
        int queueDepthPerPermit,
        LatticeReplayAdmissionClass admissionClass,
        out int admitted,
        out int bound)
    {
        admitted = Volatile.Read(ref _queuedReplayPermitWaiters);
        var ceiling = Volatile.Read(ref _replayConcurrencyCeiling);

        if (queueDepthPerPermit <= 0 || ceiling <= 0)
        {
            bound = 0;
            return true;
        }

        var circulating = CirculatingReplayPermits(ceiling, Volatile.Read(ref _withheldReplayPermits));
        var interactive = (int)Math.Min(int.MaxValue, (long)circulating * queueDepthPerPermit);
        if (admissionClass != LatticeReplayAdmissionClass.Bulk)
        {
            bound = interactive;
            return admitted < bound;
        }

        // Bulk's own check excludes retained entries (issue #6006): they are
        // Interactive work that already holds its place, and counting them would
        // refuse Bulk wherever retention is busiest. The second conjunct holds
        // the total queue to the current Interactive bound at every
        // DepthPerPermit, including after a walk-down left more entries retained
        // than the current R.
        bound = Math.Max(1, interactive - circulating);
        return admitted - Volatile.Read(ref _retainedReplayWaiters) < bound && admitted < interactive;
    }

    /// <summary>
    /// Folds a terminated permit wait into
    /// <see cref="_replayPermitWaitEwmaTicks"/>, and records the acquisition
    /// timestamp when the wait ended by acquiring.
    /// </summary>
    /// <param name="wait">The observed queue wait.</param>
    /// <param name="acquired"><see langword="true"/> when the wait ended in
    /// acquisition rather than cancellation.</param>
    /// <remarks>
    /// A plain unsynchronised read-modify-write. A lost update under a
    /// concurrent fold costs one sample out of a smoothed mean, which is
    /// immaterial, and a lock on the acquire path of a reactivation storm would
    /// be a new contention point in exactly the regime this exists to observe.
    /// </remarks>
    private static void NoteReplayPermitQueueWait(TimeSpan wait, bool acquired)
    {
        // A 1/8 smoothing factor: slow enough that one outlier replay cannot
        // move the mean far, fast enough that a genuine regime change is
        // reflected within a handful of samples rather than a storm's worth.
        var ticks = wait.Ticks < 0 ? 0 : wait.Ticks;
        var previous = Volatile.Read(ref _replayPermitWaitEwmaTicks);
        Volatile.Write(ref _replayPermitWaitEwmaTicks, previous + ((ticks - previous) / 8));

        // Stamp the sample, not the fold. The mean has no clock of its own, so
        // without this it cannot be told apart from one measured ten minutes ago
        // - see _replayPermitWaitSample and issue #3306.
        Volatile.Write(ref _replayPermitWaitSample, Stopwatch.GetTimestamp());

        if (acquired)
            Volatile.Write(ref _lastReplayPermitProgress, Stopwatch.GetTimestamp());
    }

    /// <summary>
    /// Registers one arrival at the replay permit queue, stamping
    /// <see cref="_lastReplayPermitProgress"/> when this arrival is the one that
    /// makes the queue non-empty.
    /// </summary>
    /// <remarks>
    /// The stamp is deliberately conditional on the empty-to-non-empty
    /// transition. Stamping every arrival would let a wedge that is fed by
    /// continuous arrivals refresh its own progress timestamp indefinitely, so
    /// the stall arm would never fire in the one regime it exists for.
    /// <para>
    /// The read-modify-write is not atomic with the stamp, so an acquisition
    /// landing between them can be overwritten by a slightly older epoch
    /// reading. That costs at most one <c>maxQueueWait</c> of extra patience on
    /// the stall arm - it resolves toward <b>admitting</b>, which is the
    /// direction every unknown at this seam resolves.
    /// </para>
    /// </remarks>
    private static void NoteReplayPermitArrival()
    {
        if (Interlocked.Increment(ref _queuedReplayPermitWaiters) == 1)
        {
            Volatile.Write(ref _lastReplayPermitProgress, Stopwatch.GetTimestamp());
            InvalidateReplayServiceRateWindow();
        }
    }

    /// <summary>
    /// Registers the departure of one arrival from the replay permit queue, by
    /// either terminal route.
    /// </summary>
    /// <remarks>
    /// Deliberately does <b>not</b> clear
    /// <see cref="_lastReplayPermitProgress"/> when the queue empties. See that
    /// field for why clearing on drain would silence the stall arm exactly when
    /// it is needed.
    /// </remarks>
    private static void NoteReplayPermitDeparture()
        => Interlocked.Decrement(ref _queuedReplayPermitWaiters);

    /// <summary>
    /// Whether the replay permit queue is <b>failing to drain</b>, which is the
    /// demand-side half of the admission decision. A queue that is over the
    /// depth bound but draining quickly is healthy fan-out and must be admitted;
    /// only a queue that is over the bound <b>and</b> costing arrivals more than
    /// <paramref name="maxQueueWait"/> is the regime issue #3284 refuses.
    /// </summary>
    /// <param name="maxQueueWait">The longest queue wait treated as healthy.
    /// Non-positive disables this half, restoring the pure depth bound.</param>
    /// <returns><see langword="true"/> when the queue is not draining inside
    /// <paramref name="maxQueueWait"/>.</returns>
    /// <remarks>
    /// <para>
    /// <b>Every unknown resolves toward admitting</b>, deliberately. Nothing at
    /// this seam makes a caller back off and the public API has no retry, so a
    /// refusal does not shed load, it <b>fails</b> it, converting a slow success
    /// into a hard error. Under ignorance the safe direction is therefore to let
    /// work through: a cold gate that has never completed a wait has no evidence
    /// of harm and returns <see langword="false"/>, and a disabled
    /// <paramref name="maxQueueWait"/> returns <see langword="false"/> rather
    /// than refusing.
    /// </para>
    /// <para>
    /// The stall arm is not redundant with the mean. The mean is updated only as
    /// waits <b>terminate</b>, so a gate whose permits are all held by wedged
    /// replays produces no new samples at all and would keep reporting the
    /// healthy mean it last observed, indefinitely. Time since the last
    /// progress is the only signal that survives a total stall.
    /// </para>
    /// <para>
    /// <b>Progress</b> means an acquisition or the start of the current queueing
    /// epoch, never a bare acquisition - see
    /// <see cref="_lastReplayPermitProgress"/>. Reading it as an acquisition
    /// alone would refuse a burst that merely followed a quiet period, because
    /// an idle gate and a wedged one both go a long time without acquiring.
    /// </para>
    /// <para>
    /// <b>The mean expires; the stall arm does not.</b> The mean is refreshed
    /// only as waits terminate, so quietness alone makes it describe a regime
    /// that has ended - and a refusal records no sample, so a mean driven high
    /// by a storm cannot be brought back down by the admissions it is itself
    /// suppressing (issue #3306). It is therefore consulted only when a wait has
    /// terminated within <paramref name="maxQueueWait"/>, and discarded
    /// outright when none has. No detection power is lost, because the state a
    /// stale mean would be guessing about - "nothing is completing" - is exactly
    /// what the stall arm below measures directly, and measures on a stamp that
    /// quietness cannot fake since issue #3290.
    /// </para>
    /// <para>
    /// Discarding rather than merely skipping is the load-bearing half. A
    /// skipped fossil is still there to be folded into, and at 1/8 smoothing a
    /// sixty-fold overshoot survives some thirty-one further samples - so the
    /// first wait to terminate after a quiet period would re-arm the arm on
    /// evidence that had already been judged inadmissible.
    /// </para>
    /// </remarks>
    internal static bool IsReplayPermitQueueNotDraining(TimeSpan maxQueueWait)
        => ClassifyReplayPermitQueueDrain(maxQueueWait, out _) != ReplayPermitDrainVerdict.Draining;

    /// <summary>
    /// Which arm of <see cref="IsReplayPermitQueueNotDraining"/> fired, so a
    /// refusal can say what it actually observed (issue #3921).
    /// </summary>
    internal enum ReplayPermitDrainVerdict
    {
        /// <summary>No evidence the queue is failing to drain; admit.</summary>
        Draining,

        /// <summary>
        /// The smoothed wait of recently terminated permit waits is at or above
        /// the bound: waits are completing, but slowly.
        /// </summary>
        WaitExceeded,

        /// <summary>
        /// No queued activation has acquired a permit for at least the bound:
        /// the permits already issued are not coming back, which is a hold-time
        /// condition rather than a queue-depth one. Since issue #5877 this also
        /// means no permit holder has read a WAL slice within the bound: the
        /// holders have stopped advancing.
        /// </summary>
        NoProgress,

        /// <summary>
        /// No queued activation has acquired a permit for at least the bound, but
        /// a permit holder read a WAL slice within it: the holders are advancing,
        /// only too slowly for the demand (issue #5877). Refused exactly where
        /// <see cref="NoProgress"/> is; it differs only in what the refusal says.
        /// </summary>
        HoldersSlow,
    }

    /// <summary>
    /// The arm-attributed form of <see cref="IsReplayPermitQueueNotDraining"/>:
    /// the same predicate, evaluated in the same order, reporting which arm fired
    /// and how long it has been since the gate last made progress (issue #3921).
    /// </summary>
    /// <param name="maxQueueWait">The longest queue wait treated as healthy.
    /// Non-positive disables the predicate.</param>
    /// <param name="sinceLastProgress">The time since the last acquisition or
    /// queueing-epoch start, or <see cref="TimeSpan.Zero"/> when none has been
    /// recorded.</param>
    /// <returns>The arm that fired, or <see cref="ReplayPermitDrainVerdict.Draining"/>.</returns>
    /// <remarks>
    /// The smoothed-wait arm is checked first, so when both hold the refusal is
    /// attributed to it: a mean that is still being refreshed by terminating
    /// waits is the more specific evidence. Allocation-free: it reads and writes
    /// <see cref="long"/> statics only.
    /// </remarks>
    internal static ReplayPermitDrainVerdict ClassifyReplayPermitQueueDrain(
        TimeSpan maxQueueWait, out TimeSpan sinceLastProgress)
    {
        if (maxQueueWait > TimeSpan.Zero)
            ExpireStaleReplayPermitWaitMean(maxQueueWait);

        return ClassifyReplayPermitQueueDrainWithoutSideEffects(maxQueueWait, out sinceLastProgress);
    }

    /// <summary>
    /// <see cref="ClassifyReplayPermitQueueDrain"/> without discarding a stale
    /// mean: a stale mean is read as zero instead, which is the value the
    /// discarding form would leave behind, so both return the same verdict for
    /// the same state. Writes nothing (issue #5877), so the admission pre-check
    /// ahead of the snapshot rehydrate cannot change what the acquisition that
    /// follows it observes.
    /// </summary>
    internal static ReplayPermitDrainVerdict ClassifyReplayPermitQueueDrainWithoutSideEffects(
        TimeSpan maxQueueWait, out TimeSpan sinceLastProgress)
        => ClassifyReplayPermitQueueDrainAt(maxQueueWait, Stopwatch.GetTimestamp(), out sinceLastProgress);

    /// <summary>
    /// <see cref="ClassifyReplayPermitQueueDrainWithoutSideEffects"/> judged at
    /// <paramref name="now"/>, a <see cref="Stopwatch"/> timestamp, so a test can
    /// age the samples without waiting (issue #5992, A1).
    /// </summary>
    internal static ReplayPermitDrainVerdict ClassifyReplayPermitQueueDrainAt(
        TimeSpan maxQueueWait, long now, out TimeSpan sinceLastProgress)
    {
        var lastProgress = Volatile.Read(ref _lastReplayPermitProgress);
        sinceLastProgress = lastProgress == 0 ? TimeSpan.Zero : Stopwatch.GetElapsedTime(lastProgress, now);

        if (maxQueueWait <= TimeSpan.Zero)
            return ReplayPermitDrainVerdict.Draining;

        // The reading expires once its samples age out: a mean sampled more than
        // maxQueueWait before now says nothing about the queue now.
        var sample = Volatile.Read(ref _replayPermitWaitSample);
        var meanIsCurrent = sample != 0 && Stopwatch.GetElapsedTime(sample, now) < maxQueueWait;
        if (meanIsCurrent && Volatile.Read(ref _replayPermitWaitEwmaTicks) >= maxQueueWait.Ticks)
            return ReplayPermitDrainVerdict.WaitExceeded;

        if (lastProgress == 0 || sinceLastProgress < maxQueueWait)
            return ReplayPermitDrainVerdict.Draining;

        var holderProgress = Volatile.Read(ref _lastReplayHolderProgress);
        return holderProgress != 0 && Stopwatch.GetElapsedTime(holderProgress, now) < maxQueueWait
            ? ReplayPermitDrainVerdict.HoldersSlow
            : ReplayPermitDrainVerdict.NoProgress;
    }

    /// <summary>
    /// When a replay permit holder last read a WAL slice, as a
    /// <see cref="Stopwatch"/> timestamp, or <c>0</c> before any (issue #5877).
    /// Lets <see cref="ClassifyReplayPermitQueueDrain"/> tell holders that are
    /// slow from holders that have stopped: before it, a gate whose four holders
    /// were each minutes into a replay that was advancing a slice every few
    /// seconds was reported as "the permits already issued are not coming back".
    /// </summary>
    private static long _lastReplayHolderProgress;

    /// <summary>
    /// Stamps <see cref="_lastReplayHolderProgress"/>. Called by the replay loop
    /// for every slice it reads; both of its callers hold a replay permit.
    /// </summary>
    internal static void NoteReplayHolderProgress()
        => Volatile.Write(ref _lastReplayHolderProgress, Stopwatch.GetTimestamp());

    /// <summary>
    /// Test-only: backdates <see cref="_lastReplayHolderProgress"/> by
    /// <paramref name="age"/>, or clears it when <see langword="null"/>.
    /// </summary>
    internal static void SeedReplayHolderProgressForTest(TimeSpan? age)
        => Volatile.Write(
            ref _lastReplayHolderProgress,
            age is null ? 0 : Stopwatch.GetTimestamp() - (long)(age.Value.TotalSeconds * Stopwatch.Frequency));

    /// <summary>
    /// Test-only: how long ago a permit holder last read a WAL slice, or
    /// <see langword="null"/> when none has since the last reset.
    /// </summary>
    internal static TimeSpan? ReplayHolderProgressAgeForTest
    {
        get
        {
            var stamp = Volatile.Read(ref _lastReplayHolderProgress);
            return stamp == 0 ? null : Stopwatch.GetElapsedTime(stamp);
        }
    }

    /// <summary>
    /// Discards <see cref="_replayPermitWaitEwmaTicks"/> when the most recent
    /// sample folded into it is older than <paramref name="horizon"/>, so a mean
    /// left over from a regime that has ended cannot refuse work in the present
    /// (issue #3306).
    /// </summary>
    /// <param name="horizon">How recently a wait must have terminated for the
    /// mean to still describe the present. Always
    /// <see cref="LatticeOptions.WalReplayPermitMaxQueueWait"/>: the mean's
    /// whole claim is that waits are exceeding it, and a claim no wait has
    /// tested for longer than the bound itself is not evidence about now.</param>
    private static void ExpireStaleReplayPermitWaitMean(TimeSpan horizon)
    {
        var sample = Volatile.Read(ref _replayPermitWaitSample);
        if (sample != 0 && Stopwatch.GetElapsedTime(sample) < horizon)
            return;

        if (Volatile.Read(ref _replayPermitWaitEwmaTicks) == 0)
            return;

        Volatile.Write(ref _replayPermitWaitEwmaTicks, 0);
        Volatile.Write(ref _replayPermitWaitSample, 0);
    }

    /// <summary>
    /// Test-only view of <see cref="_replayPermitWaitEwmaTicks"/>.
    /// </summary>
    internal static TimeSpan ReplayPermitWaitMeanForTest
        => TimeSpan.FromTicks(Volatile.Read(ref _replayPermitWaitEwmaTicks));

    /// <summary>
    /// Test-only view of the <see cref="Stopwatch"/> timestamp of the sample
    /// behind <see cref="_replayPermitWaitEwmaTicks"/>, or <c>0</c> for none.
    /// </summary>
    internal static long ReplayPermitWaitSampleTimestampForTest
        => Volatile.Read(ref _replayPermitWaitSample);

    /// <summary>
    /// Test-only view of how long ago the sample behind
    /// <see cref="_replayPermitWaitEwmaTicks"/> was taken, or
    /// <see langword="null"/> when no sample stands behind it.
    /// </summary>
    internal static TimeSpan? ReplayPermitWaitSampleAgeForTest
    {
        get
        {
            var sample = Volatile.Read(ref _replayPermitWaitSample);
            return sample == 0 ? null : Stopwatch.GetElapsedTime(sample);
        }
    }

    /// <summary>
    /// Test-only seam that drives <see cref="IsReplayPermitQueueNotDraining"/>
    /// deterministically, so the admission predicate is exercised at the seam
    /// rather than by racing a real storm.
    /// </summary>
    /// <param name="mean">The smoothed queue wait to publish.</param>
    /// <param name="sinceLastProgress">Time to backdate the last progress
    /// reading by, or <see langword="null"/> to report that no progress has ever
    /// been made.</param>
    /// <param name="sinceLastSample">Time to backdate the sample standing behind
    /// <paramref name="mean"/> by, or <see langword="null"/> - the default - to
    /// stamp it <b>now</b>. Defaulting to fresh is what lets a fixture that says
    /// nothing about freshness keep proving exactly what it proved before issue
    /// #3306 gave the mean an expiry at all.</param>
    /// <param name="sinceHolderProgress">Time to backdate the last replay-holder
    /// progress stamp by, or <see langword="null"/> - the default - to clear it
    /// (forwarded to <see cref="SeedReplayHolderProgressForTest"/>).</param>
    internal static void SeedReplayPermitWaitStateForTest(
        TimeSpan mean, TimeSpan? sinceLastProgress, TimeSpan? sinceLastSample = null, TimeSpan? sinceHolderProgress = null)
    {
        SeedReplayHolderProgressForTest(sinceHolderProgress);
        Volatile.Write(ref _replayPermitWaitEwmaTicks, mean.Ticks);
        Volatile.Write(
            ref _replayPermitWaitSample,
            Stopwatch.GetTimestamp()
                - (long)((sinceLastSample ?? TimeSpan.Zero).TotalSeconds * Stopwatch.Frequency));
        Volatile.Write(
            ref _lastReplayPermitProgress,
            sinceLastProgress is null
                ? 0
                : Stopwatch.GetTimestamp() - (long)(sinceLastProgress.Value.TotalSeconds * Stopwatch.Frequency));
    }

    /// <summary>
    /// Test-only entry to <see cref="NoteReplayPermitArrival"/>, so the
    /// queueing-epoch stamp is assertable without racing a real storm.
    /// </summary>
    /// <param name="epochAge">When supplied, shift whatever epoch this arrival
    /// stamped further into the past by this much, so a queue that began filling
    /// some time ago is expressible without sleeping.
    /// <para>
    /// It <b>shifts</b> the production stamp rather than writing one of its own,
    /// deliberately. A hook that wrote the timestamp itself would reproduce the
    /// behaviour under test and would keep passing with the stamp removed from
    /// the production path, which is the precise shape of a test that proves
    /// nothing. When nothing was stamped, nothing is shifted.
    /// </para>
    /// </param>
    internal static void NoteReplayPermitArrivalForTest(TimeSpan? epochAge = null)
    {
        NoteReplayPermitArrival();

        if (epochAge is null)
            return;

        var stamped = Volatile.Read(ref _lastReplayPermitProgress);
        if (stamped != 0)
        {
            Volatile.Write(
                ref _lastReplayPermitProgress,
                stamped - (long)(epochAge.Value.TotalSeconds * Stopwatch.Frequency));
        }
    }

    /// <summary>
    /// Test-only entry to <see cref="NoteReplayPermitDeparture"/>.
    /// </summary>
    internal static void NoteReplayPermitDepartureForTest() => NoteReplayPermitDeparture();

    /// <summary>
    /// Test-only entry to <see cref="NoteReplayPermitQueueWait"/>, so the
    /// smoothing behaviour is assertable without driving a real permit wait.
    /// </summary>
    /// <param name="wait">The observed queue wait to fold in.</param>
    /// <param name="acquired">Whether the wait ended in acquisition.</param>
    internal static void NoteReplayPermitQueueWaitForTest(TimeSpan wait, bool acquired)
        => NoteReplayPermitQueueWait(wait, acquired);

    /// <summary>
    /// Builds the message of a replay-admission refusal, naming the condition
    /// the refusing arm actually observed (issue #3921).
    /// </summary>
    /// <remarks>
    /// <para>
    /// The two arms need different messages because they have opposite
    /// remedies. A <see cref="ReplayPermitDrainVerdict.WaitExceeded"/> refusal
    /// is a queue that is deep and slow, and the queue-depth option is a
    /// relevant lever. A <see cref="ReplayPermitDrainVerdict.NoProgress"/>
    /// refusal is permits that are not coming back: the replays holding them are
    /// slow, typically bound on the grain store, and a queue-depth option does
    /// nothing for it. The single message this replaced reported the smoothed
    /// wait on both arms, so on the no-progress arm it asserted "not draining"
    /// beside a measured <c>0 ms</c> wait and pointed at the queue-depth option,
    /// which sent the investigation behind issue #3921 the wrong way twice.
    /// </para>
    /// <para>
    /// Pure and internal so the wording of each arm is testable without driving
    /// a real refusal.
    /// </para>
    /// </remarks>
    internal static string DescribeReplayAdmissionRefusal(
        ReplayPermitDrainVerdict verdict,
        int queued,
        int bound,
        LatticeReplayAdmissionClass admissionClass,
        int ceiling,
        TimeSpan smoothedWait,
        TimeSpan sinceLastProgress,
        TimeSpan maxQueueWait)
    {
        var head =
            $"The per-silo WAL replay permit queue already holds {queued} admitted waiter(s), with a "
            + $"limit of {bound} admitted for a {admissionClass} caller against a ceiling of "
            + $"{ceiling} permit(s), and ";

        if (verdict == ReplayPermitDrainVerdict.HoldersSlow)
        {
            return head
                + $"no permit has been released to the queue in {sinceLastProgress.TotalSeconds:F0} s, although the "
                + "replays holding the permits are still advancing: one read a WAL slice within the "
                + $"{nameof(LatticeOptions)}.{nameof(LatticeOptions.WalReplayPermitMaxQueueWait)} of "
                + $"{maxQueueWait.TotalMilliseconds:F0} ms. The holders are slow, not stalled: replay throughput is "
                + "below demand, which is a capacity condition. This activation was refused admission rather than "
                + "queued behind replays it could not outlast. Retry after a backoff. Read "
                + "orleans.lattice.wal.replay.permit_hold for how long a replay holds its permit; on remote WAL storage "
                + "a long hold is usually per-read latency multiplied by the WAL window each leaf replays (issue "
                + "#5877).";
        }

        if (verdict == ReplayPermitDrainVerdict.NoProgress)
        {
            return head
                + $"no permit has been released to the queue in {sinceLastProgress.TotalSeconds:F0} s, and no replay "
                + "holding a permit has read a WAL slice in that window either: no queued "
                + $"activation has acquired a replay permit for at least the "
                + $"{nameof(LatticeOptions)}.{nameof(LatticeOptions.WalReplayPermitMaxQueueWait)} of "
                + $"{maxQueueWait.TotalMilliseconds:F0} ms. The permits already issued are not coming back, "
                + "so the replays holding them have stopped advancing; this is a replay hold-time condition, not a queue "
                + "that is too deep. This activation was refused admission rather than queued behind work it "
                + "could not outlast. Retry after a backoff. Check replay and grain-store throughput: read "
                + "orleans.lattice.wal.replay.permit_hold against the service rate on "
                + "orleans.lattice.wal.replay.permits_served, and the grain store's write latency. If replays "
                + "are bound on the store, raising "
                + $"{nameof(LatticeOptions)}.{nameof(LatticeOptions.WalMaterialiserMaxConcurrentReplays)} "
                + "lengthens every hold and makes this refusal more frequent, not less; lower it toward the "
                + "store's write parallelism instead. A permit withheld by memory backpressure also does not "
                + "return; see orleans.lattice.wal.replay.permits_withheld.";
        }

        return head
            + $"the queue is not draining: the smoothed queue wait is {smoothedWait.TotalMilliseconds:F0} ms, "
            + $"at or above the {nameof(LatticeOptions)}.{nameof(LatticeOptions.WalReplayPermitMaxQueueWait)} of "
            + $"{maxQueueWait.TotalMilliseconds:F0} ms. This activation was refused admission rather than queued "
            + "behind work it could not outlast, even below the queue-depth limit. Retry after a backoff. "
            + $"{nameof(LatticeOptions)}.{nameof(LatticeOptions.WalReplayPermitQueueDepthPerPermit)} "
            + "set to zero disables replay admission refusals; raising it does not cure a slow queue. "
            + "If orleans.lattice.wal.replay.permit_hold is long, the "
            + "replays themselves are slow and the queue is a symptom.";
    }

    /// <summary>
    /// Whether a replay permit is free with no waiter parked ahead of an
    /// arrival, in which case admission never refuses (issue #5992, A1): a
    /// refusal there sheds no load, since the caller retries, and leaves the
    /// permit idle.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Read at the decision, in the same synchronous step as the refusal it
    /// overrides, so it cannot be a stale reading. A wait-arm verdict is about
    /// the queue as it was when its samples were taken, and the admitted-waiter
    /// count can include arrivals that are not parked; neither says a permit is
    /// free now.
    /// </para>
    /// <para>
    /// A free count implies no waiter is parked: <see cref="SemaphoreSlim"/>
    /// hands a released permit directly to a parked waiter rather than raising
    /// <see cref="SemaphoreSlim.CurrentCount"/>. Every acquire of the replay gate
    /// is either a queued <c>WaitAsync</c> or a zero-timeout probe that never
    /// overtakes a parked waiter, so a positive count is a permit nobody is
    /// queued for.
    /// </para>
    /// <para>
    /// That premise is #5992's G1, pinned by issue #6006: the detector
    /// <c>A_drive_probe_is_refused_while_a_replay_waiter_is_parked_even_just_after_a_release</c>,
    /// and <c>ReplayGateAcquireSiteTests</c>, which fixes the gate's acquire
    /// sites so a new acquire that could overtake a parked waiter fails the
    /// build. The sites are <see cref="AcquireReplayPermitAsync"/>, the
    /// retained wait in <see cref="WaitRetainedReplayPermitAsync"/> (issue
    /// #6006) and the permit re-take in <c>ResumeReplayPermitAsync</c>, which
    /// wait, and <see cref="TryAcquireStarvationReplayPermit(SemaphoreSlim, StarvationDriveOrigin, out bool)"/>, which probes.
    /// </para>
    /// </remarks>
    private static bool IsReplayPermitFreeWithNoWaiterAhead()
        => Volatile.Read(ref _replayConcurrencyGate) is { CurrentCount: > 0 };

    /// <summary>
    /// Whether an activation replay of <paramref name="treeId"/> runs outside the per-silo
    /// replay gate (#6166): the tree registry's own leaves. Every gated replay of a user tree
    /// reads its shard map from the registry with its permit lent
    /// (<see cref="ResolveReplayShardMapAsync"/>), and the registry reads that map through
    /// these leaves; gated, a registry leaf activating while the gate was full queued behind
    /// - or was refused by - holders that were waiting on it, and every holder in the cluster
    /// waited on the registry until its response timeout. A registry leaf's replay is bounded
    /// by the number of registered trees and makes no registry call of its own, so it adds no
    /// unbounded load the gate exists to bound. Other system trees - the replication logs and
    /// queues among them - can be large, and stay gated.
    /// <para>
    /// The control-plane policy trees in <see cref="ControlPlaneReplayGateExemptTreeIds"/> are
    /// exempt too (#6483, #6499). Every authorized request reads them - membership groups and
    /// edges, the authorization policy, the app and tenant registries - so gated behind a
    /// queue of user-tree and view replays they were refused admission, the refusal surfaced
    /// as storage back-pressure on the authorization path, and the cluster's control plane was
    /// unreachable for as long as the data plane was busy. Their replay reads its shard map
    /// from the registry, which is itself exempt, so ungated it cannot wait on a gated holder.
    /// The set is fixed, so the replays it admits outside the gate are bounded by those trees'
    /// leaf counts. Their audit trees, history views, and usage ledgers grow with traffic,
    /// and stay gated.
    /// </para>
    /// <para>
    /// The backup catalog and the runtime replication configuration are control-plane reads
    /// of the same kind (#6483): after a silo loss the catalog's leaves were refused
    /// admission on the wait_exceeded arm hundreds of times, so backup listing failed for as
    /// long as user-tree replays held the queue. Both are bounded: the replication
    /// configuration is a single OR-Map key, and the catalog holds one small manifest row per
    /// backup, so a few leaves even for a long backup history. The backup artifact store,
    /// the catalog's history and index views, and the replication logs and queues grow with
    /// data, and stay gated.
    /// </para>
    /// <para>
    /// The schema policy and version-config trees are read on the write path of every
    /// governed tree whenever a silo's policy cache misses, and a membership change drops
    /// that cache cluster-wide. After a silo loss, gated policy leaves were refused admission
    /// behind the data-plane replays, so every governed write waited on its policy read until
    /// the response timeout and was never acknowledged. Both trees hold one small row per
    /// governed tree. The schema dead-letter queue and the policy history view grow with
    /// traffic, and stay gated.
    /// </para>
    /// </summary>
    internal static bool IsReplayGateExempt(string? treeId)
    {
        if (treeId is null)
            return false;

        if (string.Equals(treeId, LatticeConstants.RegistryTreeId, StringComparison.Ordinal))
            return true;

        foreach (var exempt in ControlPlaneReplayGateExemptTreeIds)
        {
            // A physical tree derived from an exempt logical tree (a resize or restore
            // target, "{logical}/resized/{id}") serves the same reads.
            if (treeId.StartsWith(exempt, StringComparison.Ordinal)
                && (treeId.Length == exempt.Length || treeId[exempt.Length] == '/'))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// The control-plane policy trees whose leaves replay outside the per-silo replay gate
    /// (#6483); see <see cref="IsReplayGateExempt"/>. The names are owned by the membership,
    /// auth, apps, tenancy, backup, and replication packages and are part of their persisted
    /// format.
    /// </summary>
    internal static readonly string[] ControlPlaneReplayGateExemptTreeIds =
    [
        "sys-membership-groups",
        "sys-membership-edges",
        LatticeTenantAdminScope.PlatformScopeId,
        LatticeConstants.AppRegistryTreePrefix + "registry",
        LatticeConstants.TenantRegistryTreePrefix + "registry",
        "sys-backup-catalog",
        "sys-replication-config",
        "sys-schema-policy",
        "sys-schema-version",
    ];

    /// <summary>
    /// Applies the replay admission decision (issue #3284) and throws the
    /// refusal when it refuses: past the depth bound with the holders stalled or
    /// slow, or a current smoothed wait at or above the bound.
    /// </summary>
    /// <param name="options">The tree's resolved options.</param>
    /// <param name="admissionClass">The ambient admission class.</param>
    /// <param name="sideEffectFree">
    /// <see langword="true"/> for the pre-check ahead of the snapshot rehydrate
    /// (issue #5877). It then reads the gate's state without discarding a stale
    /// mean, so it leaves the gate exactly as it found it, and the acquisition
    /// that follows the rehydrate decides afresh. A refusal records the same
    /// metric and throws the same exception either way: it is a refusal, not a
    /// probe.
    /// </param>
    /// <returns>
    /// <see langword="null"/> when admitted. Otherwise the refusal its callers
    /// receive while the replay keeps its gate position (issue #6006): returned
    /// only by the acquisition, for an Interactive wait-arm refusal that took a
    /// retention slot below R. The pre-check passes such an arrival without a
    /// side effect, so it rehydrates and is decided again here.
    /// </returns>
    /// <exception cref="LatticeSaturatedException">Admission was refused.</exception>
    private RetainedReplayRefusal? ThrowIfReplayAdmissionRefused(
        LatticeOptions options, LatticeReplayAdmissionClass admissionClass, bool sideEffectFree)
    {
        var belowBound = TryAdmitReplayPermitWaiter(
            options.WalReplayPermitQueueDepthPerPermit, admissionClass, out var queued, out var bound);
        var sinceProgress = TimeSpan.Zero;
        var verdict = bound > 0 && queued > 0
            ? sideEffectFree
                ? ClassifyReplayPermitQueueDrainWithoutSideEffects(options.WalReplayPermitMaxQueueWait, out sinceProgress)
                : ClassifyReplayPermitQueueDrain(options.WalReplayPermitMaxQueueWait, out sinceProgress)
            : ReplayPermitDrainVerdict.Draining;
        if ((verdict == ReplayPermitDrainVerdict.WaitExceeded
                || (!belowBound && verdict is ReplayPermitDrainVerdict.NoProgress or ReplayPermitDrainVerdict.HoldersSlow))
            && !IsReplayPermitFreeWithNoWaiterAhead())
        {
            // A retainable arrival passes the pre-check untouched (issue #6006):
            // it would only be refused here and then retained at acquisition, and
            // refusing it before the rehydrate would forfeit its position. The
            // reading is advisory; the acquisition decides again, and refuses it
            // after all if retention has filled up meanwhile.
            if (sideEffectFree && IsReplayRetainable(admissionClass, verdict))
                return null;

            _replayAdmissionPhase = ReplayAdmissionPhase.RefusedAdmission;

            // A typed, retryable back-pressure refusal rather than a bespoke
            // exception: the caller contract is identical to every other
            // saturation refusal in this library - back off and retry, the regime
            // clears - and a second type carrying the same contract would only
            // fragment the catch sites that already honour it.
            //
            // Attributed to the arm that fired (issue #3921). The arms have
            // different remedies - a long smoothed wait is too much queued, no
            // progress is permits not coming back, slow holders are too little
            // replay throughput (issue #5877) - and before the tag a reader had to
            // parse exception text to tell them apart.
            var arm = verdict switch
            {
                ReplayPermitDrainVerdict.NoProgress => LatticeMetrics.SaturationArmNoProgress,
                ReplayPermitDrainVerdict.HoldersSlow => LatticeMetrics.SaturationArmHoldersSlow,
                _ => LatticeMetrics.SaturationArmWaitExceeded,
            };
            _replayAdmissionRefusalArm = (string?)arm.Value;
            LatticeMetrics.RecordSaturationRefusal(
                state.State.TreeId,
                LatticeSaturationSource.ReplayPermitAdmission,
                arm);
            var message = DescribeReplayAdmissionRefusal(
                verdict,
                queued,
                bound,
                admissionClass,
                Volatile.Read(ref _replayConcurrencyCeiling),
                ReplayPermitWaitMeanForTest,
                sinceProgress,
                options.WalReplayPermitMaxQueueWait)
                + (verdict is ReplayPermitDrainVerdict.NoProgress or ReplayPermitDrainVerdict.HoldersSlow
                    ? DescribeReplayPermitHolders()
                    : string.Empty);

            // Retained (issue #6006): the callers are refused fast exactly as
            // below, but the replay's own wait stays parked in arrival order.
            if (!sideEffectFree
                && admissionClass == LatticeReplayAdmissionClass.Interactive
                && verdict == ReplayPermitDrainVerdict.WaitExceeded
                && TryReserveReplayRetention())
            {
                _replayAdmissionPhase = ReplayAdmissionPhase.QueuedForPermit;
                return new RetainedReplayRefusal(message, state.State.TreeId!);
            }

            throw new LatticeSaturatedException(
                message,
                state.State.TreeId!,
                LatticeSaturationSource.ReplayPermitAdmission);
        }

        return null;
    }

    /// <summary>
    /// Refuses a replay that admission would refuse <b>before</b> its snapshot
    /// rehydrate rather than after it (issue #5877).
    /// </summary>
    /// <remarks>
    /// <para>
    /// The permit is acquired after the rehydrate, deliberately: the rehydrate
    /// decides the replay's start, and it holds no permit while it waits on its own
    /// memory admission. But the admission decision only reads process-wide
    /// state, so making it only after the rehydrate meant a refused activation had
    /// already spent the rehydrate - 9 to 37 seconds of snapshot reads on the
    /// Layer 3 rig - and every re-armed replay paid it again. During the measured
    /// cold-restart stall those wasted rehydrates were most of the storage traffic.
    /// </para>
    /// <para>
    /// The same decision runs again at acquisition, so the pre-check cannot admit
    /// anything the acquisition would refuse. Between the two the gate can change
    /// either way: a pass followed by a refusal is the behaviour before this check,
    /// and a refusal that a later acquisition would have admitted fails early
    /// what the caller's retry then admits.
    /// </para>
    /// <para>
    /// Only options this activation has already resolved are used, so the check
    /// adds no await and no admission phase ahead of the rehydrate, and leaves the
    /// attribution of a cancellation there exactly as it was (issue #2770). The
    /// first replay of an activation therefore still rehydrates before it is
    /// judged; what this removes is the repeated cost, because every re-armed
    /// replay of a refused activation runs with its options cached.
    /// </para>
    /// </remarks>
    /// <exception cref="LatticeSaturatedException">Admission was refused.</exception>
    private void ThrowIfReplayAdmissionRefusedBeforeRehydrate()
    {
        if (string.IsNullOrEmpty(state.State.TreeId) || IsReplayGateExempt(state.State.TreeId) || _options is not { } options)
            return;

        ThrowIfReplayAdmissionRefused(options, LatticeReplayAdmissionContext.Current, sideEffectFree: true);
    }

    /// <summary>
    /// Acquires a permit from the per-silo replay concurrency gate, returning
    /// the semaphore so the caller can release it once the replay completes.
    /// Returns <c>null</c> for a leaf with no tree id (a no-op activation that
    /// does no replay and must not consume a permit).
    /// </summary>
    /// <remarks>
    /// The caller must enter the <c>try</c> whose <c>finally</c> releases the
    /// permit as the very next statement. The gate is sized once by
    /// <see cref="ResolveReplayConcurrencyGate"/> and is never re-created or
    /// topped up, so a permit lost between the acquisition and that region is
    /// lost for the lifetime of the process, and the resulting exhaustion is a
    /// silent wait rather than a fault (issue #2256).
    /// </remarks>
    /// <param name="rehydratedFromSnapshot">
    /// Whether this replay rehydrated a snapshot: the shed-ordering class its
    /// resident footprint registers under if it is retained (issue #6006).
    /// </param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <exception cref="LatticeSaturatedException">Admission was refused, including a retained replay aging out.</exception>
    private async Task<SemaphoreSlim?> AcquireReplayPermitAsync(bool rehydratedFromSnapshot, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(state.State.TreeId) || IsReplayGateExempt(state.State.TreeId))
            return null;

        // Phase tracking for issue #2770. This method has TWO awaits and only
        // the second is the permit queue; the classifier downstream used to
        // infer the phase from `replayPermit is null`, which is true for both
        // and so reported a cancellation in the options resolve as one queued
        // for a permit. Recording the phase as it is entered is what makes the
        // two distinguishable, and it has to be recorded here because this is
        // the only frame that knows which await it is sitting in.
        _replayAdmissionPhase = ReplayAdmissionPhase.ResolvingOptions;
        var options = await GetOptionsAsync();
        var gate = ResolveReplayConcurrencyGate(options, WalStoreIsRemote, ResolveLogger);
        PublishEstateLoadGate();
        RestoreReplayStorageWhenIdle(gate, Stopwatch.GetTimestamp());

        // Read here, while the activation is known valid and before any permit
        // is taken: from the queue wait to the release, the permit path tags with
        // these and never reads state (issue #5775).
        _replayPermitTreeId = state.State.TreeId;
        _replayPermitMetricTreeId = MetricTreeId;

        // ADMISSION CONTROL (issue #3284). Read BEFORE the counter below is
        // incremented and before the wait is entered, because the whole point is
        // to keep this activation out of a queue it cannot reach the head of: 87
        // waiters were measured against a ceiling of 6, and every one of them was
        // going to burn its request deadline and enqueue a replacement.
        //
        // The class is ambient and flows on RequestContext, so the ANN key walk
        // that provoked the measured backlog is classified at the top of its own
        // fan-out and every leaf it reaches inherits the classification without
        // knowing the seam exists.
        //
        // Depth alone still cannot refuse healthy fan-out (#3290). A fresh
        // excessive mean is evidence of harm even below that bound (#4071).
        // No-progress still needs depth: quietness alone must not refuse a new
        // burst. A disabled bound and an empty queue retain unconditional admission.
        var admissionClass = LatticeReplayAdmissionContext.Current;
        var bulk = admissionClass == LatticeReplayAdmissionClass.Bulk;
        var retention = ThrowIfReplayAdmissionRefused(options, admissionClass, sideEffectFree: false);
        var retentionHandedOff = false;

        _replayAdmissionPhase = ReplayAdmissionPhase.QueuedForPermit;

        // Issue #2873. The queue wait is the discriminator for
        // `canceled_awaiting_permit`, which is honest about WHERE an activation
        // was cancelled and silent about WHY: the Orleans request deadline spans
        // the whole grain call, so an activation that burned its budget upstream
        // arrives here already doomed and is cancelled within seconds. The count
        // is identical whether the gate was saturated or idle; only the duration
        // separates them.
        //
        // Measured with Stopwatch timestamps rather than DateTime: this is the
        // mass-reactivation path, and the ticks are a struct pair with no
        // allocation and no clock-adjustment sensitivity.
        var queuedAt = Stopwatch.GetTimestamp();

        // Issue #3047. The counter is incremented BEFORE the wait and decremented
        // in a `finally`, because the un-terminated set is exactly what neither
        // recording site below can observe: both run downstream of WaitAsync, so
        // an activation that never acquires records nothing anywhere. The
        // `finally` is not tidiness - the catch below handles
        // OperationCanceledException only, so a decrement mirrored onto the two
        // recording sites would leak on any other exception, permanently, on a
        // static that is never rebuilt.
        // Issue #3290. The arrival is registered through a helper rather than a
        // bare Interlocked.Increment because the empty-to-non-empty transition
        // also stamps the queueing epoch, which is what stops a burst arriving
        // after a quiet period from being judged against a timestamp the
        // quietness itself made stale.
        NoteReplayPermitArrival();
        try
        {
            // Issue #3044. Both recording sites below are terminal, so a wait that
            // never returns records on neither of them and the histogram falls
            // silent about exactly the state a saturated gate produces. The scope
            // registers this wait as in flight for its duration and is disposed in
            // its own `finally`, so it covers both terminal paths AND leaves the
            // entry live for a wait that has no terminal path - which is the whole
            // observable being added.
            //
            // It nests INSIDE the #3047 counter rather than sitting beside it, and
            // that is load-bearing rather than stylistic: one `finally` per state
            // means every exit decrements exactly once and disposes exactly once.
            // Mirroring either onto the recording sites instead would double-count
            // on a process-wide static that is never rebuilt, so the error would be
            // permanent and would present as a negative standing depth (or a
            // phantom in-flight waiter) on an idle gate.
            var permitWaitScope = LatticeMetrics.EnterWalReplayPermitWait(state.State.TreeId);
            try
            {
                // Retained (issue #6006): the parked leaf is accounted against the
                // resident working set, which may shed it like any other leaf. A
                // shed deactivates it, and the deactivation drops the retained wait.
                // Its callers are refused once its wait holds a gate position.
                if (retention is not null)
                {
                    // A replay retained before on this activation, which aged
                    // out, still holds its registration; replace it rather than
                    // add a second.
                    ReleaseResidentFootprint();
                    RegisterResidentFootprint(rehydratedFromSnapshot);
                }

                if (retention is not null)
                {
                    // A retained replay declares its demand once its wait holds
                    // its gate position (issue #6006).
                    retentionHandedOff = true;
                    await WaitRetainedReplayPermitAsync(gate, queuedAt, retention, options, cancellationToken);
                }
                else
                {
                    // Only a leaf that actually queues declares the pages it will
                    // read (issue #5877, condition DT1); one admitted at once
                    // records its position with its first read.
                    try
                    {
                        // Issue #6523. A replay that parks in the permit queue
                        // refuses its range callers fast rather than holding them
                        // inline in their non-reentrant leaf turns. Detection is a
                        // read of the free count, never an extra acquire (#5992 G1):
                        // a race that frees a permit here only forfeits the
                        // fast refusal for this wait.
                        if (gate.CurrentCount == 0)
                        {
                            MarkReplayParkedForPermit();
                            await DeclareReplayDemandAsync(options);
                        }

                        try
                        {
                            await WaitReplayPermitByClassAsync(gate, admissionClass, cancellationToken).ConfigureAwait(true);
                        }
                        catch (OperationCanceledException)
                        {
                            RecordReplayPermitQueueWait(queuedAt, LatticeMetrics.PermitQueueWaitCanceled, excludeFromWaitMean: bulk);
                            throw;
                        }
                    }
                    finally
                    {
                        _replayParkedForPermit = false;
                    }

                    RecordReplayPermitQueueWait(queuedAt, LatticeMetrics.PermitQueueWaitAcquired, excludeFromWaitMean: bulk);
                }
            }
            finally
            {
                permitWaitScope.Dispose();
            }
        }
        finally
        {
            // A retention slot the wait never took over is returned here, so a
            // fault before the wait cannot strand it.
            if (retention is not null && !retentionHandedOff)
            {
                _replayRetention = null;
                ReleaseReplayRetention();
            }

            if (retention is null || retention.OnCurrentGate)
                NoteReplayPermitDeparture();
        }

        NoteReplayBarrierProgress();
        _replayAdmissionPhase = ReplayAdmissionPhase.HoldsPermit;
        return gate;
    }

    /// <summary>
    /// Waits for a replay permit according to the caller's admission class
    /// (issue #6596). An Interactive wait registers in
    /// <see cref="_queuedInteractiveReplayWaiters"/> for its duration. A Bulk
    /// wait that acquires while Interactive waits are pending returns the permit
    /// and requeues at the tail of the gate's FIFO, so the permit rotates past
    /// queued Bulk waits to the first Interactive one.
    /// </summary>
    /// <remarks>
    /// Without this, Bulk only ever gave way at admission: once queued, a
    /// background replay (a view maintainer, a reconciler, a remediation sweep)
    /// held its FIFO place ahead of every foreground replay that arrived after
    /// it, and a reactivation storm of background leaves filled the
    /// Interactive queue bound and refused the foreground leaf outright.
    /// Permit accounting stays exact: each pass returns exactly the permit it
    /// took before waiting again, and a wait that ends cancelled holds none. A
    /// re-wait that completes synchronously found nobody queued (the stale count
    /// of an Interactive wait about to deregister, or one on a replaced gate), so
    /// the Bulk wait keeps the permit rather than spin.
    /// </remarks>
    internal static async Task WaitReplayPermitByClassAsync(
        SemaphoreSlim gate, LatticeReplayAdmissionClass admissionClass, CancellationToken cancellationToken)
    {
        if (admissionClass != LatticeReplayAdmissionClass.Bulk)
        {
            Interlocked.Increment(ref _queuedInteractiveReplayWaiters);
            try
            {
                await gate.WaitAsync(cancellationToken).ConfigureAwait(true);
            }
            finally
            {
                Interlocked.Decrement(ref _queuedInteractiveReplayWaiters);
            }

            return;
        }

        await gate.WaitAsync(cancellationToken).ConfigureAwait(true);
        while (Volatile.Read(ref _queuedInteractiveReplayWaiters) > 0)
        {
            gate.Release();
            var requeued = gate.WaitAsync(cancellationToken);
            if (requeued.IsCompletedSuccessfully)
                return;

            await requeued.ConfigureAwait(true);
        }
    }

    /// <summary>
    /// Folds one finished permit wait into the saturation state. A wait excluded
    /// from the mean - a Bulk or retained wait, which yields to Interactive ones
    /// by design and so can wait arbitrarily long while the gate serves
    /// foreground work - still stamps queue progress when it acquires, but never
    /// moves the wait-mean arm that refuses Interactive activations (issue #6596).
    /// </summary>
    internal static void NoteReplayPermitQueueWaitByClass(TimeSpan elapsed, bool acquired, bool excludeFromWaitMean)
    {
        if (!excludeFromWaitMean)
            NoteReplayPermitQueueWait(elapsed, acquired);
        else if (acquired)
            Volatile.Write(ref _lastReplayPermitProgress, Stopwatch.GetTimestamp());
    }

    /// <summary>
    /// Who requested a starvation drive, which decides how much of the
    /// process-wide GC share of replay permits the drive may hold (issue #3575).
    /// </summary>
    /// <remarks>
    /// Both callers used to draw on the one share first come, first served. The
    /// timer reaches thousands of leaves in bursts while the sweep issues a few
    /// touches per consumer per cooldown, so the timer won by volume and the
    /// sweep - the only caller that clears a pin holding a tree's cursor floor -
    /// was refused about nine touches in ten while that WAL grew. Never
    /// serialised: the grain interface carries no origin, and a call through it
    /// is always the sweep's.
    /// </remarks>
    internal enum StarvationDriveOrigin
    {
        /// <summary>
        /// The WAL GC scheduler's blocked-leaf sweep, through
        /// <see cref="IBPlusLeafGrain.DriveStarvedCheckpointAsync"/>. The only
        /// drive that lifts a pin holding a tree's cursor floor, so it may use
        /// the whole share.
        /// </summary>
        WalGcSweep,

        /// <summary>
        /// The leaf's own coverage-lag timer, for a leaf that has never
        /// checkpointed (issue #3300) or whose checkpoint has stopped advancing
        /// (issue #3389). It never takes the last free slot of a share that holds
        /// more than one, and while the share is a single slot it yields that
        /// slot to a refused sweep drive.
        /// </summary>
        CoverageLagTimer,
    }

    /// <summary>
    /// How many process-wide GC slots may already be held for a starvation
    /// drive of <paramref name="origin"/> to be admitted, for a replay gate with
    /// <paramref name="ceiling"/> permits in circulation (issues #3480, #3575,
    /// #3610).
    /// </summary>
    /// <remarks>
    /// <para>
    /// The whole share is half the circulating permits, rounded down, with a floor of one,
    /// so interactive activations keep the other half. A WAL GC sweep drive may
    /// fill it. A coverage-lag timer drive is admitted only while the held count
    /// is below one less than that, so the last free slot of the share is always
    /// left for a sweep drive, however many of the others the timer or the sweep
    /// holds.
    /// </para>
    /// <para>
    /// The limit bounds the one process-wide count, not which drives hold it, so
    /// sweep drives can fill the share between them and a timer drive is then
    /// refused. That is intended: the reservation keeps timer drives out of the
    /// last slot and places no limit on the sweep.
    /// </para>
    /// <para>
    /// A single-slot share is the exception. A reservation there would leave the
    /// timer nothing, and the timer is the only remedy for a live leaf the sweep
    /// never reaches, so the two share it, and
    /// <see cref="TryAcquireStarvationReplayPermit(SemaphoreSlim, StarvationDriveOrigin, out bool)"/> instead makes the timer yield
    /// it while a refused sweep drive is outstanding.
    /// </para>
    /// </remarks>
    /// <param name="ceiling">
    /// The replay permits in circulation: the resolved ceiling less any the
    /// heap backpressure is withholding (<see cref="CirculatingReplayPermits"/>).
    /// </param>
    /// <param name="origin">Who requested the drive.</param>
    internal static int StarvationReplayLimit(int ceiling, StarvationDriveOrigin origin)
        => StarvationReplayLimitForShare(Math.Max(1, ceiling / 2), origin);

    /// <summary>
    /// How many process-wide GC slots may already be held for a starvation
    /// drive of <paramref name="origin"/> to be admitted to a GC share of
    /// <paramref name="share"/> slots: the whole share for a sweep drive, and
    /// one less for a coverage-lag timer drive unless the share is a single
    /// slot (issue #3575; see <see cref="StarvationReplayLimit"/>).
    /// </summary>
    /// <param name="share">The GC share, at least one slot (<see cref="StarvationReplayShare"/>).</param>
    /// <param name="origin">Who requested the drive.</param>
    internal static int StarvationReplayLimitForShare(int share, StarvationDriveOrigin origin)
        => origin == StarvationDriveOrigin.CoverageLagTimer && share > 1 ? share - 1 : share;

    /// <summary>
    /// The process-wide GC share of replay permits: how many starvation drives
    /// of either origin may hold a permit at once (issues #3480, #3610, #6914).
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>While any storage target sheds</b> (epic #6907) the share is one slot,
    /// the sweep's reserved slot: a drive of either origin is admitted only into
    /// an empty share, and a coverage-lag timer drive yields that slot to a
    /// refused sweep drive as at any single-slot share.
    /// </para>
    /// <para>
    /// <b>Otherwise</b> it is half the permits that circulate without the
    /// replay storage-pressure governor's withholding (issues #5877, #5971),
    /// rounded down, less that withholding, and never below one. The governor's
    /// permits therefore come out of the GC share before the foreground's half,
    /// which keeps what it would have had without them. Memory and service-time
    /// withholding still shrink both halves, as before. With no storage-withheld
    /// permit this is exactly <see cref="StarvationReplayLimit"/>'s share of
    /// <see cref="CirculatingReplayPermits"/>.
    /// </para>
    /// </remarks>
    /// <param name="ceiling">The resolved replay permit ceiling.</param>
    /// <param name="withheld">Every permit currently withheld from the gate, by any ledger.</param>
    /// <param name="storageWithheld">The part of <paramref name="withheld"/> the storage-pressure governor withholds.</param>
    /// <param name="shedding">Whether any storage target is shedding estate load.</param>
    internal static int StarvationReplayShare(int ceiling, int withheld, int storageWithheld, bool shedding)
    {
        if (shedding)
            return 1;

        var storage = Math.Max(0, storageWithheld);
        var circulating = CirculatingReplayPermits(ceiling, Math.Max(0, withheld - storage));
        return Math.Max(1, circulating / 2 - storage);
    }

    /// <summary>
    /// This silo's estate load gate (epic #6907), published from a leaf's
    /// activation services each time it resolves the replay gate, so the
    /// process-wide GC share and <see cref="SweepStarvationShare"/>, which the
    /// WAL GC scheduler reads without a leaf, can see whether a target sheds
    /// (issue #6914). <see langword="null"/> until a leaf with one has resolved
    /// the gate, which reads as estate load shedding disabled.
    /// </summary>
    private static IEstateLoadGate? _publishedEstateLoadGate;

    /// <summary>
    /// The GC share right now (<see cref="StarvationReplayShare"/>), from the
    /// gate's statics and the published estate load gate. With no gate, or
    /// <see cref="LatticeOptions.EstateLoadSheddingEnabled"/> off, the share is
    /// sized exactly as before issue #6914: the governor's withholding is not
    /// separated out and nothing sheds.
    /// </summary>
    private static int CurrentStarvationReplayShare()
    {
        var ceiling = Volatile.Read(ref _replayConcurrencyCeiling);
        var withheld = Volatile.Read(ref _withheldReplayPermits);
        if (Volatile.Read(ref _publishedEstateLoadGate) is not { IsEnabled: true } estate)
            return StarvationReplayShare(ceiling, withheld, storageWithheld: 0, shedding: false);

        // Read after the combined count: the governor raises its ledger before
        // the combined one and lowers it first, so a torn pair never sizes the
        // share above both the share before the step and the share after it.
        return StarvationReplayShare(
            ceiling, withheld, Volatile.Read(ref _storageWithheldReplayPermits), estate.IsAnyTargetShedding);
    }

    /// <summary>
    /// Publishes this activation's estate load gate for the GC share (issue
    /// #6914). A silo without one leaves whatever was published in place.
    /// </summary>
    private void PublishEstateLoadGate()
    {
        if (context.ActivationServices?.GetService<IEstateLoadGate>() is { } gate)
            Volatile.Write(ref _publishedEstateLoadGate, gate);
    }

    /// <summary>
    /// Publishes <paramref name="gate"/> as the estate load gate the GC share
    /// reads, or clears it. Test-only.
    /// </summary>
    /// <param name="gate">The gate to publish, or <see langword="null"/> for none.</param>
    internal static void SeedEstateLoadGateForTest(IEstateLoadGate? gate)
        => Volatile.Write(ref _publishedEstateLoadGate, gate);

    /// <summary>
    /// The replay permits still in circulation: <paramref name="ceiling"/> less
    /// the <paramref name="withheld"/> ones, never below one (issue #3610).
    /// </summary>
    /// <remarks>
    /// The GC share is sized from this rather than from the configured ceiling.
    /// Withholding follows the heap cycle, so at the withholding floor a ceiling
    /// of six circulates one permit, and a share sized from six (three slots, two
    /// for the timer) lets coverage-lag timer drives hold every permit left while
    /// the sweep - the only drive that lifts a floor-holding pin - is refused at
    /// the gate. Sized from what circulates, that phase is a single-slot share,
    /// which the timer yields to a refused sweep drive. The floor of one matches
    /// the withholding floor, which always leaves one permit in circulation.
    /// </remarks>
    /// <param name="ceiling">The resolved replay permit ceiling.</param>
    /// <param name="withheld">The permits currently withheld from the gate.</param>
    internal static int CirculatingReplayPermits(int ceiling, int withheld)
        => Math.Max(1, ceiling - withheld);

    /// <summary>
    /// The GC share a WAL GC sweep drive may fill on this silo right now, or 0
    /// while this silo's replay gate has not been sized (issue #3761).
    /// </summary>
    /// <remarks>
    /// Read by the WAL GC scheduler to size its concurrent touch fan-out, so a
    /// pass does not launch more sweep drives at once than the non-queueing
    /// admission in <see cref="TryAcquireStarvationReplayPermit(SemaphoreSlim, StarvationDriveOrigin, out bool)"/> can take. It
    /// is this silo's reading: a leaf activated elsewhere is admitted against
    /// its own silo's share, which follows the same configuration, so the
    /// figure is an estimate there rather than a bound. Zero means no leaf has
    /// sized the gate here yet, and so no share is known. While any storage
    /// target sheds it is one, so a pass touches one leaf at a time (issue
    /// #6914).
    /// </remarks>
    internal static int SweepStarvationShare
    {
        get
        {
            var ceiling = Volatile.Read(ref _replayConcurrencyCeiling);
            return ceiling <= 0
                ? 0
                : StarvationReplayLimitForShare(CurrentStarvationReplayShare(), StarvationDriveOrigin.WalGcSweep);
        }
    }

    /// <summary>
    /// Admits a background starvation drive of <paramref name="origin"/> to the
    /// per-silo replay gate without queueing, returning the gate on admission and
    /// <see langword="null"/> on refusal. The caller must have established that
    /// the leaf has a tree id.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Drives share the replay gate but never queue, and hold at most half the
    /// permits in circulation - the configured ceiling less any currently
    /// withheld (rounded down, with a floor of one; issue #3610). Per-tree GC
    /// touch limits do not bound their aggregate demand on this process-wide gate
    /// (issue #3480). The storage-pressure governor's withheld permits come out
    /// of that share first, and while any storage target sheds estate load the
    /// share is a single slot (issue #6914; <see cref="StarvationReplayShare"/>).
    /// Within that share a coverage-lag timer drive never takes
    /// the last free slot, which is kept for WAL GC sweep drives, and where the
    /// share is a single slot it yields that slot while a refused sweep drive is
    /// waiting (issue #3575).
    /// </para>
    /// <para>
    /// <b>A refusal is a result, not an exception (issue #3761).</b> A full GC
    /// share is the routine answer to a bounded background drive, not a fault,
    /// and raising it as a <see cref="LatticeSaturatedException"/> made it the
    /// dominant first-chance exception on a busy silo. It is counted on
    /// <see cref="LatticeMetrics.SaturationRefusals"/> with source
    /// <see cref="LatticeSaturationSource.ReplayPermitAdmission"/> instead.
    /// The same acquire-in-this-frame contract as
    /// <see cref="AcquireReplayPermitAsync(bool, CancellationToken)"/> applies to an
    /// admitted permit.
    /// </para>
    /// </remarks>
    /// <param name="origin">Who requested the drive.</param>
    /// <param name="cancellationToken">Cancels admission.</param>
    private async Task<SemaphoreSlim?> TryAcquireStarvationDrivePermitAsync(
        StarvationDriveOrigin origin, CancellationToken cancellationToken)
    {
        _replayAdmissionPhase = ReplayAdmissionPhase.ResolvingOptions;
        var options = await GetOptionsAsync();
        var gate = ResolveReplayConcurrencyGate(options, WalStoreIsRemote, ResolveLogger);
        PublishEstateLoadGate();
        _replayPermitTreeId = state.State.TreeId;
        _replayPermitMetricTreeId = MetricTreeId;

        cancellationToken.ThrowIfCancellationRequested();
        if (!TryAcquireStarvationReplayPermit(gate, origin, out var timerReserve))
        {
            _replayAdmissionPhase = ReplayAdmissionPhase.RefusedAdmission;

            // A timer drive kept off the slot reserved for the sweep is the
            // reservation working as designed (issues #3575, #6009), not a full
            // share: its own arm, so it is never read as saturation (issue #6013).
            LatticeMetrics.RecordSaturationRefusal(
                state.State.TreeId,
                LatticeSaturationSource.ReplayPermitAdmission,
                timerReserve ? LatticeMetrics.SaturationArmTimerReserve : LatticeMetrics.SaturationArmGcShare);
            return null;
        }

        _replayAdmissionPhase = ReplayAdmissionPhase.HoldsPermit;
        return gate;
    }

    /// <summary>
    /// The smoothed permit wait at or above which the replay gate reads as contended
    /// while its sample is younger than <see cref="ContendedReplayWaitWindow"/>
    /// (issue #6166).
    /// </summary>
    internal static readonly TimeSpan ContendedReplayWait = TimeSpan.FromMilliseconds(250);

    /// <summary>
    /// How long a permit-wait sample keeps the gate reading as contended once the
    /// queue itself has emptied (issue #6166).
    /// </summary>
    internal static readonly TimeSpan ContendedReplayWaitWindow = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Whether replays are contending for the gate: a waiter is queued now, or one
    /// waited at least <see cref="ContendedReplayWait"/> on average within the last
    /// <see cref="ContendedReplayWaitWindow"/>. A wave of cold activations leaves the
    /// queue empty for instants between grants; the recent mean spans those
    /// instants, and lapses on its own once activations stop waiting.
    /// </summary>
    internal static bool IsReplayGateContended()
    {
        if (Volatile.Read(ref _queuedReplayPermitWaiters) > 0)
            return true;

        var sample = Volatile.Read(ref _replayPermitWaitSample);
        return sample != 0
            && Volatile.Read(ref _replayPermitWaitEwmaTicks) >= ContendedReplayWait.Ticks
            && Stopwatch.GetElapsedTime(sample) < ContendedReplayWaitWindow;
    }

    /// <summary>
    /// Reserves a process-wide GC slot and an immediately available shared
    /// replay permit for a drive of <paramref name="origin"/>, sizing the GC
    /// share from the permits in circulation (issue #3610), the storage
    /// governor's withholding and estate load shedding (issue #6914;
    /// <see cref="StarvationReplayShare"/>). A failed attempt
    /// retains neither and never joins a queue.
    /// </summary>
    /// <param name="gate">The per-silo replay concurrency gate.</param>
    /// <param name="origin">Who requested the drive.</param>
    internal static bool TryAcquireStarvationReplayPermit(SemaphoreSlim gate, StarvationDriveOrigin origin)
        => TryAcquireStarvationReplayPermit(gate, origin, out _);

    /// <inheritdoc cref="TryAcquireStarvationReplayPermit(SemaphoreSlim, StarvationDriveOrigin)"/>
    /// <param name="gate">The per-silo replay concurrency gate.</param>
    /// <param name="origin">Who requested the drive.</param>
    /// <param name="timerReserve">
    /// On a refusal, whether a coverage-lag timer drive was kept off the share's
    /// last slot - the one reserved for WAL GC sweep drives, or a single-slot
    /// share yielded to a refused sweep drive (issue #3575) - rather than finding
    /// the share full or no permit free (issue #6013).
    /// </param>
    internal static bool TryAcquireStarvationReplayPermit(SemaphoreSlim gate, StarvationDriveOrigin origin, out bool timerReserve)
    {
        timerReserve = false;
        var share = CurrentStarvationReplayShare();
        var timer = origin == StarvationDriveOrigin.CoverageLagTimer;

        // The single-slot rule reads the share as capped: while a target sheds
        // the share is one slot whatever the ceiling, and the timer yields it to
        // a refused sweep drive there too (issue #6914).
        if (timer
            && share == 1
            && IsSweepDriveRefusalOutstanding())
        {
            timerReserve = true;
            return false;
        }

        // Issue #6166: a coverage-lag timer drive yields while activations contend for
        // the gate. A drive holds its permit for the whole replay of a lagging leaf, and
        // after a bulk seed every leaf lags, so timer drives admitted in the instants a
        // cold-activation wave left the queue empty filled their share and the
        // activations serving reads queued behind them. The sweep is not held back: it
        // alone lifts a floor-holding pin, and its share is the GC model's.
        if (timer && IsReplayGateContended())
        {
            AwaitDiagnostics.Count("leaf.replay.drive.yield-to-contention");
            return false;
        }

        var limit = StarvationReplayLimitForShare(share, origin);
        var reserved = false;
        while (true)
        {
            var held = Volatile.Read(ref _starvationReplayPermits);
            if (held >= limit)
            {
                // The timer's limit is one short of the share: a held count the
                // sweep could still reach is the reserved slot, not a full share.
                timerReserve = timer && held < share;
                break;
            }
            if (Interlocked.CompareExchange(ref _starvationReplayPermits, held + 1, held) == held)
            {
                reserved = true;
                break;
            }
        }

        var acquired = false;
        try
        {
            acquired = reserved && gate.Wait(0);
            return acquired;
        }
        finally
        {
            if (!acquired)
            {
                if (reserved)
                    Interlocked.Decrement(ref _starvationReplayPermits);
                if (!timer)
                    Volatile.Write(ref _sweepDriveRefusedAt, Math.Max(1L, Stopwatch.GetTimestamp()));
            }
            else if (!timer)
            {
                Volatile.Write(ref _sweepDriveRefusedAt, 0);
            }
        }
    }

    /// <summary>Returns both the shared replay permit and its GC reservation.</summary>
    /// <param name="gate">The per-silo replay concurrency gate.</param>
    internal static void ReleaseStarvationReplayPermit(SemaphoreSlim gate)
    {
        gate.Release();
        Interlocked.Decrement(ref _starvationReplayPermits);
    }

    /// <summary>Process-wide count of coverage-lag timer drives reading their consistent cut (#6166).</summary>
    private static int _timerCutDrives;

    /// <summary>
    /// Admits a coverage-lag timer drive to read its consistent cut (#6166): at most as many
    /// at once on this silo as a timer drive may hold of the replay gate's GC share
    /// (<see cref="StarvationReplayLimit"/>), never queueing. Unbounded, every resident
    /// leaf's stall drive read its cut together, so the background load grew with the tree.
    /// Holds no replay permit: a cut reads no WAL. Before the gate is sized no replay has run
    /// here, and the drive is admitted. The caller decrements <see cref="_timerCutDrives"/>.
    /// </summary>
    private static bool TryEnterTimerCutDrive()
    {
        var ceiling = Volatile.Read(ref _replayConcurrencyCeiling);
        if (ceiling <= 0)
        {
            Interlocked.Increment(ref _timerCutDrives);
            return true;
        }

        var limit = StarvationReplayLimitForShare(CurrentStarvationReplayShare(), StarvationDriveOrigin.CoverageLagTimer);
        while (true)
        {
            var held = Volatile.Read(ref _timerCutDrives);
            if (held >= limit)
            {
                return false;
            }

            if (Interlocked.CompareExchange(ref _timerCutDrives, held + 1, held) == held)
            {
                return true;
            }
        }
    }

    /// <summary>Holds <paramref name="count"/> timer cut-drive slots, or releases them when negative; test seam.</summary>
    internal static void AdjustTimerCutDrivesForTest(int count) => Interlocked.Add(ref _timerCutDrives, count);

    /// <summary>
    /// Whether a WAL GC sweep drive was refused within
    /// <see cref="SweepDriveRefusalTimerYield"/> and no sweep drive has been
    /// admitted since (issue #3575).
    /// </summary>
    private static bool IsSweepDriveRefusalOutstanding()
    {
        var refusedAt = Volatile.Read(ref _sweepDriveRefusedAt);
        return refusedAt != 0 && Stopwatch.GetElapsedTime(refusedAt) < SweepDriveRefusalTimerYield;
    }

    /// <summary>
    /// Records a WAL GC sweep drive refusal <paramref name="age"/> ago, or clears
    /// any outstanding one when <paramref name="age"/> is <see langword="null"/>.
    /// Test-only: lets a fixture reach both sides of
    /// <see cref="SweepDriveRefusalTimerYield"/> without waiting it out.
    /// </summary>
    /// <param name="age">How long ago the refusal happened, or <see langword="null"/> for none.</param>
    internal static void SeedSweepDriveRefusalForTest(TimeSpan? age)
        => Volatile.Write(
            ref _sweepDriveRefusedAt,
            age is { } elapsed
                ? Math.Max(1L, Stopwatch.GetTimestamp() - (long)(elapsed.TotalSeconds * Stopwatch.Frequency))
                : 0L);

    /// <summary>
    /// Guards against a second starvation drive stacking on this activation
    /// (issue #2692 Half B).
    /// </summary>
    /// <remarks>
    /// A plain field tested and set in adjacent statements with no await
    /// between, exactly as <c>_snapshotCaptureInFlight</c> is: an Orleans
    /// activation yields only at an await, so the check-and-set cannot be torn
    /// by an interleaved turn even though the drive is
    /// <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/>.
    /// </remarks>
    private bool _starvationDriveInFlight;

    /// <summary>
    /// Stops the drive under way. A row that has left for the new leaf would come back here with its record, and hide what is
    /// written there until the division ends (issue #7047). Null for a read that a delete waits for.
    /// </summary>
    private CancellationTokenSource? _driveToStop;

    private void StopDriveBeforeRowsLeave() => _driveToStop?.Cancel();

    /// <summary>
    /// The stale-projection verdict a starvation drive on this activation last
    /// reached, or <see langword="null"/> when no drive has found the projection
    /// stale (issue #3450).
    /// <para>
    /// A drive replays from the PERSISTED checkpoint. When the WAL has been
    /// trimmed past an offset that checkpoint still needs and no snapshot covers
    /// the gap, the replay throws <see cref="LeafProjectionStaleException"/>, and
    /// nothing a later drive can do changes that: the WAL tail only moves
    /// forward, so replaying the same checkpoint against it throws again, every
    /// time. Before this latch the coverage-lag timer re-drove such a leaf once
    /// per stall window for the life of the activation, and the WAL GC's
    /// blocked-leaf sweep re-drove it on its own cadence. Each drive took a
    /// replay permit from the per-silo gate, and each timer drive surfaced the
    /// fault twice through Orleans' timer logging. One deployment logged about
    /// 10,000 such faults in four hours from roughly 200 leaf partitions while
    /// interactive activations were being refused replay admission.
    /// </para>
    /// <para>
    /// This is a latch on a verdict that cannot clear by itself, not a latch on
    /// a repair that might yet succeed, so it does not reopen the non-convergence
    /// the #3389 re-arm exists to prevent. It is keyed on the persisted
    /// checkpoint signature, and it clears the moment any partition's persisted
    /// checkpoint changes through a genuine apply or an operator reset, which is
    /// the only thing that can change the verdict. A checkpoint <em>hint</em>
    /// cannot clear it: the hint seam refuses to advance the latched partition
    /// (issue #3477), because stamping a captured WAL head over the trimmed,
    /// never-applied range would both lose that range silently and change the
    /// signature, clearing the latch with nothing repaired. It is also per
    /// activation, so an operator rebuild, which deactivates the leaf, always
    /// starts from a clean slate.
    /// </para>
    /// </summary>
    private LeafProjectionStaleDriveLatch? _projectionStaleDriveLatch;

    /// <summary>
    /// The WAL partition ordinal whose replay last threw
    /// <see cref="LeafProjectionStaleException"/> on this activation, or
    /// <c>-1</c> when unknown. Stamped immediately before each stale throw in
    /// the replay core and reset at the start of each starvation drive, so
    /// <see cref="LatchProjectionStaleDriveAsync"/> can record which partition the
    /// verdict is about (issue #3477). The exception carries no partition of its
    /// own, and adding one would widen the public surface.
    /// </summary>
    private int _lastStaleReplayPartition = -1;

    /// <summary>
    /// The latch whose hint refusal has already been logged, so a split retry
    /// that re-offers the same hint does not repeat the warning.
    /// </summary>
    private LeafProjectionStaleDriveLatch? _checkpointHintRefusalLoggedFor;

    /// <summary>
    /// The verdict <see cref="_projectionStaleDriveLatch"/> holds: the persisted
    /// checkpoint signature the stale fault was observed at, the partition the
    /// replay found stale (<c>-1</c> when unknown, which is treated as every
    /// partition), that partition's own persisted checkpoint at the time, the
    /// partition count the signature was computed over, and the fault itself.
    /// </summary>
    private sealed record LeafProjectionStaleDriveLatch(
        long PersistedCheckpointSignature,
        int Partition,
        long PartitionCheckpoint,
        int PartitionCount,
        LeafProjectionStaleException Fault);

    /// <summary>
    /// Sum of the per-partition persisted checkpoints. Persisted checkpoints are
    /// monotonic except across an operator reset, and any change in either
    /// direction changes the sum, so an unchanged sum means no partition moved.
    /// </summary>
    private long ComputePersistedCheckpointSignature(int partitionCount)
    {
        long signature = 0;
        for (var p = 0; p < partitionCount; p++)
        {
            signature += GetPersistedCheckpointForPartition(p);
        }

        return signature;
    }

    /// <summary>
    /// Whether a starvation drive on this activation has already found the
    /// projection stale at the persisted checkpoints it holds now, so another
    /// drive cannot do anything but reach the same verdict (issue #3450).
    /// </summary>
    internal bool IsProjectionStaleDriveLatched(int partitionCount)
        => _projectionStaleDriveLatch is { } latch
            && latch.PersistedCheckpointSignature == ComputePersistedCheckpointSignature(partitionCount);

    /// <summary>
    /// Whether a stale verdict still covers <paramref name="partition"/>
    /// (issue #3477). When the latch names a partition, the test is keyed on
    /// that partition's OWN persisted checkpoint, not on the summed signature
    /// the drive latch uses: a split offers hints for every partition in turn,
    /// and a legitimate advance of a healthy partition ahead of the stale one
    /// changes the sum, which would otherwise release the stale partition's
    /// hint one iteration later. A latch whose partition is unknown refuses
    /// every partition while the summed signature holds, because the only safe
    /// answer to "which range was never applied" when it cannot be answered is
    /// all of them.
    /// </summary>
    /// <param name="partition">The WAL partition ordinal to test.</param>
    private bool IsPartitionStaleLatched(int partition)
    {
        if (_projectionStaleDriveLatch is not { } latch)
        {
            return false;
        }

        return latch.Partition < 0
            ? latch.PersistedCheckpointSignature == ComputePersistedCheckpointSignature(latch.PartitionCount)
            : latch.Partition == partition
                && GetPersistedCheckpointForPartition(partition) == latch.PartitionCheckpoint;
    }

    /// <summary>
    /// Records a stale verdict from a starvation drive and logs it once per
    /// verdict. The log is the operator's signal: the timer path swallows the
    /// fault after this point, so this line is what names the leaf and the
    /// remedy.
    /// </summary>
    private async Task LatchProjectionStaleDriveAsync(int partitionCount, LeafProjectionStaleException fault)
    {
        var signature = ComputePersistedCheckpointSignature(partitionCount);
        if (_projectionStaleDriveLatch is { } existing
            && existing.PersistedCheckpointSignature == signature)
        {
            return;
        }

        var stalePartition = _lastStaleReplayPartition;
        _projectionStaleDriveLatch = new LeafProjectionStaleDriveLatch(
            signature,
            stalePartition,
            stalePartition >= 0 ? GetPersistedCheckpointForPartition(stalePartition) : 0L,
            partitionCount,
            fault);

        // Issue #6058. A retired physical tree - superseded by a resize, or
        // discarded by an undone one - has its WAL released on purpose, so a stale
        // verdict on one of its leaves is the expected end state, not data loss.
        // The latch and the rethrown fault are unchanged; only the operator signal
        // is downgraded, and only on positive evidence that the tree is retired.
        var retention = await ProbePhysicalTreeRetentionAsync();
        if (retention != PhysicalTreeRetention.Live)
        {
            ResolveLogger()?.LogInformation(
                "Leaf {Leaf} on tree {Tree} cannot advance its projection checkpoint because the WAL was trimmed past it, but the physical tree is {Retention}: its WAL was released when the tree was retired, so this is expected and is not data loss. No action is needed.",
                context.GrainId,
                state.State.TreeId,
                retention);
            return;
        }

        ResolveLogger()?.LogError(
            fault,
            "Leaf {Leaf} on tree {Tree} cannot advance its durable projection checkpoint: the WAL has been trimmed past an offset its persisted checkpoint still needs and no snapshot covers the gap. Replaying that checkpoint cannot converge, so further starvation drives on this activation are suppressed until a persisted checkpoint changes. This leaf keeps its WAL retention pin and nothing automatic will repair it. The live activation may hold the only copy of writes in the trimmed range: capture a logical backup or export of the tree BEFORE this activation is recycled or the silo restarts, then rebuild or restore the tree. See docs/lattice/projection-rebuild.md.",
            context.GrainId,
            state.State.TreeId);
    }

    /// <summary>
    /// Whether <see cref="PhysicalTreeRetention.Discarded"/> has been observed
    /// for this leaf's physical tree. Only a discard is cached: an undone
    /// resize's destination is never made live again, whereas a
    /// <see cref="PhysicalTreeRetention.Deleted"/> tree can still be recovered,
    /// so that verdict is re-read on every probe (issue #6058).
    /// </summary>
    private bool _physicalTreeDiscarded;

    /// <summary>
    /// How long <see cref="ProbePhysicalTreeRetentionAsync"/> waits for the tree
    /// deletion grain before failing open. The probe can run while the drive
    /// still holds a replay permit, so it is bounded well inside the response
    /// timeout.
    /// </summary>
    private static readonly TimeSpan PhysicalRetentionProbeBudget = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Asks the tree deletion grain whether this leaf's physical tree is still
    /// live, reusing the liveness verdict the WAL GC sweep already consults
    /// before driving a leaf (<see cref="ITreeDeletionGrain.GetPhysicalRetentionAsync"/>).
    /// A discard is cached for the activation (<see cref="_physicalTreeDiscarded"/>).
    /// The probe is one in-memory, always-interleaved read on the deletion grain,
    /// and runs only where a drive or a latch is already about to happen, never
    /// on a read or write path. It fails open to
    /// <see cref="PhysicalTreeRetention.Live"/> on any fault, as the sweep does,
    /// so an unreachable deletion grain can only leave behaviour as it was
    /// before this check existed, never suppress a drive or an alarm on a live
    /// tree.
    /// </summary>
    private async Task<PhysicalTreeRetention> ProbePhysicalTreeRetentionAsync()
    {
        if (_physicalTreeDiscarded)
        {
            return PhysicalTreeRetention.Discarded;
        }

        var treeId = state.State.TreeId;
        if (string.IsNullOrEmpty(treeId))
        {
            return PhysicalTreeRetention.Live;
        }

        try
        {
            var probe = grainFactory.GetGrain<ITreeDeletionGrain>(treeId).GetPhysicalRetentionAsync();
            PhysicalTreeRetention retention;
            if (probe.IsCompleted)
            {
                retention = await probe;
            }
            else
            {
                try
                {
                    retention = await probe.WaitAsync(PhysicalRetentionProbeBudget);
                }
                finally
                {
                    if (!probe.IsCompleted)
                    {
                        // Abandoned on the budget: observe its eventual fault so it
                        // is never reported as an unobserved task exception.
                        _ = probe.ContinueWith(
                            static t => _ = t.Exception,
                            CancellationToken.None,
                            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                            TaskScheduler.Default);
                    }
                }
            }

            if (retention == PhysicalTreeRetention.Discarded)
            {
                _physicalTreeDiscarded = true;
            }

            return retention;
        }
        catch (Exception ex)
        {
            ResolveLogger()?.LogDebug(
                ex,
                "Could not read the physical retention of tree {Tree} for leaf {Leaf}; treating it as live.",
                treeId,
                context.GrainId);
            return PhysicalTreeRetention.Live;
        }
    }

    /// <summary>
    /// Stands a leaf of a retired physical tree down (issue #6058): stops the
    /// coverage-lag timer, so the leaf stops driving a replay against a WAL its
    /// tree's retirement released, and asks to be deactivated, because nothing
    /// can route to a retired tree and its leaf has no reason to stay resident.
    /// </summary>
    private void StandDownRetiredTreeLeaf()
    {
        System.Threading.Interlocked.Exchange(ref _coverageLagTimer, null)?.Dispose();
        try
        {
            this.DeactivateOnIdle();
        }
        catch (Exception ex)
        {
            ResolveLogger()?.LogDebug(ex, "Could not request deactivation of retired-tree leaf {Leaf}.", context.GrainId);
        }
    }

    /// <summary>
    /// Runs the starvation drive from the coverage-lag timer, absorbing the two
    /// verdicts the timer has no caller to hand to, instead of throwing them out
    /// of the timer callback, whose runtime logs every escaping exception twice.
    /// <para>
    /// A stale projection (issue #3450). The WAL GC's blocked-leaf sweep still
    /// receives the fault from <see cref="DriveStarvedCheckpointAsync()"/> and
    /// classifies it as it always has. The fault has already been logged once by
    /// <see cref="LatchProjectionStaleDriveAsync"/>. A leaf already latched is not
    /// driven at all, so a stale leaf costs a timer tick nothing beyond the
    /// signature comparison.
    /// </para>
    /// <para>
    /// A refused admission (issue #3575). The drive asks for the replay gate's
    /// GC share as a <see cref="StarvationDriveOrigin.CoverageLagTimer"/> drive,
    /// which never takes the last free slot of the share - that one is kept for
    /// the sweep - and a refusal arrives as the
    /// <see cref="LeafStarvationDriveOutcome.AdmissionRefused"/> verdict before
    /// anything is replayed (a result rather than an exception since issue
    /// #3761). It is counted on
    /// <see cref="LatticeMetrics.DriverDeclineRecheckDriveRefused"/> and backed
    /// off: the next <see cref="ComputeTimerDriveDeferrals"/> opportunities to
    /// drive are skipped and counted on
    /// <see cref="LatticeMetrics.DriverDeclineRecheckDriveDeferred"/>, rather
    /// than the drive being re-requested at the next stall threshold. The count
    /// grows with consecutive refusals and is jittered per leaf, so leaves that
    /// were refused together - timers armed by one activation burst tick close
    /// together - do not come back together. A drive that is admitted resets it.
    /// </para>
    /// <para>
    /// Shed storage (#6913). Once its cut has not settled it, and before it reads
    /// the log, the drive asks the estate load gate
    /// whether the storage it would touch is shedding
    /// (<see cref="TryAdmitCoverageLagDrive"/>). A deferred drive yields exactly as
    /// one that steps aside for queued replays does
    /// (<see cref="YieldCoverageLagDriveToShedding"/>): no permit, no read of the log,
    /// and the drive stays owed. An overdue one runs, and is still admitted to the
    /// GC share like any other.
    /// </para>
    /// </summary>
    private async Task DriveStarvedCheckpointFromTimerAsync(int partitionCount, string arm, bool cutFirst = false)
    {
        // #5851, N1: a drive that never ran its replay re-arms the reported-bound catch-up.
        var replayed = false;

        // #6913: held while the drive runs; an overdue admission returns its trickle tokens on dispose.
        EstateAdmission shedding = default;

        // #5941: which arm's drives read the WAL, and what their cuts found, for the benchmark census.
        var armCensus = AwaitDiagnostics.Enabled ? TimerDriveArmCensusName(arm) : null;
        var slicesBefore = _replaySlicesRead;
        var entriesBefore = _replaySliceEntries;
        try
        {
            if (IsProjectionStaleDriveLatched(partitionCount))
            {
                return;
            }

            if (_timerDriveDeferrals > 0)
            {
                _timerDriveDeferrals--;
                ObserveDriverDecline(LatticeMetrics.DriverDeclineRecheckDriveDeferred);
                NoteOwedCatchUpDriveDenied();

                // #6166: a deferred opportunity reads nothing, as a refused one does, so the
                // fast stall check may act on the same evidence again; spent, the leaf was
                // left to the full pass, minutes away, though its backoff had a tick to run.
                _fastStallEvidenceSpent = false;
                return;
            }

            var retention = await ProbePhysicalTreeRetentionAsync();
            if (retention != PhysicalTreeRetention.Live)
            {
                // Issue #6226: a resident leaf that probed Live at activation
                // and re-published after the discard clears its own pins here.
                if (retention == PhysicalTreeRetention.Discarded)
                {
                    await RetireDiscardedTreePinsOnceAsync();
                }

                StandDownRetiredTreeLeaf();
                return;
            }

            // Issue #6166: a stalled leaf that its consistent cut lets pass the span its
            // replay would read - a leaf behind a sorted bulk append's right edge, that
            // applies nothing there - takes the cut head instead, and only banks it. One the
            // cut holds only by a known read replays to that read, never to the head, and
            // the next stall check takes the cut; one a shard hand-off holds open waits for
            // its close, past which a replay now would be read again. Otherwise the drive
            // replays to the head, as before.
            var cut = CutAdvanceOutcome.NotTaken;
            var pinDue = true;
            if (cutFirst)
            {
                // #6166: a cut drive is admitted to the replay gate's timer share, as the
                // replay drive below is, and holds it only while it reads the cut. Unadmitted,
                // every resident leaf's stall drive read the cut at once, so the background
                // load grew with the tree - on the rig it crowded a bulk seed off the WAL
                // shards and storage it appends to. Counted against the timer's share of the
                // replay gate's width, as its replay is, but holding no replay permit: a cut
                // reads no WAL, so it must not crowd out a replay or count as one.
                if (!TryEnterTimerCutDrive())
                {
                    AwaitDiagnostics.Count("leaf.drive.cut.admission-refused");
                    BackOffRefusedTimerDrive();
                    _fastStallEvidenceSpent = false;
                    return;
                }

                var cutStarted = AwaitDiagnostics.Enabled ? Stopwatch.GetTimestamp() : 0L;

                // #6166: a cut drive publishes the durable pin at most once per coverage-lag
                // period. During an ingest every resident leaf is driven every few stall
                // ticks, and each drive's persist mirrored and its bank published the pin to
                // the tree's few shared pin grains: the queue a bulk seed's birth pins wait
                // behind. A durable pin that lags only retains more WAL; the full pass and the
                // deactivation flush still publish it.
                pinDue = IsDrivePinPublishDue((await GetOptionsAsync()).LeafSnapshotMaxCoverageLagSeconds);
                _drivePinQuiet = !pinDue;
                try
                {
                    cut = await TryAdvanceCheckpointFromCutAsync(partitionCount);
                }
                finally
                {
                    Interlocked.Decrement(ref _timerCutDrives);
                    _drivePinQuiet = false;
                }

                CountDriveCut(cut);
                if (armCensus is not null)
                {
                    AwaitDiagnostics.Count(string.Concat(armCensus, ".cut.", cut.ToString()));
                }

                if (cutStarted != 0L)
                {
                    AwaitDiagnostics.Add(string.Concat("leaf.drive.ms.cut.", cut.ToString()), (long)Stopwatch.GetElapsedTime(cutStarted).TotalMilliseconds);
                }
            }

            if (cut is CutAdvanceOutcome.Reached or CutAdvanceOutcome.Deferred)
            {
                replayed = true;
                _consecutiveTimerDriveRefusals = 0;
                if (cut == CutAdvanceOutcome.Reached)
                {
                    // #6166: a Reached drive's bank - flush, snapshot recheck, pin publish.
                    var bankStarted = AwaitDiagnostics.Enabled ? Stopwatch.GetTimestamp() : 0L;
                    _drivePinQuiet = !pinDue;
                    try
                    {
                        await BankDurablePinCoreAsync(partitionCount, flushPendingCheckpoint: true, CancellationToken.None, publishPin: pinDue);
                    }
                    finally
                    {
                        _drivePinQuiet = false;
                    }

                    if (pinDue)
                    {
                        _lastDrivePinPublish = Stopwatch.GetTimestamp();
                    }
                    if (bankStarted != 0L)
                    {
                        AwaitDiagnostics.Add("leaf.drive.ms.bank.Reached", (long)Stopwatch.GetElapsedTime(bankStarted).TotalMilliseconds);
                    }
                }
                else
                {
                    // Nothing was read on this evidence, so the fast stall check may act on
                    // it again once the hand-off closes, rather than wait for a full pass.
                    _fastStallEvidenceSpent = false;
                }

                return;
            }

            var readCap = cut == CutAdvanceOutcome.CatchUp ? _cutCatchUpBounds : null;
            var cappedCatchUp = false;
            if (readCap is null && string.Equals(arm, ReportedBoundCatchUpArm, StringComparison.Ordinal))
            {
                // #5941: the catch-up owes a read to each partition's recorded bound, and no
                // further. Uncapped, a catch-up whose cut a hand-off declined replayed every
                // partition to the head, and under sustained writes a raised bound re-arms it
                // on every tick, so each catch-up re-read the tail of every partition - the
                // stall drive's job, which still drives the partitions it leaves.
                readCap = TakeCatchUpReadCaps(partitionCount);
                if (readCap is null)
                {
                    // The cut, or a live advance since the dispatch, passed every bound.
                    replayed = true;
                    if (AwaitDiagnostics.Enabled)
                        AwaitDiagnostics.Count("leaf.drive.catch-up.nothing-owed");
                    return;
                }

                cappedCatchUp = true;
            }

            // #6913: from here on the drive reads the log. While storage it would touch sheds, it
            // yields as it does to queued replays (#5851, BH3), before it takes a permit; the
            // finally re-arms an owed catch-up (N1). The cut above asks no gate: it reads no log,
            // and most leaves are behind only by what others have logged, which it passes. Nor
            // does a leaf that may lack an acknowledged write (#6979): it would answer without it
            // for as long as it yields.
            if (!string.Equals(arm, OwedReadArm, StringComparison.Ordinal)
                && !TryAdmitCoverageLagDrive(partitionCount, arm, out shedding))
            {
                YieldCoverageLagDriveToShedding(arm);
                await LinkDivisionDespiteSheddingAsync();
                if (string.Equals(arm, StalledDriveArm, StringComparison.Ordinal))
                    await BankOnFullPassAsync(await GetOptionsAsync(), partitionCount, _stalledPassLiveAdvanced || cut == CutAdvanceOutcome.CatchUp, CancellationToken.None);
                if (armCensus is not null)
                {
                    AwaitDiagnostics.Count(string.Concat(armCensus, ".shed-deferred"));
                }

                return;
            }

            if (cappedCatchUp && AwaitDiagnostics.Enabled)
                AwaitDiagnostics.Count("leaf.drive.catch-up.capped");

            try
            {
                LeafStarvationDriveOutcome outcome;
                try
                {
                    // #5941: a read capped below the head is not stall progress (BH1), so the
                    // stall check still drives the partitions this catch-up left.
                    if (cappedCatchUp)
                        CappedCatchUpRead.Value = true;
                    outcome = await DriveStarvedCheckpointAsync(StarvationDriveOrigin.CoverageLagTimer, new ReplayReadCap(readCap));
                }
                finally
                {
                    if (cappedCatchUp)
                        CappedCatchUpRead.Value = false;
                }

                replayed = outcome is LeafStarvationDriveOutcome.Lifted or LeafStarvationDriveOutcome.NoAdvance;
                if (outcome == LeafStarvationDriveOutcome.AdmissionRefused)
                {
                    BackOffRefusedTimerDrive();

                    // #6166: nothing was read on this evidence either, so the fast stall
                    // check may act on it again once the back-off's deferrals are spent,
                    // rather than leave the leaf to the full pass, minutes away.
                    _fastStallEvidenceSpent = false;
                    return;
                }

                _consecutiveTimerDriveRefusals = 0;
            }
            catch (LeafProjectionStaleException)
            {
                _consecutiveTimerDriveRefusals = 0;
            }
        }
        finally
        {
            if (!replayed)
            {
                ReArmReportedBoundCatchUp();
            }
            else
            {
                // #6913: the drive ran, so its deferral, if it had one, is over, and so is
                // the residency hold the deferral took.
                EndCoverageLagDriveDeferral();
            }

            shedding.Dispose();

            if (armCensus is not null)
            {
                AwaitDiagnostics.Add(string.Concat(armCensus, ".slices"), _replaySlicesRead - slicesBefore);
                AwaitDiagnostics.Add(string.Concat(armCensus, ".slice-entries"), _replaySliceEntries - entriesBefore);
            }
        }
    }

    /// <summary>The census prefix of a coverage-lag timer drive's arm label, <c>leaf.drive.arm.&lt;arm&gt;</c> (#5941).</summary>
    private static string TimerDriveArmCensusName(string arm) =>
        string.Concat("leaf.drive.arm.", arm.StartsWith("arm=", StringComparison.Ordinal) ? arm.AsSpan(4) : arm.AsSpan());

    /// <summary>The coverage-lag tick's arm label for a reported-bound catch-up drive (#5851, ruling 2).</summary>
    internal const string ReportedBoundCatchUpArm = "arm=reported-bound-catch-up";

    /// <summary>
    /// Set in the async flow of a reported-bound catch-up whose replay is capped at its
    /// targets (#5941), so the checkpoint advances that replay makes are not counted as
    /// stall progress (<see cref="_checkpointLiveAdvancedSinceStallCheck"/>). An
    /// <see cref="AsyncLocal{T}"/> rather than a field, as <see cref="DriveSliceReadDeadline"/>
    /// is: a checkpoint hint or live advance interleaved on another turn keeps its own
    /// accounting.
    /// </summary>
    private static readonly AsyncLocal<bool> CappedCatchUpRead = new();

    /// <summary>
    /// The one-shot interleaving timer carrying a coverage-lag starvation drive
    /// off the timer's own turn, or <see langword="null"/> when none is pending
    /// or running.
    /// </summary>
    private IDisposable? _interleavedTimerDrive;

    /// <summary>
    /// Test-only: marks a dispatched coverage-lag drive as pending (or clears
    /// it), so a fixture without a grain runtime can reach the tick's
    /// single-outstanding-dispatch path.
    /// </summary>
    /// <param name="pending">Whether a dispatched drive is pending.</param>
    internal void SetInterleavedTimerDrivePendingForTest(bool pending)
        => _interleavedTimerDrive = pending ? new PendingTimerDriveMarker() : null;

    /// <summary>Whether a dispatched coverage-lag drive is pending or running.</summary>
    internal bool InterleavedTimerDrivePendingForTest => _interleavedTimerDrive is not null;

    private sealed class PendingTimerDriveMarker : IDisposable
    {
        public void Dispose()
        {
        }
    }

    /// <summary>
    /// Hands a coverage-lag starvation drive to a one-shot interleaving grain
    /// timer and returns without awaiting it.
    /// <para>
    /// The coverage-lag timer interleaves (issue #6745), but a tick still runs
    /// to completion before the next one fires, and the drive must not hold the
    /// tick open: the drive replays the readable
    /// WAL window and can run for minutes, which is exactly why
    /// <see cref="IBPlusLeafGrain.DriveStarvedCheckpointAsync"/> is
    /// <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/>. Awaited on
    /// the tick it blocked every non-interleaving call on the leaf - including
    /// the shard root's serial <c>GetVisibleRawEntriesAsync</c>, and so every
    /// point write queued behind that serial turn - for the drive's whole
    /// duration (Layer 3 <c>set-point-mv</c> wedge). Running it on an
    /// interleaving turn gives the timer path the concurrency the interface
    /// path already has; it adds no new interleaving, because the GC sweep's
    /// drive already overlaps foreground turns, and the drive's own
    /// single-flight latch and the bank step's in-flight check are unchanged.
    /// </para>
    /// <para>
    /// At most one dispatched drive is outstanding per activation: a tick that
    /// finds one pending or running returns without dispatching another. With
    /// no grain runtime (a unit-test harness, where <c>RegisterGrainTimer</c>
    /// throws) the drive is awaited inline, the behaviour before this existed.
    /// </para>
    /// </summary>
    /// <param name="partitionCount">The tree's WAL partition count.</param>
    /// <param name="arm">The diagnostic label of the arm that requested the drive.</param>
    internal async Task DispatchTimerDriveAsync(int partitionCount, string arm, bool cutFirst = false)
    {
        if (_interleavedTimerDrive is not null)
        {
            return;
        }

        if (AwaitDiagnostics.Enabled)
        {
            // #6166: which arm dispatches the drives, against the leaf count.
            AwaitDiagnostics.Count(string.Concat("leaf.drive.dispatch.", arm.StartsWith("arm=", StringComparison.Ordinal) ? arm[4..] : arm));
        }

        try
        {
            // The callback cannot run before this assignment: it is queued on
            // the activation and the current turn does not yield before it.
            _interleavedTimerDrive = this.RegisterGrainTimer(
                _ => RunInterleavedTimerDriveAsync(partitionCount, arm, cutFirst),
                new GrainTimerCreationOptions(TimeSpan.Zero, Timeout.InfiniteTimeSpan) { Interleave = true });
        }
        catch
        {
            _interleavedTimerDrive = null;
            using (AwaitDiagnostics.Begin("leaf.timer.coverage-lag", context.GrainId, arm))
            {
                await DriveStarvedCheckpointFromTimerAsync(partitionCount, arm, cutFirst);
            }
        }
    }

    private async Task RunInterleavedTimerDriveAsync(int partitionCount, string arm, bool cutFirst)
    {
        try
        {
            using (AwaitDiagnostics.Begin("leaf.timer.coverage-lag.interleaved", context.GrainId, arm))
            {
                await DriveStarvedCheckpointFromTimerAsync(partitionCount, arm, cutFirst);
            }
        }
        finally
        {
            System.Threading.Interlocked.Exchange(ref _interleavedTimerDrive, null)?.Dispose();
        }
    }

    /// <summary>
    /// Counts a refused coverage-lag timer drive and sizes the backoff that
    /// follows it (issue #3575).
    /// </summary>
    private void BackOffRefusedTimerDrive()
    {
        ObserveDriverDecline(LatticeMetrics.DriverDeclineRecheckDriveRefused);
        NoteOwedCatchUpDriveDenied();
        _consecutiveTimerDriveRefusals = Math.Min(
            _consecutiveTimerDriveRefusals + 1, MaxTimerDriveDeferralDoublings + 1);
        _timerDriveDeferrals = ComputeTimerDriveDeferrals(
            context.GrainId.GetHashCode(), _consecutiveTimerDriveRefusals);
    }

    /// <summary>
    /// How many times the coverage-lag timer's refusal backoff doubles before
    /// it stops growing (issue #3575). At two, a leaf refused repeatedly skips
    /// four to seven drive opportunities between attempts - about two hours at
    /// the default five-minute lag bound on the frozen-checkpoint route, which
    /// offers a drive every third tick - so its attempts fall to a small fraction
    /// of their unrefused rate without the leaf being given up on.
    /// </summary>
    internal const int MaxTimerDriveDeferralDoublings = 2;

    /// <summary>
    /// Consecutive coverage-lag timer drives on this activation that were refused
    /// admission, capped at <c><see cref="MaxTimerDriveDeferralDoublings"/> + 1</c>
    /// because it only sizes the next backoff (issue #3575).
    /// </summary>
    private int _consecutiveTimerDriveRefusals;

    /// <summary>
    /// Coverage-lag timer drive opportunities still to be skipped after the
    /// latest refusal (issue #3575).
    /// </summary>
    private int _timerDriveDeferrals;

    /// <summary>
    /// The number of coverage-lag timer drive opportunities to skip after the
    /// <paramref name="consecutiveRefusals"/>'th consecutive refused drive
    /// (issue #3575).
    /// <para>
    /// A nominal count that doubles per refusal, from one up to
    /// <c>1 &lt;&lt; <see cref="MaxTimerDriveDeferralDoublings"/></c>, plus up to
    /// that nominal count again of jitter. The jitter is derived from the grain
    /// id and the refusal count rather than drawn at random, for the reason
    /// <see cref="ComputeCoverageLagJitter"/> is: a given leaf's backoff is
    /// reproducible, while leaves refused in the same burst still spread apart.
    /// </para>
    /// </summary>
    /// <param name="grainIdHash">The leaf's grain id hash.</param>
    /// <param name="consecutiveRefusals">Consecutive refusals so far, at least one.</param>
    internal static int ComputeTimerDriveDeferrals(int grainIdHash, int consecutiveRefusals)
    {
        var nominal = 1 << Math.Clamp(consecutiveRefusals - 1, 0, MaxTimerDriveDeferralDoublings);
        var mixed = ((ulong)(uint)grainIdHash + ((ulong)(uint)consecutiveRefusals * 0x9E3779B97F4A7C15UL))
            * 0xBF58476D1CE4E5B9UL;
        return nominal + (int)((mixed >> 32) % (ulong)nominal);
    }

    /// <inheritdoc />
    /// <remarks>
    /// A call through the grain interface is always the WAL GC sweep's, so it is
    /// admitted as a <see cref="StarvationDriveOrigin.WalGcSweep"/> drive and may
    /// take the whole GC share (issue #3575).
    /// </remarks>
    public Task<LeafStarvationDriveOutcome> DriveStarvedCheckpointAsync()
        => DriveStarvedCheckpointAsync(StarvationDriveOrigin.WalGcSweep);

    /// <summary>
    /// Runs one starvation drive, admitted to the replay gate's GC share as a
    /// drive of <paramref name="origin"/> (issue #3575).
    /// </summary>
    /// <param name="origin">Who requested the drive.</param>
    /// <param name="readCap">How far the drive's replay reads; to the head when unset.</param>
    /// <returns>
    /// The drive's verdict, <see cref="LeafStarvationDriveOutcome.AdmissionRefused"/>
    /// when the GC share had no immediate capacity for a drive of
    /// <paramref name="origin"/> and nothing was replayed (issue #3761).
    /// </returns>
    private async Task<LeafStarvationDriveOutcome> DriveStarvedCheckpointAsync(StarvationDriveOrigin origin, ReplayReadCap readCap = default)
    {
        if (string.IsNullOrEmpty(state.State.TreeId))
        {
            return LeafStarvationDriveOutcome.NotDriven;
        }

        // Resolve options BEFORE the latch is set and before any permit is
        // taken, which is the one ordering that makes a configurable budget
        // possible at all (issue #3065).
        //
        // The budget has to bound every await that runs while this activation
        // holds something another activation needs - but it cannot bound the
        // await that produces the budget. Hoisting the resolve above both the
        // latch and the permit resolves that circularity rather than hiding it:
        // an activation parked here holds no permit and has not claimed the
        // in-flight flag, so it blocks nothing and is safe to leave unbounded.
        // Every await below this line is bounded; this one does not need to be.
        var options = await GetOptionsAsync();
        var budget = options.StarvationDriveBudget;
        var partitionCount = Math.Max(1, options.WalPartitions);

        // A drive that already found this projection stale at these persisted
        // checkpoints cannot reach any other verdict, so the replay is not run
        // again and no permit is taken for it. The caller still receives the
        // typed fault, so the WAL GC sweep classifies the leaf exactly as a real
        // replay would have made it (issue #3450).
        if (IsProjectionStaleDriveLatched(partitionCount)
            && _projectionStaleDriveLatch is { } latch)
        {
            throw new LeafProjectionStaleException(latch.Fault.Message, latch.Fault);
        }

        // Issue #6985: only an open leaf is driven. Until the activation's replay has loaded
        // the snapshot, a replay beside it would fill the cache the snapshot belongs in.
        try
        {
            if (await AwaitOpenBeforeDriveAsync(options) is { } refused)
            {
                return refused;
            }
        }
        catch (LeafProjectionStaleException ex)
        {
            await LatchProjectionStaleDriveAsync(partitionCount, ex);
            throw;
        }

        // The check-and-set is only safe because it is adjacent - see the
        // remarks on _starvationDriveInFlight. The resolve above introduced an
        // await into a method that previously had none before this point, so the
        // pair is re-tested HERE rather than above the resolve. Testing it above
        // and setting it below would span an await and could admit two drives.
        if (_starvationDriveInFlight || _warmRescueInFlight)
        {
            return LeafStarvationDriveOutcome.AlreadyDriving;
        }

        // Nor beside a division that may have rows away. It has to end first, and holds the log until then.
        if (_rowsMayBeAway && !readCap.ReadsAboveGap)
        {
            HaveDivisionGoOn();
            return LeafStarvationDriveOutcome.AlreadyDriving;
        }

        _starvationDriveInFlight = true;
        _lastStaleReplayPartition = -1;

        var startedAt = Stopwatch.GetTimestamp();
        var acquiredAt = startedAt;
        var permitAcquired = false;
        var permitCensusSlot = NoReplayPermitScope;
        long serviceHold = -1;

        // Issue #3479. Sampled so that an abandoned drive can report whether its
        // replay banked anything. Summed across partitions because the log reports
        // one leaf-wide advance, and read here instead of from a counter inside the
        // replay loop, which only accumulates at a partition boundary and so would
        // read zero for a drive abandoned mid-partition.
        var checkpointAtStart = SumCheckpointOffsets(partitionCount, persistedOnly: false);
        var persistedCheckpointAtStart = SumCheckpointOffsets(partitionCount, persistedOnly: true);
        var driveCts = new CancellationTokenSource(budget);
        _driveToStop = readCap.ReadsAboveGap ? null : driveCts;
        SemaphoreSlim? replayPermit = null;
        Task<LeafStarvationDriveOutcome>? driveTask = null;
        try
        {
            // Take a permit from the same per-silo gate every activation replay
            // takes one from, and hold it for the same duration. The drive does
            // precisely the work an activation replay does, so it adds no
            // concurrency the gate was not already sized for, and it must not be
            // exempt: a sweep that bypassed the gate would reintroduce the
            // unbounded-replay pathology of issue #2862 through a side door.
            //
            // Drives never enqueue behind that gate and have a process-wide
            // concurrency cap, because per-tree touch limits do not bound their
            // aggregate demand. Acquisition must stay in this frame so a timeout
            // cannot abandon a successfully acquired permit before assignment.
            // The origin decides how much of that cap the drive may use: a
            // coverage-lag timer drive never takes the last free slot, which is
            // kept for the WAL GC sweep (issue #3575).
            replayPermit = await TryAcquireStarvationDrivePermitAsync(origin, driveCts.Token);
            if (replayPermit is null)
            {
                return LeafStarvationDriveOutcome.AdmissionRefused;
            }

            // A drive runs on a live, already-serving leaf, so unlike an activation
            // replay it has no closed barrier while a nested call has the permit
            // out. That is harmless: the drive never closes the barrier, permit or
            // no permit, so returning the permit changes nothing the leaf serves;
            // it only lets the nested call's target replay (issue #5775).
            permitCensusSlot = EnterReplayPermitScope(replayPermit);
            acquiredAt = Stopwatch.GetTimestamp();
            serviceHold = BeginReplayServiceRateHold();
            permitAcquired = true;

            // The permit is acquired and released in THIS frame, and the work
            // runs in an inner task. That split is the fix.
            //
            // Wrapping the whole region in a timeout instead would abandon the
            // frame whose finally performs the release, so the permit would stay
            // held exactly as it does today - a fix in the tree with the bug
            // still live. Only the outer frame is guaranteed to run its finally,
            // so only the outer frame may own the permit.
            //
            // Both mechanisms are used because neither is sufficient alone. The
            // token reaches the replay's own cancellation checks and any
            // provider that honours it, and genuinely terminates the work. The
            // WaitAsync belt bounds OUR wait when the provider does not honour
            // it - which BPlusLeafGrain.ReplayBarrier.cs already records as an
            // assumption this library refuses to make, since the awaits below
            // reach host-supplied storage whose cancellation behaviour is not
            // ours to assume. The trade the belt accepts is the same one the
            // barrier accepted: work may continue detached. It is bounded
            // because the detached replay dies at its next cancellation check,
            // and it is safe because replay application is idempotent.
            driveTask = DriveStarvedCheckpointCoreAsync(partitionCount, origin, readCap, driveCts.Token);
            return await driveTask.WaitAsync(driveCts.Token);
        }
        catch (OperationCanceledException) when (driveCts.IsCancellationRequested && _rowsMayBeAway && _driveToStop is not null)
        {
            return LeafStarvationDriveOutcome.AlreadyDriving;
        }
        catch (OperationCanceledException) when (driveCts.IsCancellationRequested)
        {
            // Counted on the grain-side instrument rather than left to the
            // verdict this method returns. The verdict is recorded by the
            // scheduler from the value of this call, and the scheduler's touch
            // abandons at the Orleans response deadline - far below any sane
            // budget - so in the wedged case nobody is still listening for the
            // return value. An instrument that cannot fire in the scenario it
            // exists for is the failure mode this epic is made of.
            //
            // One arm covers both shapes of abandonment: giving up while queued
            // for a permit, and giving up while holding one. They are separable
            // without a second arm, because AcquireReplayPermitAsync already
            // records the first on WalReplayPermitQueueWait's 'canceled' arm.
            LatticeMetrics.WalReplayStarvationDriveAbandonments.Add(
                1,
                new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                LatticeTenantLabel.ForTree(state.State.TreeId),
                LatticeMetrics.StarvationDriveAbandonedBudget);

            // Logged with the measured elapsed rather than the budget alone, and
            // split at the moment the permit was acquired (issue #3479). One
            // template with a single piece of storage advice was given whatever
            // the drive had been doing, and could not say how the budget divided
            // between admission and replay. A drive that holds a permit spent its
            // budget replaying, which is the case where storage or the size of
            // the WAL gap is the question, so it reports that split and how far
            // the replay moved the checkpoint. A drive that never took one never
            // read storage, so it must not be sent there.
            //
            // Keyed on whether the acquire returned rather than on
            // `replayPermit is null`: the acquire also returns null, without
            // gating, for a leaf with no tree id, and that drive did replay.
            var abandonedAt = Stopwatch.GetTimestamp();
            if (!permitAcquired)
            {
                // Reachable only when the budget expires during admission itself.
                // GC drives never queue for a permit (issue #3480): a drive that
                // finds no capacity is refused with an AdmissionRefused verdict
                // instead (issue #3761), and never reaches this arm. Admission does no I/O, but it is not
                // free - the first drive in a process sizes the process-wide
                // replay gate, which reads the container CPU grant and the heap
                // ceiling and logs the result - so a budget shorter than that, or
                // a thread stall inside it, expires before the admission check.
                ResolveLogger()?.LogWarning(
                    "WAL GC starvation drive for leaf {Leaf} on tree {Tree} was abandoned after {Elapsed}, before it was admitted to the per-silo WAL replay gate: its {Budget} budget expired before a replay permit was taken, so the replay never started, storage was never read and the leaf's checkpoint did not move. GC drives never queue for a replay permit - a drive that finds no capacity is refused at once with an AdmissionRefused verdict rather than abandoned - so this is neither storage latency nor replay-permit contention: admission itself outlasted the budget, which means the budget is far too small or this drive's thread stalled while it was being admitted (the first drive in a process also sizes the replay gate). Raise StarvationDriveBudget. The in-flight latch has been cleared.",
                    context.GrainId,
                    state.State.TreeId,
                    Stopwatch.GetElapsedTime(startedAt, abandonedAt),
                    budget);
            }
            else
            {
                ResolveLogger()?.LogWarning(
                    "WAL GC starvation drive for leaf {Leaf} on tree {Tree} exceeded its {Budget} budget after {Elapsed} and was abandoned while replaying: it spent {PermitWait} being admitted to the replay gate and then replayed for {Replaying} without finishing. Before it was abandoned the replay advanced the leaf's checkpoint by {CheckpointAdvanced} offset(s) in memory, of which {CheckpointPersisted} are persisted; an in-memory advance is persisted by the leaf's next checkpoint flush. The permit has been released and the in-flight latch cleared. Replay banks its absorbed prefix at every slice boundary, so the next drive resumes from a shorter gap. A repeating abandonment of this form means the replay itself cannot finish inside the budget, either because storage is slow to answer or because the leaf's WAL gap is too large: investigate the storage provider and this leaf's replay gap, not the replay gate.",
                    context.GrainId,
                    state.State.TreeId,
                    budget,
                    Stopwatch.GetElapsedTime(startedAt, abandonedAt),
                    Stopwatch.GetElapsedTime(startedAt, acquiredAt),
                    Stopwatch.GetElapsedTime(acquiredAt, abandonedAt),
                    SumCheckpointOffsets(partitionCount, persistedOnly: false) - checkpointAtStart,
                    SumCheckpointOffsets(partitionCount, persistedOnly: true) - persistedCheckpointAtStart);
            }

            return LeafStarvationDriveOutcome.TimedOut;
        }
        catch (ReplaySliceReadDeadlineExceededException stalled)
        {
            // A slice read did not answer within its deadline (issue #6007): a
            // storage stall, given up before the response timeout could surface it
            // as a raw TimeoutException. The prefix the replay banked at its slice
            // boundaries stands, the permit is released below, and the verdict is
            // the same TimedOut a budget expiry returns, which the sweep retries
            // without charging the consumer. The fault never leaves this method.
            LatticeMetrics.WalReplayStarvationDriveAbandonments.Add(
                1,
                new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                LatticeTenantLabel.ForTree(state.State.TreeId),
                LatticeMetrics.StarvationDriveAbandonedSliceReadDeadline);
            ResolveLogger()?.LogWarning(
                "WAL GC starvation drive for leaf {Leaf} on tree {Tree} gave up a slice read of partition {Partition} from offset {FromExclusive} after its {Deadline} deadline: the storage provider did not answer. This is storage slowness, not a fault of the leaf or the replay gate. The drive advanced the leaf's checkpoint by {CheckpointAdvanced} offset(s) in memory before it stopped; the permit has been released and the drive will be retried.",
                context.GrainId,
                state.State.TreeId,
                stalled.Partition,
                stalled.FromExclusive,
                stalled.Deadline,
                SumCheckpointOffsets(partitionCount, persistedOnly: false) - checkpointAtStart);
            return LeafStarvationDriveOutcome.TimedOut;
        }
        catch (LeafProjectionStaleException ex)
        {
            await LatchProjectionStaleDriveAsync(partitionCount, ex);
            throw;
        }
        catch (Exception ex) when (IsReadMemoryPressure(ex))
        {
            // A leaf that was refused for heap pressure was never given its
            // chance, so it is not a structurally stuck leaf and must not be
            // reported as one. Swallowed rather than rethrown because the sweep
            // treats a fault as a leaf worth abandoning, and this one is worth
            // retrying once pressure lifts.
            return LeafStarvationDriveOutcome.MemoryRefused;
        }
        finally
        {
            if (replayPermit is not null)
            {
                // A drive abandoned at its budget can end while its detached
                // replay has the permit out on a nested call (issue #5775); that
                // replay's resume then releases what it re-takes.
                var permitHeld = ExitReplayPermitScope(permitCensusSlot);
                CompleteReplayServiceRateHold(serviceHold);
                if (permitHeld)
                    ReleaseStarvationReplayPermit(replayPermit);
                else
                    Interlocked.Decrement(ref _starvationReplayPermits);
                if (permitAcquired)
                {
                    RecordReplayPermitHold(acquiredAt);
                    CensusPermitHold(AwaitDiagnostics.Enabled ? DriveCensusKind(origin) : string.Empty, acquiredAt);
                }
            }
            _starvationDriveInFlight = false;
            _driveToStop = null;

            // Disposing the source while detached work can still read its token
            // would fault that work on its next registration, so disposal
            // follows the task when the task outlived us. The same continuation
            // observes the detached fault - without it, an abandoned drive that
            // later throws raises an unobserved-task-exception on a finalizer
            // thread, the shape BPlusLeafGrain.ReplayBarrier.cs already guards.
            // TaskScheduler.Default keeps it off this activation; it touches no
            // grain state.
            if (driveTask is null || driveTask.IsCompleted)
            {
                driveCts.Dispose();
            }
            else
            {
                _ = driveTask.ContinueWith(
                    static (task, source) =>
                    {
                        _ = task.Exception;
                        ((CancellationTokenSource)source!).Dispose();
                    },
                    driveCts,
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default);
            }
        }
    }

    /// <summary>
    /// Sums this leaf's checkpoint offsets over its WAL partitions, so that a
    /// starvation drive can report how far its replay advanced (issue #3479).
    /// </summary>
    /// <param name="partitionCount">The number of WAL partitions to sum over.</param>
    /// <param name="persistedOnly">
    /// <see langword="true"/> to sum only the persisted checkpoints;
    /// <see langword="false"/> to sum the current view, which also counts an
    /// advance recorded in memory and not yet flushed.
    /// </param>
    /// <remarks>
    /// Only the difference between two samples is meaningful. A single sum mixes
    /// independent offset spaces and the <c>-1</c> sentinel, but both cancel in a
    /// difference, and both the current and the persisted views only move forward
    /// during a drive.
    /// </remarks>
    private long SumCheckpointOffsets(int partitionCount, bool persistedOnly)
    {
        var sum = 0L;
        for (var partition = 0; partition < partitionCount; partition++)
        {
            sum += persistedOnly
                ? GetPersistedCheckpointForPartition(partition)
                : GetCurrentCheckpointForPartition(partition);
        }

        return sum;
    }

    /// <summary>
    /// The permit-guarded body of <see cref="DriveStarvedCheckpointAsync(StarvationDriveOrigin, ReplayReadCap)"/>,
    /// split out so the permit can be owned by the caller's frame (issue #3065).
    /// </summary>
    /// <remarks>
    /// This method deliberately does not acquire, release, or know about the
    /// replay permit. It may be abandoned mid-flight by its caller and continue
    /// running detached, so anything it owned would be unreleasable - which is
    /// exactly the defect the split exists to fix. Every await here takes the
    /// caller's budget token.
    /// </remarks>
    private async Task<LeafStarvationDriveOutcome> DriveStarvedCheckpointCoreAsync(
        int partitionCount,
        StarvationDriveOrigin origin,
        ReplayReadCap readCap,
        CancellationToken cancellationToken)
    {
        // Every slice read this drive's replay makes is bounded below the
        // response timeout (issue #6007). Set here, inside the drive's own async
        // flow, so it reaches the readers this replay builds and nothing else.
        DriveSliceReadDeadline.Value = ResolveDriveSliceReadDeadline();

        bool advanced;
        try
        {
            // Issue #5572: bank the leaf's own live writes first, so the replay
            // below starts past them instead of from -1.
            var liveAdvanced = await TryAdvanceLiveCheckpointAsync(withinDrive: true);
            advanced = await ReplayWalSinceCheckpointAsync(
                null, cancellationToken, driveKind: AwaitDiagnostics.Enabled ? DriveCensusKind(origin) : null, readCap: readCap) || liveAdvanced;
        }
        catch (LeafProjectionStaleException)
        {
            if (await TryRescueWarmStaleLeafAsync(partitionCount, cancellationToken))
                return LeafStarvationDriveOutcome.Lifted;
            throw;
        }
        catch (Exception interruption) when (IsBankableReplayInterruption(interruption))
        {
            await PublishPinsOfStoppedDriveAsync();
            throw;
        }

        // Issue #3476: make the replay's advance DURABLE before anything below
        // republishes the pin. The replay advances the checkpoint through
        // SetCheckpointOffsetAsync, which only records it in the pending map
        // and defers the persist behind the coalescing window - a window whose
        // clock restarts at every activation, so a drive over a few hundred
        // entries on a freshly reactivated dormant leaf routinely ends with its
        // whole advance still pending. ResolveDurablePinForPartition bounds the
        // published offset by the PERSISTED checkpoint, which is what keeps the
        // WAL GC from trimming past the offset the next replay starts from; but
        // it also means an unpersisted advance would republish the SAME pin,
        // and the drive - whose whole purpose is to move this consumer's floor
        // - would move nothing. Persisting here is what lets the flush below
        // carry the advance.
        //
        // This is the same flush the timer, the entry threshold, the
        // deactivation hook and BankCancelledWarmReplayProgressAsync already
        // run, over offsets the replay has already clamped behind every
        // unresolved deferred terminal and saga prepare, so it claims nothing a
        // later flush would not. It is clock-agnostic: it persists whatever
        // advance is pending regardless of the leaf's frontier clock, and is a
        // no-op when the replay recorded none.
        await ((ILeafProjection)this).FlushCheckpointAsync(cancellationToken);

        // Advancing the checkpoint is only HALF of what the pin needs. The pin
        // is min(checkpoint, coverage), so a checkpoint that advances over
        // coverage which does not move republishes the SAME offset and the leaf
        // keeps holding the tree's WAL floor exactly as before.
        //
        // This drives the shared recheck rather than one coverage remedy,
        // because the coverage can be deficient in two different ways and the
        // drive needs both (issue #3185):
        //
        //   ABSENT  (covered < 0) - the starved leaf. Its pin has no real
        //           offset at all, so it blocks on the cursor axis. The
        //           zero-coverage repair is the remedy, and it needs the replay
        //           above to be reachable: its predicate is "checkpointed
        //           WITHOUT coverage" and a starved leaf fails the first half
        //           until replay supplies a checkpoint.
        //
        //   STALE   (0 <= covered < checkpoint) - the dormant floor holder,
        //           which is the population this issue is about. Its pin IS
        //           usable, so every cursor-axis predicate correctly reports it
        //           unblocked and the zero-coverage repair correctly declines
        //           it - yet min(checkpoint, covered) == covered pins the
        //           tree-wide materialiser offset floor at a stale offset and
        //           the GC's trim scan stops on offset_floor while the durable
        //           checkpoint sits thousands of entries ahead. Restamping
        //           coverage from the checkpoint the leaf ALREADY has moves the
        //           floor in one step; nothing else on this path can.
        //
        // Calling MaybeRunPeriodicSnapshotRecheckAsync rather than re-deriving a
        // stale-coverage test here is deliberate, and is the same choice
        // OnCoverageLagTimerTickAsync made for the same reason (issue #3195):
        // that method holds all three coverage drivers - the #2220 deficit
        // escape, the #2692 zero-coverage repair (still run first, and still
        // short-circuiting the rest when it fires), and the per-partition
        // stale-coverage capture - each behind the no-loss preconditions that
        // already guard it. Re-deriving one of them here would repair a single
        // case, leave the others as unreachable from a drive as they are today,
        // and leave this path owning a second copy of the #1535 gate. Nothing
        // is relaxed and no new route to stamping coverage is added; a route
        // that already exists is simply made reachable on a leaf the collector
        // recycles before any timer of its own can tick.
        //
        // fromCheckpointPersist is false because this is not a checkpoint
        // persist. That skips the cadence gate - which a GC-driven leaf could
        // never satisfy anyway, since _checkpointPersistCountSinceRecheck
        // resets every activation and a drive persists about one checkpoint -
        // and, just as importantly, leaves the counter untouched, so
        // LeafSnapshotReClassifyEveryNCheckpoints keeps meaning exactly what it
        // is documented to mean.
        //
        // Both awaits take the budget token rather than inheriting a bound from
        // the caller's belt. A belt abandons the wait and leaves the work
        // running; the token is what can actually stop it, and the second await
        // needs its own because the first may consume most of the budget.
        await MaybeRunPeriodicSnapshotRecheckAsync(
            fromCheckpointPersist: false,
            cancellationToken);

        // Republish the durable pin (issue #3103). Everything above repairs the
        // leaf so that the pin it ALREADY reported becomes usable; neither arm
        // re-reports it. That is sufficient whenever the leaf has a route back
        // to a checkpoint, because the checkpoint flush publishes the new
        // frontier itself - but it is exactly what a leaf with an EMPTY WAL
        // does not have. Its replay advances nothing, so it never checkpoints,
        // so it never flushes, so the stale Zero block pin it seeded at birth
        // stands for ever even though the pin now resolves to a released
        // frontier. Publishing here closes that loop and is what makes the
        // repair self-healing rather than merely correct in principle: the GC
        // drives the leaf, the leaf republishes, and the tree unblocks on the
        // next pass without an operator, a restart, or a rebuild.
        //
        // Safe on every other path into this method. The flush reports exactly
        // what ResolveDurablePinForPartition resolves, which is the same value
        // any other report would publish, and the pin store merges by
        // monotonic max, so a republish can only ever hold a pin where it is
        // or move it forward.
        //
        // Issue #3453: the same holds for a never-written leaf (Clock == Zero),
        // which previously never reached this publish at all - the flush turned
        // every Zero-clock leaf away. The FlushCheckpointAsync above has already
        // persisted the replay's scanned-through advance over entries this leaf
        // skipped as another leaf's work, so the flush can now publish that
        // PERSISTED checkpoint as (Zero, X); a never-written leaf whose replay
        // recorded no advance and whose persisted checkpoint is still -1 has
        // nothing to release, and the flush stays a no-op for it.
        var releases = await FlushDurableMaterialiserFrontierAsync(cancellationToken);

        // Report the property the pin actually depends on, not a proxy for
        // it. `advanced` alone is the same class of mistake this issue is
        // about: it is an output correlated with a usable pin, and the
        // correlation breaks in both directions - a checkpoint can advance
        // and leave the partition uncovered, so the tree still cannot trim
        // and the sweep would nevertheless have recorded a success. Both
        // halves are asserted here, against the same predicate the WAL GC
        // cursor floor evaluates.
        //
        // The second arm is the #3103 release. A drive that frees a partition
        // whose WAL is empty has genuinely lifted a block, but it reaches that
        // outcome without replaying anything, so the replay-based predicate
        // above scores it NoAdvance and the sweep would report a repair it
        // actually performed as a failure. The #3453 never-written release is
        // counted on the same arm for the same reason: a leaf with no applied
        // data has no coverage to stamp, so the first arm cannot score it.
        return (advanced && !HasCheckpointedPartitionWithoutCoverage(partitionCount))
                || releases > 0
            ? LeafStarvationDriveOutcome.Lifted
            : LeafStarvationDriveOutcome.NoAdvance;
    }

    /// <summary>
    /// Publishes the durable pins of a drive that a slow or failing log read stopped (issue #6971). The
    /// replay has stored how far it got, but the checkpoint's own publish is left to the end of the drive,
    /// which this one does not reach: one partition that does not answer kept the leaf's pins on all the
    /// others, for as long as it did not answer. The pins name only what is stored. Without a token, as the
    /// drive's own may have ended; a failure must not hide what stopped the drive.
    /// </summary>
    private async Task PublishPinsOfStoppedDriveAsync()
    {
        try
        {
            await FlushDurableMaterialiserFrontierAsync(CancellationToken.None);
        }
        catch (Exception ex)
        {
            ResolveLogger()?.LogWarning(
                ex,
                "Leaf {LeafId} of tree {TreeId} stored the progress of a WAL GC drive that was stopped, but could not publish "
                + "its durable pins; the log stays held up to them until the next drive.",
                context.GrainId,
                state.State.TreeId);
        }
    }

    /// <summary>
    /// Records one <see cref="LatticeMetrics.WalReplayPermitQueueWait"/> sample
    /// for this activation's wait on the replay concurrency gate (issue #2873).
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>This fires on every replay admission</b> - the mass-reactivation path
    /// the replay gate exists to relieve - so it must allocate nothing per call,
    /// or the instrument degrades the very thing it measures in the one regime
    /// where that is least affordable.
    /// </para>
    /// <para>
    /// The constraint is on the tag <b>values</b>, not on how many tags there
    /// are. <c>Record</c>'s tag parameter is a <c>params ReadOnlySpan</c> that the
    /// compiler stack-allocates at every arity, so adding a fourth or fifth tag
    /// costs nothing by itself. What costs is a tag value built per call: a boxed
    /// value type (24 bytes), an interpolated or computed string (32), or a
    /// materialised array handed in place of the span (88). All three tags here
    /// are string-valued, and two of them are frozen statics - the outcome tag and
    /// the tenant tag, the latter served from
    /// <see cref="LatticeTenantLabel.ForTree(string)"/>'s cache. If a value-typed
    /// dimension is ever wanted here, hoist the pair into a static field so the
    /// box is created once rather than per admission.
    /// </para>
    /// <para>
    /// Pinned by
    /// <c>Recording_a_queue_wait_sample_allocates_nothing_per_call</c>, which
    /// measures bytes directly rather than trusting either rule above, and
    /// validates its own detector against two known-allocating shapes first. That
    /// test measures the emission <i>shape</i>, so it cannot see a boxed value
    /// added here;
    /// <c>No_queue_wait_tag_emitted_by_an_activation_carries_a_boxed_value</c>
    /// covers this call site from the other end by reading the tags a real
    /// activation emitted. Both are needed - a boxed tag added here was confirmed
    /// to leave the first green.
    /// </para>
    /// </remarks>
    /// <param name="queuedAt">The <see cref="Stopwatch.GetTimestamp"/> reading taken as the wait began.</param>
    /// <param name="outcome">Whether the wait ended in acquisition or cancellation.</param>
    /// <param name="excludeFromWaitMean">
    /// Whether the wait is recorded on the histogram but never folded into the
    /// wait-arm mean. True for a retained wait (issue #6006), which is the
    /// longest wait by construction, and for a Bulk wait (issue #6596), which
    /// yields to every Interactive one; feeding either back would raise the
    /// mean and refuse Interactive work over waits it never experiences.
    /// </param>
    private void RecordReplayPermitQueueWait(long queuedAt, KeyValuePair<string, object?> outcome, bool excludeFromWaitMean = false)
    {
        var elapsed = Stopwatch.GetElapsedTime(queuedAt);
        NoteReplayPermitQueueWaitByClass(elapsed, outcome.Equals(LatticeMetrics.PermitQueueWaitAcquired), excludeFromWaitMean);

        // Tagged from the values cached before the wait: this runs after the
        // permit is taken, when a state read on an invalidated activation would
        // throw and strand it (issue #5775).
        var treeId = _replayPermitTreeId;
        LatticeMetrics.WalReplayPermitQueueWait.Record(
            elapsed.TotalMilliseconds,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, _replayPermitMetricTreeId ?? string.Empty),
            outcome,
            LatticeTenantLabel.ForTree(treeId));
    }

    /// <summary>
    /// Records the end of one permit hold on the replay concurrency gate: a
    /// <see cref="LatticeMetrics.WalReplayPermitHold"/> sample for this tree and
    /// one increment of the process-wide
    /// <see cref="LatticeMetrics.WalReplayPermitsServed"/> (issue #3921).
    /// </summary>
    /// <remarks>
    /// <para>
    /// Called from the <c>finally</c> that owns the permit, <b>after</b> the
    /// permit has been returned or withheld, and it never throws. Recording
    /// before the release would put an observation between the permit and the
    /// only code that returns it, which is the permit-leak shape of issue #2256;
    /// and an exception escaping a <c>finally</c> would replace the replay's own
    /// fault with a diagnostic one.
    /// </para>
    /// <para>
    /// Allocation-free for the reason given on
    /// <see cref="RecordReplayPermitQueueWait"/>: every tag value is a string or
    /// a frozen static, and the tenant tag is served from
    /// <see cref="LatticeTenantLabel.ForTree(string)"/>'s cache.
    /// </para>
    /// </remarks>
    /// <param name="acquiredAt">The <see cref="Stopwatch.GetTimestamp"/> reading taken as the permit was acquired.</param>
    private void RecordReplayPermitHold(long acquiredAt)
        // Tagged from the values cached before the permit was taken, never from
        // state, which throws on an invalidated activation (issue #5775).
        => RecordReplayPermitHold(acquiredAt, _replayPermitMetricTreeId ?? string.Empty, _replayPermitTreeId);

    /// <summary>
    /// The emission shape of <see cref="RecordReplayPermitHold(long)"/>, static
    /// and internal so its per-call allocation can be measured directly.
    /// </summary>
    /// <param name="acquiredAt">The <see cref="Stopwatch.GetTimestamp"/> reading taken as the permit was acquired.</param>
    /// <param name="metricTreeId">The tree tag value.</param>
    /// <param name="treeId">The tree id the tenant tag is derived from.</param>
    internal static void RecordReplayPermitHold(long acquiredAt, string metricTreeId, string? treeId)
    {
        try
        {
            LatticeMetrics.WalReplayPermitHold.Record(
                Stopwatch.GetElapsedTime(acquiredAt).TotalMilliseconds,
                new KeyValuePair<string, object?>(LatticeMetrics.TagTree, metricTreeId),
                LatticeTenantLabel.ForTree(treeId));
            LatticeMetrics.WalReplayPermitsServed.Add(1, LatticeTenantLabel.Platform);
        }
        catch
        {
            // Intentionally swallowed - see the remarks above.
        }
    }

    /// <summary>
    /// How far this activation got through replay admission, so a cancellation
    /// can be attributed to the phase it actually landed in (issue #2770).
    /// </summary>
    internal enum ReplayAdmissionPhase
    {
        /// <summary>Admission has not been entered yet.</summary>
        NotStarted,

        /// <summary>
        /// Inside <c>GetOptionsAsync</c>, which on a miss is an
        /// <c>ILatticeRegistry</c> grain call. The replay permit has not been
        /// requested, so the gate is not contended on this activation's behalf.
        /// </summary>
        ResolvingOptions,

        /// <summary>Queued on the replay concurrency gate itself.</summary>
        QueuedForPermit,

        /// <summary>Holds a permit; any cancellation from here is mid-replay.</summary>
        HoldsPermit,

        /// <summary>
        /// Inside Step 0, the snapshot rehydrate, which runs before replay
        /// admission is entered at all (issue #2770).
        /// <para>
        /// Deliberately NOT folded into <see cref="ResolvingOptions"/> even
        /// though Step 0 resolves options itself on the
        /// <c>SnapshotLoadHintBytes &lt;= 0</c> arm. This value covers the
        /// whole of Step 0 - the lease's own options resolve and the snapshot
        /// read alike - and does not separate them; saying so is the point,
        /// because folding an arm into a neighbour on the grounds that it
        /// sometimes does the same work is precisely the error #2770 exists to
        /// correct.
        /// </para>
        /// </summary>
        RehydratingSnapshot,

        /// <summary>
        /// Refused admission to the permit queue before ever entering it
        /// (issue #3284). Terminal: the activation never contended for a permit
        /// and never held one.
        /// </summary>
        RefusedAdmission,

        /// <summary>
        /// A warm activation's sweep and first cut, taken before it queues for a permit
        /// (issue #6166): metadata round trips that read no slice and hold no permit.
        /// </summary>
        PreparingReplay,
    }

    /// <summary>
    /// This activation's replay-admission phase. Per-activation state on a
    /// single-threaded grain, so it needs no synchronisation.
    /// </summary>
    private ReplayAdmissionPhase _replayAdmissionPhase = ReplayAdmissionPhase.NotStarted;

    /// <summary>
    /// Test seam: the admission phase this activation's replay has reached.
    /// </summary>
    /// <remarks>
    /// Since issue #2871 the replay runs as a background task and the activation
    /// call returns immediately by design, so a fixture that needs to act at a
    /// specific admission phase can no longer infer "parked on the permit gate"
    /// from "the activation call has not completed yet" - that inference was only
    /// ever sound because the replay occupied the activation turn. It exposes the
    /// phase directly so such a fixture can wait for the state it actually means
    /// rather than for a proxy that no longer implies it.
    /// </remarks>
    internal ReplayAdmissionPhase ReplayAdmissionPhaseForTest => _replayAdmissionPhase;

    /// <summary>
    /// Activation hook. Arms the deferred WAL replay and returns <b>immediately</b>
    /// (issue #2871); it does not wait for the replay, and cannot fail because of
    /// one. The replay itself runs as
    /// <see cref="ExecuteActivationReplayAsync"/> behind the barrier that every
    /// data-path entry point awaits, so the projection is never read before it has
    /// been brought up to the WAL head, while metadata getters -
    /// <see cref="GetTreeIdAsync"/> above all - answer straight away.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Why the replay may not own this hook.</b> Replay runs behind a per-silo
    /// concurrency permit, so losing the race for one used to destroy the entire
    /// activation. A cancelled activation banks no snapshot, so its durable
    /// materialiser pin stays at Zero and blocks its tree's WAL cursor floor; the
    /// remedy for a blocked pin - the WAL GC reactivation sweep of issues #2768
    /// and #2870 - has to make a grain call into the very activation that cannot
    /// complete, so its <c>GetTreeIdAsync()</c> probe times out and the sweep
    /// records <c>undelivered</c> without healing anything. Acceptance run 12
    /// measured that closed loop exactly: reactivations attempted at their full
    /// structural ceiling, <c>undelivered/attempted</c> at 100%, <c>healed</c> and
    /// <c>reclaimed</c> both zero. No setting of the permit ceiling escapes it,
    /// because too many permits exhausts the heap and too few queues past the
    /// activation timeout, and both ends of the dial cancel activations.
    /// </para>
    /// <para>
    /// <b>The replay is STARTED here rather than lazily by the first data
    /// operation, and the difference is load-bearing.</b> The sweep's remedy works
    /// by causing the leaf to activate and repair itself; the probe is only the
    /// trigger. A lazy barrier would let the probe return instantly - flipping the
    /// sweep's <c>undelivered</c> arm to <c>completed</c> - while no repair ran
    /// and <c>healed</c> stayed at zero, so the metric would read fixed while
    /// nothing was reclaimed. That is the main case and not an edge case: a
    /// quiesced tree (issue #2692) is precisely one where the data operation that
    /// would trigger a lazy replay never arrives.
    /// </para>
    /// <para>
    /// This hook awaits only the pure registry read that establishes metric
    /// provenance, not the replay permit or replay work. A provenance-read
    /// failure fails activation; a replay failure is reported on
    /// <see cref="LatticeMetrics.LeafReplayBarrierOutcomes"/> and re-thrown to
    /// whichever request awaits the barrier.
    /// </para>
    /// </remarks>
    async Task IGrainBase.OnActivateAsync(CancellationToken cancellationToken)
    {
        AwaitDiagnostics.Elapsed("leaf.activation.pre", "leaf.activation.pre.us", _constructedAt, "leaf.activation.pre.over-1s");
        _reclaimRetired = state.State.ReclaimRetired ? 1 : 0;
        _clockInRow = state.State.Clock;

        // A leaf a maintenance walk quarantined as rowless that now activates with
        // its row (restored from a backup, say) is released at once (issue #6875).
        // One volatile read when nothing is quarantined.
        if (RowlessLeafQuarantine.AnyQuarantined && state.RecordExists)
            RowlessLeafQuarantine.Resolve(context.ActivationServices).ReleaseLeaf(context.GrainId);

        if (state.State.TreeId is { } metricPhysicalTreeId)
            _metricTreeId = await optionsResolver.ResolveMetricTreeIdAsync(metricPhysicalTreeId);
        // Publish this activation's same-silo revision cookie HERE, before the
        // replay is even armed, and note that the replay still bumps it again at
        // step 1.4 once the projection is rebuilt. Both are needed, for different
        // readers.
        //
        // Publishing here restores what step 1.4 alone used to guarantee and no
        // longer can: that a leaf which is activated has a registry entry. The
        // entry's PRESENCE is what lets LeafCacheGrain.RefreshAsync take its
        // revision branch at all; with no entry it falls through to the TTL gate,
        // which can return early and keep serving a snapshot taken before this
        // activation - silent read loss for every row the leaf gained while cold.
        // Since #2871 the replay is a background task, so between activation and
        // its step 1.4 there is a window in which the leaf answers calls with no
        // entry published. That window is reachable by any caller: the WAL GC
        // touch, a sibling walk, any metadata getter. Tying the entry to the
        // activation - which is what the step 1.4 comment says it is doing - now
        // requires publishing from the activation.
        //
        // The second bump at step 1.4 is what keeps a reader that SAMPLED the
        // cookie mid-replay correct. Neither ILeafProjection.Apply nor the
        // rehydrate bumps, so without it the projection would change under a
        // sampled cookie and a paged scan comparing the cookie for equality would
        // read "nothing advanced" across a replay that rebuilt the leaf.
        //
        // Safe only because activations are seeded from disjoint cookie ranges
        // (see BumpLocalRevision): two bumps in one activation stay inside this
        // activation's range and cannot collide with any value another activation
        // published.
        BumpLocalRevision();

        // Orleans stops waiting for this hook when its time is up, and calls no OnDeactivateAsync
        // for an activation that never became valid. Nobody would take its revision out again, and
        // a cache here would never ask the leaf that has opened elsewhere since. Orleans disposes
        // the token's source once the activation is valid.
        cancellationToken.UnsafeRegister(static leaf => ((BPlusLeafGrain)leaf!).RemoveLeafRevision(), this);

        // Always empty in a silo; a directly constructed grain may have been filled already.
        _cacheAnchored = Cache.Count > 0;

        OweDigestAfterRebuild();

        // Deliberately NOT passing the activation's own cancellation token down.
        // Orleans may dispose that token once the activation completes - which is
        // after provenance setup - whereas replay outlives this call and is bounded
        // instead by the per-activation source cancelled in the deactivation hook.
        EnsureReplayStarted();

        // Issue #5847: a division this leaf had not finished, or had not seen
        // linked, is requested of the shard root by the leaf's watchdog rather
        // than waiting for a write to re-surface it.
        RequestDivisionOnActivation();
    }

    /// <summary>
    /// The WAL replay that used to be the body of the activation hook. Runs the
    /// WAL materialiser to bring the in-memory projection (the per-activation
    /// runtime entry cache plus the per-leaf saga pending-tx map) up to the WAL
    /// head, then publishes the leaf's projection cursor so the per-shard WAL GC
    /// observes the leaf eagerly. No-op when the leaf has not been seeded with a
    /// tree id.
    /// </summary>
    private async Task ExecuteActivationReplayAsync(CancellationToken cancellationToken)
    {
        // Sampled BEFORE the first await and used for the Step 1.5b guard far
        // below, INSTEAD of re-reading state.State.TreeId there.
        //
        // This is not a micro-optimisation; it is what stops issue #2871 from
        // deadlocking the silo. Step 1.5b's guard is documented as making its
        // GetOptionsAsync() provably a cache hit, on the grounds that a non-empty
        // TreeId means AcquireReplayPermitAsync already warmed the cache. That
        // held only because the replay owned the activation turn, so nothing
        // could seed the tree id underneath it. Now that the replay runs
        // concurrently with requests, SetTreeIdAsync (or InitializeSiblingAsync)
        // can land on a leaf that started unseeded, and a live re-read would then
        // see a non-empty id whose options were never warmed - turning that await
        // into a live ILatticeRegistry RPC and re-entering the two-hop cycle
        // documented at LatticeRegistryGrain.cs:286, which wedges the silo on
        // first use of ANY tree. The captured value keeps the guard answering the
        // question it was written to answer: did THIS replay warm the cache.
        var replaySeededAtEntry = !string.IsNullOrEmpty(state.State.TreeId);

        // Issue #6226: settle whether this leaf's physical tree was discarded
        // before anything below can persist a checkpoint and re-publish its
        // cursors or pins. Once per activation; fails open to live.
        await ProbeDiscardedTreeOnActivationAsync();

        // Step 0 - try to rehydrate the in-memory entry cache from a
        // persisted leaf snapshot. The snapshot is the safety net for
        // WAL retention fall-off: if a previous maintenance tick wrote
        // a snapshot whose offset exceeds this leaf's persisted
        // ProjectionCheckpointOffset, we hydrate the cache from the
        // snapshot and let the tail replay below cover only the
        // (snapshot, head] suffix. When no snapshot is present (or it
        // is older than the persisted checkpoint), this step is a
        // no-op and the existing WAL-tail-replay path runs unchanged.
        //
        // Executed inside the try below; see the declaration of
        // replayCheckpointOverride for why it moved (issue #2770).

        // Step 0.5 - cache/checkpoint coherence reset. The entry
        // cache is per-activation only; it is rebuilt
        // from the WAL on every activation and never persisted. The
        // persisted ProjectionCheckpointOffset, in contrast, survives
        // across activations. When the leaf reactivates after a silo
        // restart (or any cold start) without a snapshot, the cache
        // starts empty but the persisted checkpoint still claims that
        // every offset through N has been applied. Replaying only
        // (N, head] would silently drop offsets 0..N from the rebuilt
        // cache. Compute a local replay-start sentinel (-1) so the WAL
        // replay below covers the entire readable window. We pass this
        // as an override rather than mutating the persisted slot, so
        // every external observer of the checkpoint (digest, snapshot
        // capture guard, materialiser-lag math, fall-off-log detector)
        // continues to see the pre-activation value until the replay's
        // own SetCheckpointOffsetAsync advances it through the normal
        // flush path. The reset is gated on (a) the snapshot rehydrate
        // not having populated the cache (it already advanced the
        // checkpoint to the snapshot offset and that anchor is
        // honoured), and (b) the cache being empty - if some upstream
        // seam (e.g. a future hot-restart path, a sibling-at-birth
        // attach, or a test seeding the cache for unit-test purposes)
        // has already populated the cache, the checkpoint is by
        // definition coherent with it and must not be overridden.
        //
        // (c) A snapshot that failed to load does not reach the reset at all
        // (issue #4450). The reset rebuilds an EMPTY cache, so the first offset
        // it needs is 0 on every partition, and under coverage-gated trim the
        // prefix below the tail may survive only in the snapshot that failed -
        // while the leaf's durable pin, resolved against that snapshot's
        // coverage and unlowerable, keeps the WAL GC entitled to trim for the
        // whole rebuild. LeafReplayStartPolicy fails the replay closed instead;
        // the cold-path fall-off guard below cannot decide this, because its
        // tail > persisted + 1 boundary assumes a cache that already holds
        // [0, persisted].
        //
        // Also executed inside the try below (issue #2770).

        // Step 1 - drive the dormant ILeafProjection.Apply seam over
        // the WAL slice between the persisted checkpoint and the
        // current head. Failures propagate: a leaf that comes online
        // with a stale projection silently violates the saga
        // reader-isolation contract, and the host's grain activation
        // pipeline will retry the activation rather than serve reads
        // from a half-applied state.
        //
        // The replay runs under a per-silo concurrency permit (issue
        // #1030): under a burst that reactivates or splits many leaves
        // at once, an unbounded fan-out of WAL replays saturates every
        // silo thread and starves the foreground request path. The
        // permit caps how many leaf replays run concurrently so a
        // reactivation storm degrades into a bounded queue. A no-op
        // activation (no tree id) takes no permit.
        // Step 0 and Step 0.5 are declared here and executed INSIDE the try
        // below (issue #2770). They used to run ahead of it, so a cancellation
        // delivered during the snapshot rehydrate escaped the observation block
        // entirely and incremented no counter under any reason. That is the
        // same blindness the #2280 comment further down describes for the
        // permit queue, and it is worse: an arm that is missing from the total
        // cannot even be found by noticing the total is too large.
        //
        // The cold/warm discriminator starts at the COLD sentinel rather than
        // null. A cancellation before Step 0.5 has established an anchor is by
        // definition an activation with no anchor, so reporting it as warm -
        // which a null default would - would be false.
        long? replayCheckpointOverride = -1L;

        bool advanced;
        SemaphoreSlim? replayPermit = null;
        long replayPermitAcquiredAt = 0;
        long replayServiceHold = -1;
        var replayPermitCensusSlot = NoReplayPermitScope;

        // Memory-adaptive backpressure state for this activation (issue #2781).
        // Both are read only in the finally, and both default to the inert value
        // so that every path which does not explicitly set them - including one
        // that never reaches the replay at all - leaves the gate exactly as it
        // found it.
        bool withholdReplayPermitOnPressure = false;
        bool replayCompletedCleanly = false;

        // Declared here rather than at its assignment inside the try because
        // the resident-footprint registration at step 1.35 (issue #2767) reads
        // it after the guarded region has closed, and issue #2280 moved the
        // rehydrate inside that region. It shares the COLD-by-default reasoning
        // of replayCheckpointOverride above: an activation that fails before
        // step 0 completes has, by definition, not rehydrated from a snapshot.
        bool rehydratedFromSnapshot = false;

        // The acquisition sits INSIDE the try, whose finally is the only thing
        // that returns the permit (issue #2256). The observation block below
        // used to run outside it, so a throw from the metric add, the
        // tenant-label lookup, the totals sample, the logger resolution, the
        // IsEnabled probe or the templated call itself lost the permit for the
        // lifetime of the process: the gate is sized once by
        // ResolveReplayConcurrencyGate and is never re-created or topped up. It
        // defaults to the lesser of Environment.ProcessorCount and the enforced
        // container CPU grant (issue #2816), so on a 2-vCPU host two such throws
        // - ever - stop the silo activating
        // leaves entirely, and the symptom is a silent wait on WaitAsync rather
        // than an error. A throwing logging sink is transient and
        // environmental, which is exactly the fault a unit test never sees.
        //
        // The acquisition moved inside the try for issue #2280 and this
        // STRENGTHENS the #2256 invariant rather than relaxing it: there is now
        // no window at all between acquiring the permit and the region that
        // releases it, where before there was a one-statement gap. It is done
        // so a cancellation delivered while QUEUED ON the permit is observed.
        // That window is not incidental - its width is set by the very
        // saturation issue #2280 is about, so under the conditions of interest
        // it is plausibly the DOMINANT one, and leaving it uncounted would
        // reproduce in the instrument the same blindness it was built to end.
        try
        {
            // Step -1: refuse here, before the rehydrate, an activation that the
            // permit acquisition below would refuse anyway (issue #5877).
            ThrowIfReplayAdmissionRefusedBeforeRehydrate();

            // Step 0 (see above).
            _replayAdmissionPhase = ReplayAdmissionPhase.RehydratingSnapshot;
            BeginOpeningReport();
            using (AwaitDiagnostics.Begin("leaf.replay.rehydrate", context.GrainId))
            {
                do
                {
                    rehydratedFromSnapshot = await TryRehydrateFromSnapshotAsync(cancellationToken);
                }
                while (_loadedSnapshotOvertaken);
            }

            if (rehydratedFromSnapshot)
                await DoubtWitnessesOfOlderSiloAsync();

            // Step 0.5 (see above). A snapshot that failed to load is not the
            // absence of one (issue #4450): the replay fails closed, leaving the
            // persisted checkpoint and the cache untouched so the re-armed retry
            // sees exactly what this one saw. A cancelled load is the replay
            // going away, and leaves as a cancellation.
            //
            // A non-empty cache is an anchor only when it is not the partial
            // remains of a cold rebuild that faulted part-way (issue #4467): that
            // cache holds what the rebuild had re-read, not every row through the
            // persisted checkpoint, so the retry must stay cold.
            var replayStart = LeafReplayStartPolicy.Decide(
                rehydratedFromSnapshot, Cache.Count == 0 || _coldRebuildPending || !_cacheAnchored, _snapshotLoadFailedThisAttempt);
            if (replayStart == LeafReplayStartPolicy.Start.FailClosed)
            {
                cancellationToken.ThrowIfCancellationRequested();
                throw new LeafSnapshotUnavailableException(
                    state.State.TreeId ?? string.Empty, _snapshotLoadFaultThisAttempt);
            }

            replayCheckpointOverride = replayStart == LeafReplayStartPolicy.Start.Cold ? -1L : null;

            if (rehydratedFromSnapshot)
            {
                NoteSnapshotInOpeningReport();
                // The rehydrate replaced the cache, so whatever an earlier cold
                // attempt re-read is gone and its progress claims nothing.
                _coldRebuildPending = false;
                _coldRebuildEntryCheckpoints = null;
                _coldReplayFrontierByPartition = null;
                _cacheRebuiltFromWalStartThisActivation = false;

                // The snapshot names the batches of the birth that are still open.
                state.State.BatchesOpenAtBirth = null;
                state.State.SettledAtBirth = null;
            }
            else
            {
                AdoptBatchesOpenAtBirth();
            }

            // The cache is anchored unless this replay is a cold rebuild, which
            // anchors it only on converging (issue #4451). A retry of a faulted
            // rebuild keeps the checkpoints the FIRST attempt started over: its
            // partial cache was re-read from the WAL start against those.
            if (replayStart == LeafReplayStartPolicy.Start.Cold && !_coldRebuildPending)
                _coldRebuildEntryCheckpoints = SnapshotPersistedCheckpoints();
            _coldRebuildPending = replayStart == LeafReplayStartPolicy.Start.Cold;
            _cacheUnanchored = _coldRebuildPending;
            _cacheAnchored = !_coldRebuildPending;

            // Issue #6166: a warm activation takes its sweep and first cut before it queues,
            // so its permit covers only reads. See PrepareWarmActivationReplayAsync.
            PreparedActivationReplay? preparedReplay = null;
            if (replayCheckpointOverride is null)
            {
                using (AwaitDiagnostics.Begin("leaf.replay.prepare", context.GrainId))
                {
                    preparedReplay = await PrepareWarmActivationReplayAsync(cancellationToken);
                }
            }

            using (AwaitDiagnostics.Begin("leaf.replay.permit", context.GrainId))
            {
                replayPermit = await AcquireReplayPermitAsync(rehydratedFromSnapshot, cancellationToken);
            }

            if (replayPermit is not null)
            {
                replayPermitCensusSlot = EnterReplayPermitScope(replayPermit);
                // Hold-time start (issue #3921). Taken first, before any
                // observation below, so the hold measures the replay and not
                // the bookkeeping around it.
                replayPermitAcquiredAt = Stopwatch.GetTimestamp();
                replayServiceHold = BeginReplayServiceRateHold();
                // The cold/warm discriminator is precisely the replay-start
                // override computed at step 0.5: a -1 sentinel means neither the
                // snapshot rehydrate nor a pre-populated cache supplied an anchor,
                // so this activation replays the whole readable WAL window (cold);
                // a null override means the activation resumed above an anchor and
                // replays only the tail (warm). Nothing else needs to be computed
                // or plumbed - the value is already in scope, which is why the
                // discriminator belongs on the existing counter rather than on a
                // second one (issue #2148).
                //
                // This is pure observation and does not need to hold a permit; it
                // sits inside the guarded region because being inside it is what
                // makes the release unconditional, not because it needs the gate.
                var cold = replayCheckpointOverride == -1L;
                _activationWasCold = cold;
                var replayTreeId = state.State.TreeId!;
                LatticeMetrics.LeafActivationReplays.Add(
                    1,
                    new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                    cold ? LatticeMetrics.ActivationTemperatureCold : LatticeMetrics.ActivationTemperatureWarm,
                    LatticeTenantLabel.ForTree(replayTreeId));

                // ... and sample the same two totals into the log, because a
                // counter is only readable where something is scraping the
                // process, and the deployed host exposes no metrics endpoint
                // (issue #2148). Observe unconditionally - before any logger or
                // level check - so the totals account for every permitted replay
                // whether or not a line is emitted for it.
                var temperatureSample = ObserveLeafActivationReplay(
                    replayTreeId, cold, this.GetGrainId(), Stopwatch.GetTimestamp());
                if (temperatureSample is { } totals)
                {
                    // Gate on IsEnabled as the over-budget warning does: the
                    // templated call would otherwise allocate a params object[]
                    // and box both totals even when the line is filtered out.
                    var temperatureLogger = ResolveLogger();
                    if (temperatureLogger is not null && temperatureLogger.IsEnabled(LogLevel.Information))
                    {
                        temperatureLogger.LogInformation(
                            "Leaf activation replays for tree '{TreeId}' since this silo started: {ColdReplays} cold "
                            + "(no snapshot rehydrate and an empty entry cache, so the whole readable WAL window is "
                            + "replayed) across {DistinctColdQualifier}{DistinctColdLeaves} distinct leaves, and "
                            + "{WarmReplays} warm (resumed above a snapshot or cache anchor). These are "
                            + "CUMULATIVE process-wide totals, not a count since the previous line: the line is "
                            + "rate-limited to one per tree per {IntervalSeconds}s, so any single line yields the "
                            + "cold:warm ratio and any two yield the rate between them. Activations of a leaf with no "
                            + "tree id bound take no replay permit and are counted on neither arm. Compare the cold "
                            + "total against the distinct count to read the arm's SHAPE: roughly equal means a "
                            + "one-time first-activation cost spread broadly, whereas a cold total far above the "
                            + "distinct count means the same few leaves are going cold repeatedly, which is a "
                            + "snapshot or rehydrate defect rather than an expected cost. Informational: a "
                            + "cold replay is correct, just more expensive than a warm one.",
                            replayTreeId,
                            totals.Cold,
                            // "at least" is load-bearing: past the cap the
                            // distinct count is a floor, and a reader who took
                            // it as exact would compute a cold:distinct ratio
                            // that is too high and read a broad arm as a loop.
                            totals.DistinctColdLeavesSaturated ? "at least " : string.Empty,
                            totals.DistinctColdLeaves,
                            totals.Warm,
                            (long)ActivationTemperatureLogInterval.TotalSeconds);
                    }
                }
            }

            using (AwaitDiagnostics.Begin(
                "leaf.replay.wal",
                context.GrainId,
                AwaitDiagnostics.Enabled ? (replayCheckpointOverride == -1L ? "cold" : "warm") : null))
            {
                advanced = await ReplayWalSinceCheckpointAsync(replayCheckpointOverride, cancellationToken, atActivation: true, prepared: preparedReplay);
                if (advanced && replayCheckpointOverride is null && _replayEntriesAppliedThisActivation == 0)
                    _activationBankDeferredFrom = Stopwatch.GetTimestamp();
            }

            // The replay read the whole window to head, so a cold rebuild has
            // converged: the cache now holds every row through the checkpoint,
            // and the checkpoint is an honest coverage claim again (issues
            // #4451, #4467).
            _coldRebuildPending = false;
            _coldRebuildEntryCheckpoints = null;
            _cacheUnanchored = false;
            _cacheAnchored = true;
            SetAsideRowsPastTheEnd();

            // The reset half of the cold-replay-loop streak (issue #2280). This
            // site is the exact complement of the catch below: the guarded
            // replay region completed, so this leaf is out of the loop and its
            // run of consecutive cancellations ends here.
            //
            // Unconditional, including on the warm arm and on a leaf with no
            // tree id. Any successful activation is an intervening success, and
            // a leaf that never recorded a streak removes nothing.
            ForgetColdReplayCancellations(this.GetGrainId());

            // Recovery evidence for the replay gate (issue #2781). Set last, so
            // it can only be true when the whole guarded region completed - a
            // partial replay is not evidence the heap has room again.
            replayCompletedCleanly = true;
            LogOpening(cold: replayCheckpointOverride == -1L);
        }
        catch (Exception ex) when (ex is not PositionBeyondTheLogException)
        {
            // Memory-adaptive backpressure (issue #2781). Decided here, applied
            // in the finally.
            //
            // Guarded on `replayPermit is not null` because a permit that was
            // never acquired cannot be withheld, and incrementing the withheld
            // count without a matching unreleased permit would overstate the
            // reduction - and, on recovery, return a permit the gate never lost,
            // which SemaphoreSlim would raise as SemaphoreFullException.
            if (replayPermit is not null && IsReadMemoryPressure(ex))
                withholdReplayPermitOnPressure = TryWithholdReplayPermitOnPressure(
                    LatticeMetrics.PermitAdaptationTriggerFault);

            // Activation-failure observation (issue #2280). OBSERVE AND
            // RETHROW - never swallow. "Failures propagate" above is
            // load-bearing: an activation that ate its cancellation would come
            // online over a half-applied projection, which is exactly the
            // #1535 no-loss violation the snapshot coverage gate exists to
            // prevent. This catch adds a counter and changes nothing else.
            //
            // This site exists because the deactivation-time observation is
            // STRUCTURALLY BLIND to the population #2280 is about. Orleans
            // does not run OnDeactivateAsync when OnActivateAsync throws
            // (measured on 10.2.2 with a positive control), and a cancelled
            // cold replay throws OperationCanceledException out of activation
            // via ThrowIfCancellationRequested below. Without this counter a
            // cancelled cold replay would read as zero at every rate of
            // occurrence, including the highest.
            //
            // A cancellation delivered while still QUEUED ON the replay permit
            // is now counted too, under its own reason value rather than folded
            // in with a cancellation that had actually begun replaying. The two
            // are different events - one lost work in progress, the other never
            // started - and blurring them would leave the instrument unable to
            // answer the question it exists for. The queue window matters
            // because its width is set by the saturation issue #2280 is about,
            // so under the conditions of interest it is plausibly the larger of
            // the two.
            if (state.State.TreeId is { Length: > 0 } failedTreeId)
            {
                // replayPermit is still null exactly when the acquisition
                // itself did not return - and a null permit cannot mean "no
                // tree id" here, because that case is excluded by the guard
                // above.
                var reason = ex is LatticeSaturatedException
                        && _replayAdmissionPhase == ReplayAdmissionPhase.RefusedAdmission
                    ? LatticeMetrics.ActivationFailureRefusedReplayAdmission
                    : ex is ReplaySliceReadDeadlineExceededException
                    ? LatticeMetrics.ActivationFailureSliceReadDeadline
                    : ex is not OperationCanceledException
                    ? LatticeMetrics.ActivationFailureFaulted
                    : _replayAdmissionPhase switch
                    {
                        // Issue #2770. The phase is recorded as each await is
                        // entered, so these are the arm the cancellation
                        // actually landed in rather than an inference from
                        // `replayPermit is null` - which was true for the
                        // options resolve and the permit queue alike, and so
                        // reported a registry stall as replay-gate saturation.
                        ReplayAdmissionPhase.ResolvingOptions =>
                            LatticeMetrics.ActivationFailureCanceledResolvingOptions,
                        ReplayAdmissionPhase.RehydratingSnapshot =>
                            LatticeMetrics.ActivationFailureCanceledRehydratingSnapshot,
                        ReplayAdmissionPhase.QueuedForPermit =>
                            LatticeMetrics.ActivationFailureCanceledAwaitingPermit,
                        _ => LatticeMetrics.ActivationFailureCanceled,
                    };

                LatticeMetrics.LeafActivationFailures.Add(
                    1,
                    new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                    replayCheckpointOverride == -1L ? LatticeMetrics.ActivationTemperatureCold : LatticeMetrics.ActivationTemperatureWarm,
                    reason,
                    LatticeTenantLabel.ForTree(failedTreeId));

                // Distance travelled (issue #2411). The counter above is an
                // EVENT COUNT and carries no magnitude, and until this line
                // existed the failure path reported no progress at all - so how
                // far a cancelled cold replay actually got was observable
                // nowhere.
                //
                // _replayEntriesAppliedThisActivation is already accumulated
                // across every partition this activation replayed, and is
                // already emitted - but only by
                // RecordDeactivationCheckpointDelta, which runs from
                // OnDeactivateAsync. Orleans does not run OnDeactivateAsync
                // when OnActivateAsync throws, and a cancelled replay leaves
                // activation by throwing, so the one quantity #2411 needs was
                // maintained correctly and emitted exclusively on the one path
                // that never runs when it matters. This site is the exact
                // complement, as the failure counter above is for the
                // deactivation histogram.
                //
                // Wrapped, for the same reason the escalation below is: an
                // observation must never replace the fault it observes. A
                // throwing logging sink here would otherwise escape this catch
                // in place of the OperationCanceledException and rewrite a
                // cancelled activation as a faulted one upstream.
                try
                {
                    ReportReplayProgressAtActivationFailure(
                        failedTreeId,
                        this.GetGrainId(),
                        cold: replayCheckpointOverride == -1L,
                        phase: _replayAdmissionPhase,
                        reason: reason.Value as string);
                }
                catch
                {
                    // Intentionally swallowed. Losing the measurement is a
                    // bounded loss; losing the exception is not.
                }

                // Loop detection and escalation (issue #2280, direction 4).
                //
                // The counter above is an AGGREGATE. It cannot distinguish one
                // leaf cancelled five times from five leaves cancelled once,
                // and those are a defect and a cost respectively - the first is
                // a leaf whose cancellation reproduces exactly the condition
                // that caused it, which is the self-reinforcing loop this issue
                // is about. Only a per-leaf run of CONSECUTIVE cancellations
                // separates them, so that is what is tracked here.
                //
                // Restricted to the COLD arm on purpose: a warm activation
                // resumed above a snapshot or cache anchor, so its cancellation
                // does not reproduce coldness and is not this pathology.
                if (replayCheckpointOverride == -1L && ex is OperationCanceledException)
                {
                    // The whole escalation is observation, and an observation
                    // must NEVER replace the fault it observes. Without this
                    // guard a throwing logging sink - transient, environmental,
                    // and the exact fault the #2256 permit leak was caused by -
                    // would escape this catch in place of the
                    // OperationCanceledException, rewriting a cancelled
                    // activation as a faulted one upstream and destroying the
                    // very signal this change exists to create.
                    try
                    {
                        EscalateColdReplayCancellation(
                            failedTreeId,
                            this.GetGrainId(),
                            phase: _replayAdmissionPhase,
                            Stopwatch.GetTimestamp());
                    }
                    catch
                    {
                        // Intentionally swallowed. See above: losing the
                        // diagnostic is a bounded loss, losing the exception is
                        // not.
                    }
                }
            }

            throw;
        }
        finally
        {
            if (replayPermit is not null)
            {
                // Memory-adaptive backpressure (issues #2781 and #2862).
                //
                // Withholding is expressed here, at the single release site,
                // rather than as a resize: the gate is sized once and never
                // re-created, so the only lever available is whether this permit
                // goes back. Declining to return one is a strictly subtractive
                // act, which is what makes it incapable of exceeding the
                // operator's ceiling for any input - see _withheldReplayPermits.
                //
                // TWO TRIGGERS, and the second is the one that fires (#2862).
                //
                // The reactive trigger is the catch above: a replay that escaped
                // its guarded region with an IsReadMemoryPressure fault. It is
                // deliberately narrower than "the replay failed" - a cancelled or
                // faulted replay is not evidence the heap is short - and it is
                // kept because a fault that does escape is real evidence.
                //
                // But it cannot be the ONLY trigger, and acceptance run 10 proved
                // that by measurement: 625 OutOfMemoryExceptions, 129 fatal
                // escalations, two process restarts, and this counter's withheld
                // arm at a zero-primed, measured ZERO. The replay's own
                // slice-narrowing retry (issue #2742) catches IsReadMemoryPressure
                // inside the partition loop and retries at a quarter width, so a
                // recovered read leaves the region CLEAN; and the snapshot
                // rehydrate faults before a permit is held at all, which the
                // `replayPermit is not null` guard correctly excludes. The gate
                // therefore saw healthy replays throughout, and its recovery arm
                // stood ready to hand permits BACK into an exhausted heap.
                //
                // The proactive trigger below closes that. It reads occupancy
                // against GC.TotalAvailableMemoryBytes - the figure the runtime
                // actually throws against - on a path every replay reaches
                // whether it faults, recovers, or succeeds, so the reduction
                // happens while there is still heap left to reduce into.
                //
                // The replay is awaited inline and every nested call re-takes the
                // permit in its own finally, so this frame normally holds it here.
                // The lease rides the async flow rather than this frame, so the
                // release still follows the lease, as the starvation drive's does:
                // a permit out on a nested call is released by that call's resume,
                // and a memory withhold already counted against it is undone so the
                // ledger matches the permit that resume returns.
                //
                // The tags come from the values cached before the queue wait, not
                // from state: the activation may have been invalidated during the
                // replay, and a state read here would throw before the release and
                // strand the permit for the life of the process (issue #5775).
                var metricTreeId = _replayPermitMetricTreeId ?? string.Empty;
                if (ExitReplayPermitScope(replayPermitCensusSlot))
                {
                    FinishReplayPermit(
                        replayPermit, withholdReplayPermitOnPressure, replayCompletedCleanly,
                        replayPermitAcquiredAt, metricTreeId, _replayPermitTreeId, replayServiceHold);
                }
                else
                {
                    CompleteReplayServiceRateHold(replayServiceHold);
                    if (withholdReplayPermitOnPressure)
                        TryRestoreWithheldReplayPermit();
                    RecordReplayPermitHold(replayPermitAcquiredAt, metricTreeId, _replayPermitTreeId);
                }

                if (AwaitDiagnostics.Enabled)
                {
                    CensusPermitHold(replayCheckpointOverride == -1L ? "activation.cold" : "activation.warm", replayPermitAcquiredAt);
                }
            }

            // Withdrawn only after the permit is back (#5999): the withdrawal makes
            // grain calls, and nothing it does may stand between the replay and
            // the release. It is advisory, so a fault is swallowed; an undelivered
            // withdrawal lapses with its lease.
            if (_declaredReplayDemandPartitions > 0)
            {
                try
                {
                    await ClearDeclaredReplayDemandAsync();
                }
                catch
                {
                    // Advisory; see above.
                }
            }
        }

        // Step 1.35 - account this activation's resident footprint against the
        // per-silo working set, shedding older leaves if it puts the silo over
        // budget (issue #2767).
        //
        // Placed here, after the replay region and before anything that can
        // return early, because this is the first point at which the activation
        // is both online and done growing: the snapshot frame is attached, the
        // replay has applied, and every remaining step is bookkeeping. Every
        // path out of this method from here on is a success path, so a
        // registration taken here is matched one-for-one by the release in
        // OnDeactivateAsync.
        //
        // Registering BOTH classes is deliberate and is what makes the ordering
        // rule mean anything. A cold activation holds decoded rows and no frame;
        // a warm one holds a frame it may never read. Counting only the second
        // would leave the first unbounded while reporting the silo as within
        // budget, and would make the banked-before-unbanked preference vacuous
        // by construction, since every registration would then be banked.
        // A replay that was retained registered while parked (issue #6006);
        // re-registering at the grown footprint replaces that entry.
        ReleaseResidentFootprint();
        RegisterResidentFootprint(rehydratedFromSnapshot);

        // Step 1.4 - publish this activation's same-silo revision cookie
        // now that the in-memory projection has been rebuilt (issue #2151).
        //
        // The cookie is the mechanism LeafCacheGrain.RefreshAsync uses to
        // decide whether its snapshot is stale, and it is bumped from every
        // state-advancing FOREGROUND site on the leaf. The snapshot
        // rehydrate and WAL replay above are not foreground sites: neither
        // ILeafProjection.Apply nor TryRehydrateFromSnapshotAsync bumps, so
        // before this call a leaf that came back from a projection rebuild
        // (which deactivates, so the next activation replays) had NO
        // registry entry at all. The cache's guard requires an entry to
        // take the revision branch, so a cache still holding a cookie from
        // the previous activation fell through to the TTL gate instead and
        // kept serving its existing snapshot until the TTL elapsed. The
        // removal-on-deactivate comment claims that fall-through reaches
        // "the cross-grain refresh path"; without this publish it reaches a
        // gate that can return early.
        //
        // Publishing unconditionally - rather than only when the replay
        // advanced - keeps the rule simple and the entry's presence tied to
        // the activation rather than to what the WAL happened to contain: a
        // cache cannot tell the two apart, and a leaf whose replay applied
        // nothing may still hold state a cache has drifted from. The cost is
        // one registry entry per live leaf, which is the bound the
        // removal-on-deactivate already maintains.
        //
        // This is only safe because activations are seeded from disjoint
        // cookie ranges (see BumpLocalRevision). Publishing here while
        // activations still restarted from zero would ARM the ABA
        // collision, by making the entry present with a value a previous
        // activation had already published.
        BumpLocalRevision();

        // Step 1.5 - if the fall-off-log detector raised the
        // SnapshotPending advisory while classifying the replay path,
        // proactively capture the leaf's projection into the dedicated
        // snapshot grain now. Doing this once per (advisory-firing)
        // activation amortises capture cost over the whole activation
        // cycle and ensures that an active leaf whose checkpoint sits
        // close to the WAL tail is durably snapshotted before any
        // subsequent WAL trim can fall through the gap. Capture errors
        // are best-effort and must not block the leaf coming online -
        // the next periodic recheck (FlushPendingCheckpointAsync) or
        // the next reactivation will retry.
        if (_activationSnapshotPending)
        {
            _activationSnapshotPending = false;
            await TryCaptureSnapshotForAdvisoryAsync();
        }

        // Step 1.5b - zero-coverage repair (issue #2692). The advisory above
        // fires only when the fall-off-log detector raised it, which is a
        // proximity heuristic about the WAL TAIL and says nothing about whether
        // a durable snapshot exists. A leaf can therefore come online holding a
        // checkpointed partition with no snapshot coverage at all, resolve its
        // durable pin to the Zero block value, and disable cursor-based WAL
        // trimming for its ENTIRE tree for the whole life of the activation.
        //
        // This site is what makes the repair reach a tree that has stopped
        // taking writes. The post-persist driver in
        // MaybeRunPeriodicSnapshotRecheckAsync cannot: it hangs off
        // CompleteCheckpointFlushTailAsync, so a leaf that never persists
        // another checkpoint never reaches it, and a corpus that finishes
        // ingesting leaves exactly that state behind - a large accumulated WAL,
        // no further writes, and an activation that may never end. Evaluating
        // the predicate once here, on a path every activation of a seeded leaf
        // runs, means a quiesced tree heals on its next activation rather than
        // never.
        //
        // Run on every activation of a SEEDED leaf rather than as an `else` on
        // the advisory: when the advisory already captured, the predicate is
        // false and this costs one array read per partition, and when the
        // advisory capture FAILED this is the retry. Coverage is read from the
        // snapshot rehydrated in Step 0, so it is already populated by the time
        // control reaches here.
        //
        // The TreeId guard is NOT an optimisation and must not be removed. It
        // is this hook's documented contract ("No-op when the leaf has not been
        // seeded with a tree id"), and without it this site deadlocks the silo
        // on first use of any tree. GetOptionsAsync() reads as a local field
        // read but is a lazily-populated cache whose miss path is
        // LatticeOptionsResolver.ResolveAsync, and for any id that does not
        // carry LatticeConstants.SystemTreePrefix - which includes the EMPTY id
        // an unseeded leaf resolves with - that path calls ILatticeRegistry.
        // AcquireReplayPermitAsync returns before its own GetOptionsAsync() when
        // TreeId is empty, so on an unseeded leaf the cache is cold and this
        // await becomes a registry RPC. LatticeRegistryGrain is a non-reentrant
        // singleton that implements itself over its own system tree, so
        // registering a tree for the first time is already executing a turn on
        // that grain while its Registry.SetAsync activates a newborn system-tree
        // leaf - and a registry call from here queues behind that turn forever,
        // exactly as the two-hop cycle documented at LatticeRegistryGrain.cs:286
        // does. The guard also makes the await below provably a cache hit (a
        // non-empty TreeId means AcquireReplayPermitAsync already warmed it), so
        // this step issues no grain call at all. It forfeits no repair: a leaf
        // with no tree id has no WAL, no checkpoint and no coverage, so the
        // predicate would be false anyway.
        //
        // It reads the value CAPTURED at the top of this method rather than
        // state.State.TreeId live - see the capture site for why. In short: a
        // birth seam can now seed the tree id while this replay is in flight
        // (issue #2871), and a live read would then satisfy the guard for a cache
        // that was never warmed, which is the deadlock the guard exists to
        // prevent rather than a stale-read nicety.
        if (replaySeededAtEntry)
        {
            var coverageRepairOptions = await GetOptionsAsync();
            await TryRepairZeroCoverageAsync(
                Math.Max(1, coverageRepairOptions.WalPartitions),
                cancellationToken);
        }

        // Step 1.5c - arm the coverage-lag bound for the LIFE OF THIS
        // ACTIVATION. Step 1.5b above repairs a leaf that comes online with no
        // coverage, and its own rationale names the reason a repair is needed
        // at all: the post-persist driver "hangs off CompleteCheckpointFlushTailAsync,
        // so a leaf that never persists another checkpoint never reaches it".
        // That reasoning does not stop at activation. A leaf whose writes stop
        // but whose READS continue never persists another checkpoint AND never
        // deactivates - reads reset the idle timer - so it reaches neither the
        // post-persist cadence nor the graceful-deactivation capture, and no
        // activation-scoped driver, this one included, runs a second time. Its
        // coverage then lags for as long as the activation lasts, which on a
        // read-hot leaf is unbounded, and one such leaf holds the whole tree's
        // materialiser offset floor.
        //
        // Registered inside the seeded guard deliberately: GetOptionsAsync() is
        // provably a cache hit here for exactly the reason Step 1.5b documents
        // at length, and on an unseeded leaf it would be a registry RPC that can
        // deadlock the silo. An unseeded leaf has no WAL, no checkpoint and no
        // coverage, so it forfeits nothing.
        if (replaySeededAtEntry)
        {
            await EnsureCoverageLagTimerAsync();

            // #6166: the replay deferred its persist to the timer's first tick. With no timer
            // to take it, persist it now, after the replay has released its permit.
            if (_coverageLagTimer is null && IsResidualPendingCheckpointPersistDue(await GetOptionsAsync()))
                await StoreOrGoOnAsync(() => FlushPendingCheckpointAsync(persistEvenWithoutPendingAdvance: false));
        }

        // Step 2 - eagerly publish the cursor IFF the materialiser did
        // not already advance the checkpoint. SetCheckpointOffsetAsync
        // routes through FlushPendingCheckpointAsync which already
        // publishes the cursor on every persist; an explicit publish
        // here would be a redundant (idempotent but wasteful) RPC. On
        // the no-replay path (no new entries since checkpoint) we
        // still want to publish so the GC sees the leaf eagerly.
        //
        // Publishing no durable pin on this path is DELIBERATE, and is
        // load-bearing in the safe direction rather than an oversight -
        // do not "tidy" it by adding a publish call here. A data-free
        // leaf can reach this return with its clock still at Zero,
        // because the replay bumps a partition's max-applied offset for
        // entries it SKIPS as belonging to another leaf's key range. Were
        // it to publish, the frontier half would be Zero again (identical
        // to what stands, so no gain) while the offset half would be
        // strictly HIGHER - and a higher offset raises the WAL GC's
        // offset floor, which REDUCES retention. That is exactly the
        // direction the coverage gate on
        // SeedDurableMaterialiserFrontierAsync now forbids (issue 2150),
        // so a publish here would reintroduce a weaker form of it.
        // Nothing is left unprotected in the meantime: both tree-id birth
        // seams (SetTreeIdAsync and InitializeSiblingAsync) await
        // SeedDurableMaterialiserBlockPinAsync before any routed write
        // makes the leaf's data reachable, and that Zero frontier
        // disables the WAL GC's cursor-trim branch outright until the
        // leaf first checkpoints. The leaf is holding that branch OFF,
        // not holding a weak floor - so there is no window here in which
        // it has no pin at all.
        if (advanced)
            return;

        try
        {
            // Skip leaves whose projection has never advanced
            // (registering at HLC zero would pin the WAL trim point at
            // offset zero forever on a leaf that has never seen a
            // write), and reuse the same gating as the lazy-on-flush
            // path so the consumer-id format and reporter resolution
            // stay in exactly one place.
            var clock = state.State.Clock;
            if (clock <= HybridLogicalClock.Zero)
            {
                // Never-checkpointed leaf: skip the in-memory registry (a
                // Zero cursor would pin offset zero forever) but still seed
                // a durable Zero "block" pin so the WAL GC retains this
                // leaf's WAL head across a restart until it checkpoints.
                await SeedDurableMaterialiserFrontierAsync();
                return;
            }

            await ReportCursorIfActiveAsync();
        }
        catch (Exception ex)
        {
            // Cursor-publish failures are non-fatal: the cursor is
            // monotonic so the next successful foreground flush
            // catches up via the lazy-on-flush path. Materialiser
            // failures, in contrast, are fatal (they propagate above)
            // because correctness - not progress - is at stake.
            //
            // Always count the failure (issue #1030: keep the true rate
            // observable), but rate-limit the warning log to at most one per
            // silo per CursorFailLogIntervalTicks so a reactivation storm
            // against a saturated silo cannot self-amplify into a log flood.
            LatticeMetrics.LeafActivationCursorPublishFailures.Add(
                1,
                new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                LatticeTenantLabel.ForTree(state.State.TreeId));

            if (ShouldLogCursorPublishFailure())
            {
                var logger = context.ActivationServices?
                    .GetService<ILoggerFactory>()?
                    .CreateLogger<BPlusLeafGrain>();
                logger?.LogWarning(
                    ex,
                    "Eager cursor registration failed during activation for leaf {GrainId}; will retry on next checkpoint flush.",
                    context.GrainId);
            }
        }
    }

    /// <summary>
    /// This activation's claim on the per-silo resident leaf working set
    /// (issue #2767). <see cref="LeafResidencyRegistration.None"/> until the
    /// activation registers, so the release path needs no null check.
    /// </summary>
    private LeafResidencyRegistration _residency = LeafResidencyRegistration.None;

    /// <summary>
    /// The per-silo resident leaf working set this activation accounts against.
    /// Resolved from activation services with the process-wide instance as the
    /// fallback, exactly as
    /// <c>SnapshotHydrationAdmission</c> is: production takes the shared
    /// instance, and a test injects one with a small, deterministic budget so
    /// the shedding policy can be driven without arranging a real heap limit.
    /// </summary>
    private LeafResidentWorkingSet ResidentWorkingSet
        => context.ActivationServices?.GetService<LeafResidentWorkingSet>()
            ?? LeafResidentWorkingSet.Shared;

    /// <summary>
    /// Whether the silo's registered WAL provider reports
    /// <see cref="IWalStorageProvider.IsRemote"/>. Read only when an auto-sized
    /// replay gate is first sized (issue #5957); a host with no provider
    /// registered reads as local.
    /// </summary>
    private bool WalStoreIsRemote()
        => context.ActivationServices?.GetService<IWalStorageProvider>()?.IsRemote == true;

    /// <summary>This leaf's id as a replay reader (issue #5877).</summary>
    private string ReplayReaderId => context.GrainId.ToString();

    /// <summary>
    /// The per-read slice deadline of the starvation drive running in this async
    /// flow, or <see langword="null"/> outside one (issue #6007). An
    /// <see cref="AsyncLocal{T}"/> rather than a field, so a replay that runs in
    /// another, interleaved turn of the same activation never inherits it.
    /// </summary>
    private static readonly AsyncLocal<TimeSpan?> DriveSliceReadDeadline = new();

    /// <summary>Slices this activation's replays have read, counted only when the benchmark diagnostic is on (#6166).</summary>
    private long _replaySlicesRead;

    /// <summary>Entries those slices returned, counted only when the benchmark diagnostic is on (#6166).</summary>
    private long _replaySliceEntries;

    /// <summary>Stopwatch ticks spent reading those slices, counted only when the benchmark diagnostic is on (#6166).</summary>
    private long _replaySliceTicks;

    /// <summary>Stopwatch ticks spent applying replayed entries, counted only when the benchmark diagnostic is on (#6166).</summary>
    private long _replayApplyTicks;

    /// <summary>Stopwatch ticks spent in the replay's cooperative yields, counted only when the benchmark diagnostic is on (#6166).</summary>
    private long _replayYieldTicks;

    /// <summary>Stopwatch ticks spent in the replay's per-slice ceiling flushes, counted only when the benchmark diagnostic is on (#6166).</summary>
    private long _replayCeilingFlushTicks;

    /// <summary>
    /// The silo's drive slice-read deadline in ticks, resolved once (issue
    /// #6007, D1), or <see cref="UnresolvedDriveSliceReadDeadline"/> before it
    /// is. Static because every silo of a cluster shares one response timeout.
    /// Held as a <see cref="long"/> read and written with
    /// <see cref="Volatile"/>, so it cannot tear; two first drives racing to
    /// resolve it both compute and publish the same value.
    /// </summary>
    private static long _resolvedDriveSliceReadDeadlineTicks = UnresolvedDriveSliceReadDeadline;

    private const long UnresolvedDriveSliceReadDeadline = long.MinValue;

    /// <summary>Test-only: replaces the resolved drive slice-read deadline, or restores resolution when <see langword="null"/>.</summary>
    internal static TimeSpan? DriveSliceReadDeadlineForTest
    {
        get => Volatile.Read(ref _driveSliceReadDeadlineOverride) is { } boxed ? (TimeSpan)boxed : null;
        set => Volatile.Write(ref _driveSliceReadDeadlineOverride, value is { } deadline ? deadline : null);
    }

    private static object? _driveSliceReadDeadlineOverride;

    /// <summary>
    /// The deadline a starvation drive gives each slice read (issue #6007):
    /// two thirds of the cluster response timeout, so a read held by a storage
    /// stall is given up before the runtime would surface it as a raw
    /// <see cref="TimeoutException"/>, and never below one second.
    /// </summary>
    /// <param name="responseTimeout">The silo's grain-call response timeout.</param>
    /// <returns>
    /// The deadline, or <see cref="Timeout.InfiniteTimeSpan"/> when the response
    /// timeout is infinite or unset, in which case only the drive's own budget
    /// bounds the read.
    /// </returns>
    internal static TimeSpan ComputeDriveSliceReadDeadline(TimeSpan responseTimeout)
    {
        if (responseTimeout <= TimeSpan.Zero || responseTimeout == Timeout.InfiniteTimeSpan || responseTimeout == TimeSpan.MaxValue)
            return Timeout.InfiniteTimeSpan;

        var deadline = responseTimeout * 2 / 3;
        return deadline < MinimumDriveSliceReadDeadline ? MinimumDriveSliceReadDeadline : deadline;
    }

    /// <summary>The floor of <see cref="ComputeDriveSliceReadDeadline"/>.</summary>
    internal static readonly TimeSpan MinimumDriveSliceReadDeadline = TimeSpan.FromSeconds(1);

    private TimeSpan ResolveDriveSliceReadDeadline()
    {
        if (DriveSliceReadDeadlineForTest is { } overridden)
            return overridden;
        var resolvedTicks = Volatile.Read(ref _resolvedDriveSliceReadDeadlineTicks);
        if (resolvedTicks != UnresolvedDriveSliceReadDeadline)
            return TimeSpan.FromTicks(resolvedTicks);

        var responseTimeout = context.ActivationServices?
            .GetService<Microsoft.Extensions.Options.IOptions<Orleans.Configuration.SiloMessagingOptions>>()?
            .Value.ResponseTimeout ?? Timeout.InfiniteTimeSpan;
        var deadline = ComputeDriveSliceReadDeadline(responseTimeout);
        Volatile.Write(ref _resolvedDriveSliceReadDeadlineTicks, deadline.Ticks);
        return deadline;
    }

    /// <summary>Partitions this activation declared replay demand on and has not yet withdrawn.</summary>
    private int _declaredReplayDemandPartitions;

    /// <summary>
    /// Tells every partition's replay coordinator where this queued leaf will
    /// start reading, so the replay page cache keeps those pages (issue #5877).
    /// One-way and advisory: a lost declaration costs storage reads only.
    /// </summary>
    private async Task DeclareReplayDemandAsync(LatticeOptions options)
    {
        var treeId = state.State.TreeId;
        if (string.IsNullOrEmpty(treeId) || options.WalReplayPageRingBytes == 0)
            return;

        var partitions = Math.Max(1, options.WalPartitions);
        var reader = ReplayReaderId;
        for (var partition = 0; partition < partitions; partition++)
        {
            try
            {
                await grainFactory.GetGrain<ILeafReplayCoordinatorGrain>($"{treeId}/{partition}")
                    .DeclareReplayDemandAsync(reader, GetPersistedCheckpointForPartition(partition));
            }
            catch
            {
                // Advisory: an undelivered declaration costs storage reads only.
            }
        }

        _declaredReplayDemandPartitions = partitions;
    }

    /// <summary>
    /// Test-only: a fault <see cref="ClearDeclaredReplayDemandAsync"/> throws in
    /// place of withdrawing, so a test can prove a failed withdrawal never costs
    /// the replay its permit (#5999).
    /// </summary>
    internal static Exception? ReplayDemandWithdrawalFaultForTest;

    /// <summary>Withdraws the demand <see cref="DeclareReplayDemandAsync"/> declared.</summary>
    /// <remarks>
    /// Runs in the replay's finally, after the permit's release, so nothing it
    /// does can strand the permit (#5999). It still reads no grain state, since
    /// the activation may have been invalidated during the replay: the tree id is
    /// the one captured when the permit path was entered.
    /// </remarks>
    private async Task ClearDeclaredReplayDemandAsync()
    {
        var partitions = _declaredReplayDemandPartitions;
        _declaredReplayDemandPartitions = 0;
        if (Volatile.Read(ref ReplayDemandWithdrawalFaultForTest) is { } fault)
            throw fault;
        var treeId = _replayPermitTreeId;
        if (string.IsNullOrEmpty(treeId))
            return;

        var reader = ReplayReaderId;
        for (var partition = 0; partition < partitions; partition++)
        {
            try
            {
                await grainFactory.GetGrain<ILeafReplayCoordinatorGrain>($"{treeId}/{partition}")
                    .ClearReplayDemandAsync(reader);
            }
            catch
            {
                // Advisory: an undelivered withdrawal lapses with its lease.
            }
        }
    }

    /// <summary>
    /// Accounts what this activation will keep resident against the per-silo
    /// working set, which may shed older leaves to stay inside its derived
    /// budget.
    /// <para>
    /// The footprint is read once, here, rather than tracked live. A live
    /// figure would be more accurate and is not worth what it costs: it would
    /// put a callback on the cache's hot mutation path to bound a quantity whose
    /// dominant term - the retained snapshot frame - is fixed for the life of
    /// the activation and is known exactly at this point. An activation that
    /// later grows past its registered figure is under-counted until it
    /// deactivates, which errs towards retaining leaves rather than shedding
    /// them, and the periodic re-registration that would fix it would trade a
    /// bounded under-count for an unbounded amount of sweeping.
    /// </para>
    /// <para>
    /// A leaf with no tree id never registers. It has no snapshot, no replay and
    /// no rows, so it retains nothing worth accounting and would only add an
    /// unsheddable entry to the ledger.
    /// </para>
    /// </summary>
    /// <param name="rehydratedFromSnapshot">
    /// Whether this activation came up off a durable snapshot. Carried into the
    /// ledger as the shed-ordering class: a banked leaf reloads by re-attaching
    /// its snapshot, an unbanked one by replaying the whole readable WAL window
    /// behind a replay permit.
    /// </param>
    private void RegisterResidentFootprint(bool rehydratedFromSnapshot)
    {
        if (state.State.TreeId is not { Length: > 0 } treeId)
        {
            return;
        }

        _residency = ResidentWorkingSet.Register(
            MetricTreeId,
            Cache.ResidentFootprintBytes,
            rehydratedFromSnapshot,
            // Graceful, so the deactivation runs this leaf's
            // capture-on-deactivate seam. That matters more than it looks:
            // shedding an unbanked leaf gracefully is what lets it bank a
            // snapshot on the way out, so the very act of shedding moves it into
            // the cheap class for next time and the expensive class drains
            // rather than recirculating.
            () => context.Deactivate(new DeactivationReason(
                DeactivationReasonCode.ApplicationRequested,
                "Leaf shed to keep the silo's resident leaf working set within budget")),
            // A split is persisted state, so it spans turns - and a batched
            // transfer spans many. Orleans defers a requested deactivation to
            // the end of the current turn, which protects a turn-local
            // operation and does nothing for a multi-turn one, so the exclusion
            // has to be explicit.
            () => HasInterruptedSplit);
    }

    /// <summary>
    /// The growth, short of doubling, that a merged batch must add before
    /// <see cref="RefreshResidentFootprint"/> re-registers a leaf (issue #6166).
    /// </summary>
    internal const long ResidentFootprintRefreshMinBytes = 64 * 1024;

    /// <summary>
    /// Re-accounts this activation against the resident working set after a merge
    /// grew it (issue #6166). A leaf a bulk load creates activates before it has a
    /// tree id, so it never registered, and its seeded rows sat outside every budget
    /// and were never shed: about 2 GiB of a 6 GiB heap at 6M keys, which held the
    /// replay memory arm withholding. Registers an unregistered leaf, and re-registers
    /// one whose footprint has doubled or grown by
    /// <see cref="ResidentFootprintRefreshMinBytes"/>, so a growing leaf re-registers
    /// a logarithmic number of times. Synchronous; never on a leaf being shed.
    /// </summary>
    private void RefreshResidentFootprint()
    {
        if (state.State.TreeId is not { Length: > 0 } || _residency.IsCondemned)
            return;

        var registered = _residency.Bytes;
        var unregistered = ReferenceEquals(_residency, LeafResidencyRegistration.None);
        if (!unregistered && Cache.ResidentFootprintBytes - registered < Math.Max(registered, ResidentFootprintRefreshMinBytes))
            return;

        var banked = _residency.SnapshotBanked;
        ReleaseResidentFootprint();
        RegisterResidentFootprint(banked);
    }

    /// <summary>Bytes this activation is accounted for in the resident working set; test seam.</summary>
    internal long ResidentFootprintRegisteredBytesForTest => _residency.Bytes;

    /// <summary>
    /// Returns this activation's bytes to the per-silo resident working set.
    /// Idempotent, so the teardown path can call it without tracking whether the
    /// activation ever registered.
    /// </summary>
    private void ReleaseResidentFootprint()
    {
        _residency.Dispose();
        _residency = LeafResidencyRegistration.None;
    }

    /// <summary>
    /// Minimum interval, in ticks, between activation cursor-publish-failure
    /// warning logs across the whole silo. Bounds the log rate during a
    /// reactivation storm (issue #1030) while every failure is still counted by
    /// <see cref="LatticeMetrics.LeafActivationCursorPublishFailures"/>.
    /// </summary>
    private static readonly long CursorFailLogIntervalTicks = TimeSpan.FromSeconds(1).Ticks;

    /// <summary>Last UTC tick a cursor-publish-failure warning was logged (silo-wide).</summary>
    private static long _lastCursorFailLogTicks;

    /// <summary>
    /// Clears the silo-wide token <see cref="ShouldLogCursorPublishFailure"/>
    /// spends. Test-only: the token is a process-wide static on the real clock,
    /// so a fixture asserting on a line it gates would otherwise depend on what
    /// the previous test logged in the last second.
    /// </summary>
    internal static void ResetCursorPublishFailureLogTokenForTest()
        => Volatile.Write(ref _lastCursorFailLogTicks, 0);

    /// <summary>
    /// Per-silo token check for the cursor-publish-failure warning: returns
    /// <c>true</c> at most once per <see cref="CursorFailLogIntervalTicks"/>.
    /// Uses an interlocked compare-and-swap so concurrent reactivations never
    /// race past the gate together.
    /// </summary>
    private static bool ShouldLogCursorPublishFailure()
    {
        var now = DateTime.UtcNow.Ticks;
        var last = Volatile.Read(ref _lastCursorFailLogTicks);
        if (now - last < CursorFailLogIntervalTicks)
        {
            return false;
        }

        return Interlocked.CompareExchange(ref _lastCursorFailLogTicks, now, last) == last;
    }

    /// <summary>
    /// Drives the dormant <see cref="ILeafProjection.Apply(in LatticeMutation)"/>
    /// seam over every WAL entry strictly after
    /// <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.ProjectionCheckpointOffset"/>
    /// and at-or-before the WAL head, then advances the persisted
    /// checkpoint via
    /// <see cref="ILeafProjection.SetCheckpointOffsetAsync(long, CancellationToken)"/>.
    /// The checkpoint advance is clamped behind any unresolved
    /// prepared-saga mutation rebuilt during this replay, so a
    /// subsequent activation re-emits the prepare exactly once when
    /// its terminal mark eventually surfaces.
    /// </summary>
    /// <returns>
    /// <c>true</c> if the materialiser advanced the persisted
    /// checkpoint (and therefore SetCheckpointOffsetAsync already
    /// published the leaf's cursor via FlushPendingCheckpointAsync);
    /// <c>false</c> if the replay was a no-op or every replayed
    /// offset was clamped behind an unresolved prepare. The caller
    /// uses this signal to decide whether the explicit
    /// activation-time cursor publish would be redundant.
    /// </returns>
    /// <remarks>
    /// Per-entry filter: <see cref="ShouldApplyDuringReplay(in LatticeMutation, int?, string?, string?, ShardMap?)"/>
    /// drops entries whose <see cref="LatticeMutation.ShardIndex"/>
    /// does not match this leaf's persisted shard, and entries whose
    /// key falls outside this leaf's persisted
    /// [<see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.LowKeyInclusive"/>,
    /// <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.HighKeyExclusive"/>) range. The
    /// filter is keyed on persisted ownership identity, not on
    /// authorship - a leaf born from a split must apply WAL entries
    /// that fall in its current range even when those entries were
    /// authored by the donor pre-split (the rebuild-from-WAL
    /// scenario). DeleteRange / TxCommit / TxAbort are applied
    /// unconditionally; unknown <see cref="MutationKind"/> values are
    /// dropped (defensive forward-compat).
    /// <para>
    /// The same ownership is also pushed down to storage (issue #3565): each
    /// partition replay reads through a <see cref="ReplaySliceReader"/> carrying
    /// the leaf's range and, when the registry has a shard map, its shard's
    /// slots, so the records the filter would reject are dropped before their
    /// payloads are decoded, and the loop judges every slice by that same
    /// ownership. Filtered slices are no longer offset-dense, so the warm-cache
    /// proof checks a filtered window by the partition's retained floor rather
    /// than by density.
    /// </para>
    /// </remarks>
    /// <param name="atActivation">
    /// The activation's own replay (#6166): a warm one first passes, by the consistent cut,
    /// what the cut proves holds nothing it has not read. Where the cut owes a read to the
    /// leaf's own close first, that read runs capped and the cut is taken again after it.
    /// </param>
    /// <param name="prepared">
    /// The sweep and first cut a warm activation took before its permit queue (#6166), used
    /// by the first pass in place of its own.
    /// </param>
    /// <param name="readCap">How far a drive's replay reads; an activation's cut computes its own.</param>
    private async Task<bool> ReplayWalSinceCheckpointAsync(long? checkpointOverride, CancellationToken cancellationToken, bool atActivation = false, string? driveKind = null, PreparedActivationReplay? prepared = null, ReplayReadCap readCap = default)
    {
        _warmCacheReplaysInFlight++;
        if (_warmCacheReplaysInFlight != 1)
            _warmCacheReplayFailed = true;
        var census = prepared is { } preparedPass
            ? preparedPass.Census
            : atActivation && AwaitDiagnostics.Enabled ? new ActivationReplayCensus(_replaySlicesRead, _replaySliceEntries, _replaySliceTicks, _replayApplyTicks, _replayYieldTicks, _replayCeilingFlushTicks) : null;
        if (prepared is not null)
            census?.Lap(ActivationReplayCensus.Phase.Permit);
        var progress = AwaitDiagnostics.Enabled
            ? BeginReplayProgress(atActivation ? (checkpointOverride == -1L ? "activation.cold" : "activation.warm") : driveKind ?? "replay")
            : null;

        // A cold rebuild persists as it always did: its claim is the frontier it re-read.
        var deferPersists = atActivation && checkpointOverride is null;
        if (deferPersists)
            _deferringActivationPersists = true;
        try
        {
            var (advanced, capped) = await ReplayWalSinceCheckpointCoreAsync(
                checkpointOverride, cancellationToken, atActivation ? ActivationCut.CatchUpAllowed : ActivationCut.None, readCap, census, prepared);
            census?.Lap(ActivationReplayCensus.Phase.Settle);
            if (atActivation && capped)
            {
                // The capped catch-up read to the leaf's own close is done: the cut again,
                // then the tail past it, never a second catch-up.
                advanced |= (await ReplayWalSinceCheckpointCoreAsync(checkpointOverride, cancellationToken, ActivationCut.Final, readCap: default, census)).Advanced;
                census?.Lap(ActivationReplayCensus.Phase.Settle);
            }

            var replayDetail = census?.Report(_replaySlicesRead, _replaySliceEntries, _replaySliceTicks, _replayApplyTicks, _replayYieldTicks, _replayCeilingFlushTicks);
            if (AwaitDiagnostics.Enabled && atActivation && replayDetail is not null)
            {
                // #6917: the same figures keyed by the leaf, to join to its previous deactivation.
                AwaitDiagnostics.Event("leaf.activation.replay", context.GrainId, string.Concat("tree=", state.State.TreeId ?? "-", checkpointOverride == -1L ? " cold=1 " : " cold=0 ", replayDetail));
            }

            await ReportDigestAfterLogReadAsync();
            return advanced;
        }
        catch (Exception interruption) when (IsBankableReplayInterruption(interruption))
        {
            _warmCacheReplayFailed = true;
            NoteReplayStoppedAtLimit();
            // Bank whatever this replay absorbed before it was cut short. This
            // is the ONLY reachable banking point on this path: Orleans does not
            // run OnDeactivateAsync when OnActivateAsync throws, and a cancelled
            // replay leaves activation BY throwing, so the graceful-deactivation
            // durability hooks never see it. Without this, everything the replay
            // absorbed is discarded and the next activation re-enters from the
            // same persisted offset - the stalled-replay livelock that
            // orleans.lattice.leaf.activation_stalled_replays names.
            //
            // The two arms bank DIFFERENT things and must not be merged. A cold
            // rebuild (issue #2280) re-read the WAL from the start, so its
            // durable claim is the frontier it actually reached, which
            // TryBankColdReplayProgressAsync computes fail-closed per partition;
            // stamping checkpoint-derived coverage there would over-claim for a
            // partition the cancelled pass never re-read. A warm activation
            // rehydrated from a snapshot and applied only the tail, so its claim
            // is exactly the pending checkpoint advance the coalescing window
            // was still holding - the same pair OnDeactivateAsync banks.
            //
            // CancellationToken.None throughout, deliberately: the incoming
            // token is already cancelled, so passing it through would abandon
            // the very writes that make the cancellation survivable. A failure
            // to bank must not mask the cancellation, so every fault is
            // swallowed explicitly and the original cancellation is rethrown.
            //
            // A slice-read deadline or a transient dependency fault is the same
            // interruption under a different exception (issue #6767). Before it
            // banked here, a cold rebuild on a silo saturated by a failover lost
            // every slice it had read each time a read hit the deadline, so the
            // re-armed retry restarted from -1 and never converged.
            if (_cacheRebuiltFromWalStartThisActivation)
            {
                try
                {
                    await TryBankColdReplayProgressAsync(CancellationToken.None);
                }
                catch (Exception bankFault)
                {
                    ResolveLogger()?.LogWarning(
                        bankFault,
                        "Failed to bank cold-replay progress for leaf '{LeafId}' of tree '{TreeId}' after the "
                        + "replay was cancelled. The activation still fails as it did before; the only loss is "
                        + "that the next activation re-reads the prefix this one had already absorbed.",
                        context.GrainId.ToString(),
                        state.State.TreeId ?? "<unset>");
                }
            }
            else
            {
                await BankCancelledWarmReplayProgressAsync();
            }

            throw;
        }
        catch (Exception fault) when (fault is not LeafProjectionStaleException)
        {
            _warmCacheReplayFailed = true;
            throw;
        }
        finally
        {
            _warmCacheReplaysInFlight--;
            EndReplayProgress(progress);
            if (deferPersists)
                _deferringActivationPersists = false;
        }
    }

    /// <summary>
    /// True when a replay fault interrupted the replay rather than invalidating
    /// what it absorbed, so the absorbed prefix is banked before the fault is
    /// rethrown: a cancellation, a slice-read deadline, or a transient
    /// dependency fault (issue #6767).
    /// </summary>
    private static bool IsBankableReplayInterruption(Exception fault)
        => fault is OperationCanceledException or ReplaySliceReadDeadlineExceededException
            || IsTransientReplayDependencyFault(fault);

    /// <summary>What the activation's consistent cut may do in one replay pass (#6166).</summary>
    private enum ActivationCut
    {
        /// <summary>Not the activation's replay: no cut.</summary>
        None,

        /// <summary>The first pass: the cut, and a capped catch-up read where it owes one.</summary>
        CatchUpAllowed,

        /// <summary>The pass after a catch-up: the cut alone.</summary>
        Final,
    }

    /// <summary>
    /// Banks the durable progress a cancelled WARM tail replay had already
    /// absorbed: persists the pending checkpoint advance the coalescing window
    /// was still holding, then captures the snapshot coverage that lets the next
    /// activation resume warm from it. Best-effort by construction - every fault
    /// is swallowed so it cannot mask the cancellation being rethrown.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This is the warm counterpart to <see cref="TryBankColdReplayProgressAsync"/>
    /// and closes the arm that had no rescue at all. A warm activation's replay
    /// advances its checkpoint through <c>SetCheckpointOffsetAsync</c> at every
    /// slice boundary, but that call is NOT a durable write: it records the
    /// advance in the in-memory pending map and defers the persist behind the
    /// coalescing window (<see cref="LatticeOptions.MaterialiserCheckpointInterval"/>,
    /// whose clock restarts at every activation, and
    /// <see cref="LatticeOptions.MaterialiserCheckpointEntries"/>). An activation
    /// cancelled inside that window - which is what runtime idle collection
    /// (<c>DeactivationReasonCode.RuntimeRequested</c>) produces, at volume -
    /// discarded the entire pending advance, so the next activation re-entered
    /// replay at the identical persisted offset and the leaf never converged.
    /// </para>
    /// <para>
    /// The pair mirrors <c>OnDeactivateAsync</c> exactly, and both halves are
    /// required. Persisting the checkpoint alone would be safe but useless: the
    /// entry cache is per-activation and never persisted, so a checkpoint
    /// advanced past the snapshot that hydrated it forces the NEXT activation to
    /// take the -1 cold-rebuild override instead of rehydrating, trading a warm
    /// stall for a cold one. Capturing the covering snapshot is what makes the
    /// advance resumable.
    /// </para>
    /// <para>
    /// Nothing here can over-claim. The pending offsets were produced by
    /// <see cref="TryFlushRecoveredCeilingAsync"/>, already clamped below every
    /// unresolved deferred terminal and saga prepare, so they never run ahead of
    /// an applied offset; and
    /// <see cref="TryCaptureSnapshotOnDeactivateAsync"/> re-applies the #1535
    /// no-loss gate itself, capturing only over cache-resident applies. A warm
    /// activation's cache is the rehydrated snapshot plus exactly the tail
    /// entries this replay applied, so every offset it stamps as covered is one
    /// the cache holds. Should the capture fail, coverage simply does not
    /// advance, the WAL prefix is retained rather than trimmed, and the worst
    /// case is the pre-existing behaviour.
    /// </para>
    /// </remarks>
    private async Task BankCancelledWarmReplayProgressAsync()
    {
        try
        {
            await ((ILeafProjection)this).FlushCheckpointAsync(CancellationToken.None);
        }
        catch (Exception flushFault)
        {
            ResolveLogger()?.LogWarning(
                flushFault,
                "Failed to persist the pending checkpoint advance for leaf '{LeafId}' of tree '{TreeId}' "
                + "after the warm tail replay was cancelled. The activation still fails as it did before; "
                + "the loss is that the next activation re-enters replay at the same persisted offset.",
                context.GrainId.ToString(),
                state.State.TreeId ?? "<unset>");

            // No checkpoint landed, so there is nothing for a snapshot to
            // cover; capturing here could only stamp coverage the persisted
            // checkpoint does not back.
            return;
        }

        try
        {
            await TryCaptureSnapshotOnDeactivateAsync(CancellationToken.None);
        }
        catch (Exception captureFault)
        {
            ResolveLogger()?.LogWarning(
                captureFault,
                "Failed to capture snapshot coverage for leaf '{LeafId}' of tree '{TreeId}' after the warm "
                + "tail replay was cancelled. The checkpoint advance did persist, so no work is lost; the "
                + "next activation rebuilds its cache from the WAL start rather than resuming warm.",
                context.GrainId.ToString(),
                state.State.TreeId ?? "<unset>");
        }
    }

    /// <inheritdoc cref="ReplayWalSinceCheckpointAsync"/>
    private async Task<(bool Advanced, bool Capped)> ReplayWalSinceCheckpointCoreAsync(long? checkpointOverride, CancellationToken cancellationToken, ActivationCut activationCut, ReplayReadCap readCap, ActivationReplayCensus? census = null, PreparedActivationReplay? prepared = null)
    {
        var treeId = state.State.TreeId;
        if (string.IsNullOrEmpty(treeId))
        {
            if (census is not null)
            {
                census.Class = "no-tree";
            }

            return default;
        }

        var resolvedOptions = await GetOptionsAsync();
        var partitionCount = Math.Max(1, resolvedOptions.WalPartitions);
        var detector = context.ActivationServices?.GetService<ILatticeFallOffLogDetector>();
        var projection = (ILeafProjection)this;
        (_refusedReplayWork, _replayWorkBytes) = (null, -1);

        // Resolve the leaf's current slot-ownership view once for the whole
        // replay. After an adaptive split a post-split write routed to the
        // donor shard for an already-moved slot is shadow-forwarded into the
        // target's WAL but keeps the DONOR's source stamp
        // (mutation.ShardIndex = donor). Gating Set/Delete/Tombstone replay on
        // the stamped ShardIndex alone (issue #909) drops such a record on a
        // cold reactivation from a checkpoint that pre-dates the forward,
        // resurrecting a drained value or losing a tombstone. The fix resolves
        // ownership positively by the key's virtual slot under the current
        // routing map (mirroring the snapshot-leaf fix for issue #907): a
        // record is owned by this leaf iff the current map routes its key's
        // slot to this leaf's shard. The map is fetched best-effort and is
        // only trusted when it actually references this leaf's shard, so a
        // registry hiccup or a foreign physical shard space can never cause a
        // leaf to reject its own writes - in that case replay falls back to
        // the legacy stamp-based axis. It is read after the permit is taken, so
        // ownership is captured as of the replay itself; the lookup returns the
        // permit for the call (issue #5775).
        //
        // The ownership every partition's slices are judged by AND filtered by
        // (issue #3565), captured from one read of the leaf's state. A resident
        // replay can overlap a split, so admission also checks the live span
        // before applying a key-scoped record. See LeafReplayOwnership.
        //
        // Both are taken at the first partition that has a record to read, and
        // never on a replay that reads nothing (issue #6166). Only a read uses
        // them, and the lookup returns the permit for the call and queues for it
        // again, so a replay with nothing to read - every leaf of a large tree on
        // its first touch after a seed - queued twice and made a registry call
        // for a value it never used.
        LeafReplayOwnership? replayOwnership = null;
        var judgedFrom = HybridLogicalClock.Tick(state.State.Clock);

        var anyAdvanced = false;
        // Pass 1: per-partition tail replay, deferring every saga
        // terminal (TxCommit / TxAbort) into a shared list so the
        // _pendingTx bucket is fully populated across every partition
        // before any terminal drains it. See the DeferredTerminal
        // docstring for the saga atomicity rationale.
        // Per-partition scanned-through progress is tracked so the final reconciled
        // SetCheckpointOffsetAsync (after pass 2's terminals lift the
        // pending-tx clamps) advances each partition's checkpoint to the
        // highest offset scanned during replay, including records skipped as
        // another leaf's work (#2270), not the pass-1 clamped value.
        var deferredTerminals = new List<DeferredTerminal>();
        var deferredOffsets = new DeferredOffsetLedger(partitionCount);
        var perPartitionMaxScanned = new long[partitionCount];
        for (var p = 0; p < partitionCount; p++) perPartitionMaxScanned[p] = -1L;
        var warmReplayProven = true;

        // Pass-1 absorb frontier. A deferred terminal is only safe to apply in
        // place while pass 1 is still running once every OTHER partition has
        // been fully absorbed, because that is exactly when the terminal's
        // cross-partition dependencies are all present: every saga prepare has
        // landed in _pendingTx and every range-delete target is in the Cache.
        // Within the terminal's own partition the entries below its offset are
        // already applied (the WAL is read in offset order) and the entries
        // above it were appended after it, so they are not dependencies.
        // Partitions are absorbed in index order, so the condition holds for a
        // single-partition tree throughout, and for the last partition of a
        // multi-partition tree; every other terminal stays deferred to pass 2
        // exactly as before.
        var partitionsAbsorbed = 0;

        // Pass-1 sweep order (issue #2089). Pass 1 can only drain a deferred
        // terminal in place for the partition it absorbs LAST, because only
        // then are every other partition's prepares and range-delete targets
        // already in the cache. Every other partition must defer its terminals
        // to pass 2 - so an unresolved saga prepare pins its incremental flush
        // ceiling at (prepare - 1) for the whole of pass 1, and an activation
        // torn down before pass 2 completes banks nothing at all and replays
        // the identical range on the next activation.
        //
        // Sweeping in fixed index order hands that single drain-eligible slot
        // to partition N-1 regardless of where the backlog actually is.
        // Ordering the sweep by backlog ascending gives it instead to the
        // partition with the MOST to replay: the one least likely to finish
        // inside the activation window, and therefore the one that gains most
        // from banking progress incrementally as it scans.
        //
        // This NARROWS the livelock, it does not remove it - the other N-1
        // partitions still cannot drain in pass 1. Removing it needs a durable
        // record of unresolved deferred work so a resumed replay need not
        // re-read it; see issue #2089.
        List<(int Partition, long? ProbedHead, WalSplitCut Cut)> sweep;
        if (prepared is { } preparedPass)
        {
            // #6166: taken before the permit queue; see PrepareWarmActivationReplayAsync.
            sweep = preparedPass.Sweep;
            anyAdvanced |= preparedPass.Advanced;
            readCap = preparedPass.ReadCap;
        }
        else
        {
            sweep = await BuildPassOneSweepOrderAsync(
                treeId, partitionCount, checkpointOverride, readCap, activationCut != ActivationCut.None, cancellationToken);
            if (activationCut != ActivationCut.None)
                ThrowIfAPositionIsBeyondTheLog(sweep, partitionCount);
            census?.Lap(ActivationReplayCensus.Phase.Sweep);

            // Issue #6166. A warm activation first passes, by the consistent cut, the span
            // behind its checkpoint the cut proves holds nothing it has not read, where the
            // backlog the sweep just probed is worth the cut's calls, and where the cut owes a
            // read to the leaf's own close first, this pass reads only to it. Never on a cold
            // rebuild, which re-reads the window to rebuild the cache.
            if (checkpointOverride is null && activationCut != ActivationCut.None)
            {
                (var cutAdvanced, readCap) = await TryAdvanceActivationFromCutAsync(
                    sweep, partitionCount, resolvedOptions.WalReplaySliceBudget, activationCut == ActivationCut.CatchUpAllowed, census);
                anyAdvanced |= cutAdvanced;
            }
            else if (activationCut != ActivationCut.None)
            {
                // #6166: a cold rebuild of a leaf that has a checkpoint lost its cache - no
                // snapshot covered it - where one that never checkpointed had nothing to keep.
                CountCut(
                    activationCut == ActivationCut.CatchUpAllowed,
                    AwaitDiagnostics.Enabled && AnyPersistedCheckpoint(partitionCount) ? "cold-rebuild.checkpointed" : "cold-rebuild.never-checkpointed",
                    census);
            }

            census?.Lap(ActivationReplayCensus.Phase.Cut);
        }

        // Issue #6166. A warm replay resumes from the leaf's current read position, its
        // pending advance included: that advance is what the next flush persists, so the
        // cache holds every record below it. Replaying from the persisted position instead
        // re-read that span on every drive - the whole log, for a bulk-born leaf whose birth
        // hint is held unpersisted until a capture covers it (#5877, H2), which the shard
        // root's per-chunk catch-up of its rightmost leaf did on every chunk. Durable saga
        // work keys its restore on the persisted position, so its presence keeps that start,
        // but not in the second pass of an opening, whose first has read it in this activation.
        var resumeFromCurrent = checkpointOverride is null
            && (activationCut == ActivationCut.Final || !HasUnappliedReplayWork);

        // A capped opening is read on in a second pass, and each partition has its own cap. A batch can have its end below
        // one and its prepare, or the end of an earlier batch, above another. So this pass applies no end and does not ask
        // the registry either: what it reads of them stays in the ledger, from which the second takes it (issue #7198).
        var isReadOn = activationCut == ActivationCut.CatchUpAllowed && readCap.IsSet;

        // Issue #2165. Reconstruct the deferred work a previous activation
        // recorded durably, BEFORE pass 1 reads anything. This is what makes
        // the checkpoint advance that recorded it safe: the prepares go back
        // into _pendingTx and the terminals into the pass-2 list without the
        // WAL below the checkpoint being re-read. Records at offsets this
        // replay will re-read anyway are dropped rather than restored, so
        // nothing is applied twice.
        RestoreUnresolvedReplayWork(
            projection, partitionCount, checkpointOverride, deferredTerminals);
        var openingReport = activationCut != ActivationCut.None ? _openingReport : null;

        foreach (var (partition, probedHead, sweptCut) in sweep)
        {
            // Per-partition checkpoint: a leaf whose persisted state
            // pre-dates the per-partition slot falls back to the
            // scalar ProjectionCheckpointOffset for partition 0 only;
            // every other partition starts at the -1 "nothing applied"
            // sentinel. The cold-start cache-empty override (see step
            // 0.5 in OnActivateAsync) drives every partition to -1
            // because the cache rebuild covers the full readable
            // window of every partition.
            long persistedCheckpoint = GetPersistedCheckpointForPartition(partition);
            var checkpoint = checkpointOverride ?? persistedCheckpoint;
            // The resumed start is a read position as a scan's is, so the start it replaces
            // still proves the warm cache (#6166).
            warmReplayProven &= CanProveWarmReplayStart(partition, checkpoint);
            if (resumeFromCurrent)
            {
                checkpoint = Math.Max(checkpoint, GetCurrentCheckpointForPartition(partition));

                // The pending advance it resumes past is progress this replay owes a bank,
                // as the re-read it skips was: a starved leaf's drive otherwise reads
                // nothing, reports no advance, and the leaf stays starved (#6166).
                anyAdvanced |= checkpoint > persistedCheckpoint;
            }

            if (BirthReadPosition(partition, partitionCount) is { } born && born > checkpoint && !readCap.IsOutOfScope(partition))
                checkpoint = await StartAtBirthPositionAsync(treeId, partition, born, checkpoint, cancellationToken);

            perPartitionMaxScanned[partition] = checkpoint;
            if (activationCut != ActivationCut.None)
                NoteStartInOpeningReport(partition, partitionCount, checkpoint, persistedCheckpoint);
            if (activationCut != ActivationCut.None && AwaitDiagnostics.Enabled)
            {
                CountActivationReplayStart(activationCut, partition, persistedCheckpoint, checkpoint, probedHead, census);
            }

            // #5941: a partition a capped catch-up owes nothing is no part of its drive. It
            // reads nothing, as a partition capped at its checkpoint would, and so asks the
            // fall-off detector nothing either: its verdicts guard a read, and the stall drive
            // that does read this partition still asks it.
            if (readCap.IsOutOfScope(partition))
            {
                partitionsAbsorbed++;
                continue;
            }

            // Durable-frontier fall-off guard (issue #945: silent durable data
            // loss). The cold-cache-reset override (checkpointOverride = -1, set
            // by OnActivateAsync step 0.5 when the per-activation cache starts
            // empty and no snapshot rehydrated) deliberately drives the replay
            // from the absolute start so the full readable window is rebuilt,
            // and it is also the value handed to the fall-off-log detector
            // below. Feeding the detector -1 intentionally suppresses its
            // shared-WAL replay-budget heuristic (a sibling-populated partition
            // would otherwise trip the budget against this leaf's full range),
            // but it ALSO blinds the detector's WAL-trim trigger
            // (checkpoint >= 0 && tail > checkpoint + 1), because -1 is read as
            // "nothing to lose". For a leaf that genuinely has a durable
            // projection checkpoint, that blindness is unsafe: if the WAL has
            // been trimmed past the durable checkpoint and no snapshot covers
            // the gap, a cold replay rebuilds the leaf from only the surviving
            // WAL suffix - dropping every key the trim removed - and then
            // advances the persisted checkpoint and the durable materialiser
            // pin over the lost data. The advanced pin licenses the WAL GC to
            // trim further behind it, laundering the loss across the whole tree.
            // Re-check the trim trigger here against the DURABLE checkpoint and
            // surface the gap as a stale projection rather than silently
            // materialising it away. Gated on the cold-reset override so the
            // warm/snapshot-rehydrated path (where checkpoint == persisted) is
            // unchanged - the detector already covers it.
            //
            // Loss condition is tail > checkpoint + 1, NOT the detector's looser
            // tail > checkpoint. The replay reads strictly past the checkpoint
            // (ReplayPartitionAsync passes fromExclusive = checkpoint), so the
            // FIRST offset this leaf still needs is checkpoint + 1; the entry AT
            // the checkpoint is already applied and harmless to lose. tail is the
            // oldest still-readable offset (ICommitLogReader.GetTailOffsetAsync).
            // When tail == checkpoint + 1 only the already-applied prefix was
            // trimmed and the entire needed (checkpoint, head) window survives -
            // this is the legitimate "durable floor kept the live tail" shape
            // (issue #919), which must replay cleanly, not throw. Loss is real
            // only when the first needed offset itself fell off the log, i.e.
            // tail > checkpoint + 1. This guard and the fall-off-log detector's
            // WAL-trim trigger (LatticeFallOffLogDetector.ClassifyAsync) must use
            // the SAME exact boundary: the detector's SnapshotThenWal decision is
            // NOT a soft rebuild-policy hint - it throws LeafProjectionStaleException
            // below (the SnapshotThenWal/FullRebuild recovery paths are not yet
            // integrated). Before the coverage-gated WAL GC, the detector's looser
            // tail > checkpoint formula never bit because a snapshot-covered leaf
            // could not settle at tail == checkpoint + 1; now it can (the offset
            // floor trims the already-applied checkpoint entry once covered), so
            // the detector was aligned to tail > checkpoint + 1 to match this guard.
            // #7009: a leaf that starts from nothing asks as well, if a snapshot once covered
            // the partition.
            var coldOverCheckpoint = checkpointOverride < persistedCheckpoint && persistedCheckpoint >= 0;
            if (coldOverCheckpoint || checkpoint < 0)
            {
                var held = NeedsWholeLog(partition) ? checkpoint : Math.Max(checkpoint, persistedCheckpoint);
                var readFrom = await ThrowIfRecordsAreMissingAsync(treeId, partition, held, cancellationToken);
                if (readFrom > held)
                    perPartitionMaxScanned[partition] = checkpoint = readFrom;
            }

            if (coldOverCheckpoint)
            {
                // Residual liveness signal (#1542). Reaching here means this
                // partition is a genuine cold rebuild over a pre-existing durable
                // checkpoint (persistedCheckpoint >= 0) whose full prefix still
                // survives in the readable WAL - the guard above ruled out a
                // fallen-off prefix, and no snapshot rehydrated (step 0.5 chose
                // the -1 override only when the cache started empty and
                // unhydrated). The replay below therefore reconstructs the entire
                // readable window into the cache, so the cache faithfully holds
                // the checkpointed prefix and a graceful-deactivation capture may
                // safely stamp coverage. This closes the gap #1537 leaves for an
                // already-converged, snapshot-less leaf (checkpoint already at
                // head, so no forward advance sets _checkpointAdvancedThisActivation)
                // that would otherwise hold its Zero block pin - and its shared
                // WAL - forever. A brand-new leaf has no pre-existing checkpoint
                // (GetPersistedCheckpointForPartition reports an unassigned 0 as
                // -1, issue #2703), never enters this block, and so its
                // foreground writes are never auto-covered on deactivation. A
                // durably recorded checkpoint of 0 is a real one (issue #4433).
                _cacheRebuiltFromWalStartThisActivation = true;
            }

#if LATTICE_DIAG
            DiagSink.Write($"[DIAG replay-enter] gid={context.GrainId} treeId={treeId} partition={partition} shardIndex={state.State.ShardIndex} " +
                $"low='{state.State.LowKeyInclusive ?? "<null>"}' high='{state.State.HighKeyExclusive ?? "<null>"}' " +
                $"checkpoint={checkpoint} entryCount={Cache.Count}");
#endif

            // A head the sweep probed at or below the checkpoint leaves nothing to
            // read: ReplayPartitionAsync returns before its first read, on the same
            // test, and the window the warm proof below would check is empty.
            var windowEmpty = probedHead is { } sweptHead && readCap.HeadFor(partition, sweptHead) - 1 <= checkpoint;

            // Nor does a warm activation replay ask the fall-off detector about an
            // empty window (issue #6166). Its verdicts guard a read this partition will
            // not make: the window holds no offset the replay could have lost, and a
            // later record past the probed head is read - and classified - by the
            // replay that reads it. The detector reads the partition's tail, an
            // exclusive storage round trip on the WAL shard grain every leaf of the
            // tree shares, so asking it here queued every first-touch activation after
            // a seed behind one such read per leaf per partition. The SnapshotPending
            // advisory it could still raise needs a checkpoint near the tail, which a
            // checkpoint at the head is not.
            //
            // A drive (starvation, coverage-lag, cut-backlog) skips on the same terms
            // once the UNCAPPED probed head is at or below the checkpoint. The
            // detector's only fatal verdict is tail > checkpoint + 1, and the tail
            // never passes the head, so with head - 1 <= checkpoint it cannot latch a
            // stale verdict, and the warm rescue it would lead to declines on that
            // same bound anyway. Asking cost one tail read per partition while the
            // drive held a replay permit: after a silo loss, owed-nothing drives held
            // the surviving silo's permits for tens of seconds on these reads, the
            // permit queue saturated, and foreground writes were refused (#6787). The
            // capped head is not enough for a drive: a read cap can hide a head the
            // detector still sees. Activation passes keep their own rule above: their
            // classification also arms the SnapshotPending advisory. A single-partition
            // sweep probes no head, so a drive probes it here instead and hands it to
            // ReplayPartitionAsync, which would otherwise probe it itself: the call
            // moves, it is not added.
            var isDrive = activationCut == ActivationCut.None;
            var partitionHead = probedHead;
            if (partitionHead is null && isDrive && detector is not null && checkpointOverride is null)
            {
                ThrowIfReplayCoordinatorWithdrawn();
                partitionHead = await ReplaySliceReader.AwaitProviderReadAsync(
                    grainFactory.GetGrain<ILeafReplayCoordinatorGrain>($"{treeId}/{partition}")
                        .GetHeadOffsetAsync(cancellationToken),
                    cancellationToken);
            }

            var headAtCheckpoint = isDrive && partitionHead is { } rawHead && rawHead - 1 <= checkpoint;
            if (detector is not null
                && !(checkpointOverride is null
                    && ((windowEmpty && activationCut != ActivationCut.None) || headAtCheckpoint)))
            {
                var classifyStarted = census is null ? 0 : System.Diagnostics.Stopwatch.GetTimestamp();
                FallOffLogDecision decision;
                try
                {
                    decision = await detector.ClassifyAsync(
                        treeId,
                        partition,
                        checkpoint,
                        TimeSpan.Zero,
                        resolvedOptions,
                        cancellationToken);
                }
                catch (Exception fault) when (!isDrive && fault is not LatticeSaturatedException && !IsTransientReplayDependencyFault(fault))
                {
                    throw CreateOldestRecordUnknownRefusal(treeId, partition, fault);
                }

                census?.AddStep(ActivationReplayCensus.Step.Classify, classifyStarted);

                switch (decision)
                {
                    case FallOffLogDecision.TailReplay:
                        // NOTHING IS RETIRED HERE. Retirement is the other arm
                        // of the same decision that commits a report, and that
                        // decision is made on this leaf's applied-entry count
                        // in ReplayPartitionAsync (issue #2149). Retiring on
                        // the detector's verdict instead means retiring on the
                        // partition-wide gap, and the two quantities disagree
                        // over exactly one window - gap > budget while
                        // applied <= budget - in which the leaf is in budget,
                        // emits nothing, and yet keeps a stamp carrying up to
                        // an hour of accumulated backoff (#2100). Its next
                        // genuine fault then reports late. Splitting commit
                        // and retire across two quantities is what opened that
                        // window; they are kept on one quantity below.
                        break;
                    case FallOffLogDecision.SnapshotPending:
                        _activationSnapshotPending = true;
                        break;
                    case FallOffLogDecision.TailReplayOverBudget:
                        // A cost trigger fired (replay gap over
                        // MaxLeafReplayEntries, or projection age over
                        // LeafProjectionRetention) but the WAL still covers
                        // every offset this leaf needs, so the replay below
                        // converges to exactly the same projection. Replay
                        // regardless: a long activation is recoverable,
                        // refusing to activate is not (#1738).
                        //
                        // NOTHING IS WARNED OR METERED HERE (issue #2149).
                        // The gap trigger is expressed in partition-wide,
                        // pre-filter offsets while MaxLeafReplayEntries is a
                        // per-leaf, POST-filter budget, so warning here
                        // reported a quantity that was not this leaf's work:
                        // at the measured fan-out of ~1,350 leaves per
                        // partition it fired 19,639 times in 6.26 hours for
                        // leaves whose real work was one to two orders of
                        // magnitude BELOW budget. Both the warning and the
                        // LeafActivationOverBudgetReplays counter now live in
                        // ReplayPartitionAsync, where the entries this leaf
                        // actually applies are counted for free during the
                        // replay that is happening anyway.
                        //
                        // NOTHING IS ELECTED HERE EITHER (issue #2291). This
                        // arm used to raise an over-budget CANDIDATE that gated
                        // the stall check in ReplayPartitionAsync. Doing so
                        // conjoined a partition-wide quantity onto a per-leaf
                        // convergence fault, which made that fault unreportable
                        // on any partition shallower than MaxLeafReplayEntries -
                        // see the STALL (FAULT) CHECK there for why no budget
                        // value could have closed that blind spot.
                        break;
                    case FallOffLogDecision.SnapshotThenWal:
                    case FallOffLogDecision.FullRebuildFromWal:
                    case FallOffLogDecision.Fail:
                    default:
                        var readFrom = await ThrowIfRecordsAreMissingAsync(treeId, partition, checkpoint, cancellationToken);
                        if (readFrom > checkpoint)
                        {
                            perPartitionMaxScanned[partition] = checkpoint = readFrom;
                            break;
                        }

                        _lastStaleReplayPartition = partition;
                        throw new LeafProjectionStaleException(
                            $"Leaf projection for tree '{treeId}' partition {partition} cannot be recovered " +
                            $"from the WAL alone (decision={decision}, persistedCheckpoint={checkpoint}): the " +
                            "write-ahead log has been trimmed past an offset this leaf still needs and no " +
                            "covering snapshot is available, so replaying the surviving suffix would rebuild " +
                            "the leaf over the lost prefix. Snapshot-then-WAL and full-rebuild recovery paths " +
                            "are not yet integrated; operator-driven rebuild is required.");
                }
            }

            if (!windowEmpty && replayOwnership is null)
            {
                census?.Lap(ActivationReplayCensus.Phase.Partitions);
                replayOwnership = LeafReplayOwnership.Capture(state.State, _mapOfReading = await ResolveReplayShardMapAsync(treeId, isOpening: !isDrive));
                census?.Lap(ActivationReplayCensus.Phase.ShardMap);
            }

            // Issue #6979: a single-partition tree's sweep probes no head, and a faulted probe
            // leaves none, so an opening leaf takes its cut here, where ReplayPartitionAsync
            // would have probed the head.
            var replayCut = sweptCut;
            if (partitionHead is null && !isDrive)
            {
                ThrowIfReplayCoordinatorWithdrawn();
                replayCut = await ReplaySliceReader.AwaitProviderReadAsync(
                    ProbeReplayHeadAsync(treeId, partition, atActivation: true, cancellationToken), cancellationToken);
                partitionHead = replayCut.Head;
                ThrowIfPositionIsBeyondTheLog(partition, partitionCount, replayCut);
            }

            if (!windowEmpty)
                NoteReplayStart(partition, partitionCount, checkpoint);

            var partitionCallStarted = census is null ? 0 : System.Diagnostics.Stopwatch.GetTimestamp();
            var (advanced, maxScanned) = await ReplayPartitionAsync(treeId, partition, checkpoint, projection, deferredTerminals, deferredOffsets, partitionsAbsorbed == partitionCount - 1 && !isReadOn, replayOwnership ?? default, resolvedOptions.WalReplayMaxRecordsPerTurn,             resolvedOptions.MaxDurableUnresolvedReplayWork, partitionHead, resolvedOptions.MaxLeafReplayEntries, readCap, cancellationToken);
            census?.AddStep(ActivationReplayCensus.Step.PartitionCall, partitionCallStarted);
            partitionsAbsorbed++;
            if (advanced)
                anyAdvanced = true;
            if (maxScanned > perPartitionMaxScanned[partition])
                perPartitionMaxScanned[partition] = maxScanned;
            NotePass(partition, partitionCount, maxScanned, replayOwnership?.Map, judgedFrom);
            census?.AddRead(maxScanned - checkpoint);

            // Issue #6979. Inside the sweep, so that the partition absorbed last still finds
            // every other partition's prepares and range-delete targets when it drains in
            // place. A capped pass is followed by one to the head, which does this instead.
            if (!isDrive && !readCap.IsSet)
            {
                NoteReadOwedAboveGap(partition, partitionCount, replayCut);
                if (replayCut.HighestStored > perPartitionMaxScanned[partition])
                {
                    replayOwnership ??= LeafReplayOwnership.Capture(state.State, _mapOfReading = await ResolveReplayShardMapAsync(treeId, isOpening: true));
                    if (await ReplaySettledAboveGapAsync(
                        treeId, partition, perPartitionMaxScanned[partition] + 1, replayCut, replayOwnership.Value, deferredTerminals, resolvedOptions, cancellationToken))
                        NotePass(partition, partitionCount, replayCut.HighestStored.Value, replayOwnership.Value.Map, judgedFrom);
                }
            }
            else if (readCap.ReadsAboveGap && _readOwedAboveGap is { } owed && partition < owed.Length
                && owed[partition] > perPartitionMaxScanned[partition])
            {
                // Issue #7097: what has settled above the gap since the leaf opened.
                var cut = await ReplaySliceReader.AwaitProviderReadAsync(
                    ProbeReplayHeadAsync(treeId, partition, atActivation: true, cancellationToken), cancellationToken);
                _owedReadIncomplete |= cut.HighestStored is null;
                var through = Math.Min(cut.HighestStored ?? -1, owed[partition]);
                if (through > perPartitionMaxScanned[partition])
                {
                    replayOwnership ??= LeafReplayOwnership.Capture(state.State, _mapOfReading = await ResolveReplayShardMapAsync(treeId));
                    if (IsMergedInto(replayOwnership.Value.Map))
                    {
                        _owedReadIncomplete = true;
                    }
                    else
                    {
                        _owedReadIncomplete |= !await ReplaySettledAboveGapAsync(
                            treeId, partition, perPartitionMaxScanned[partition] + 1, cut with { HighestStored = through }, replayOwnership.Value, deferredTerminals, resolvedOptions, cancellationToken);
                    }
                }
            }

            // The warm-cache proof needs this partition's window read whole, and
            // a filtered replay (issue #3565) cannot show that by density: its
            // slices skip other owners' records by design, so ReplayPartitionAsync
            // checks only that offsets ascend. A trim only ever removes a prefix,
            // so nothing in the window was lost exactly when the oldest readable
            // offset, taken now the read is done, is still at or below the first
            // offset the window needed - the boundary the cold-replay guard above
            // uses for the same question.
            if (warmReplayProven && !_warmCacheReplayFailed && !windowEmpty && replayOwnership is { Filter.IsUnbounded: false })
            {
                var warmProofStarted = census is null ? 0 : System.Diagnostics.Stopwatch.GetTimestamp();
                var floor = await ReplaySliceReader.AwaitProviderReadAsync(
                    grainFactory.GetGrain<ILeafReplayCoordinatorGrain>($"{treeId}/{partition}")
                        .GetTailOffsetAsync(cancellationToken), cancellationToken);
                census?.AddStep(ActivationReplayCensus.Step.WarmProof, warmProofStarted);
                if (floor > checkpoint + 1)
                    _warmCacheReplayFailed = true;
            }
        }

        await FinishReplayReadsAsync(cancellationToken);
        census?.Lap(ActivationReplayCensus.Phase.Partitions);

        // Pass 2: drain every deferred saga terminal (and DeleteRange
        // tombstone) in arrival order across partitions. By this
        // point pass 1 has fully populated every saga's pending bucket
        // in _pendingTx and every Set/Delete is in the Cache, so each
        // terminal's ApplyTxCommit / ApplyTxAbort observes the
        // complete prepared-mutation set and each range-tombstone's
        // ApplyDeleteRange iterates the full pre-tombstone Cache.
        // Between a range delete and a batch's commit over the same keys
        // neither the partitions nor the stamps say which the leaf applied
        // first. A range delete that recorded it goes first and settles it
        // (issue #7006, see InApplyOrder); one from an older build is applied
        // as it is read.
        //
        // Each drained terminal is struck off the deferred ledger and its
        // partition's now-recovered ceiling is flushed immediately (issue
        // #1831). The drain is cheap per terminal but the list can be long, so
        // banking the recovered prefix as it shrinks means a teardown during
        // pass 2 keeps the progress the drain has already earned instead of
        // discarding all of it. Both safety clamps still bound every flush:
        // the ceiling stays below the next unresolved deferred offset in that
        // partition and below any unresolved prepare in it.
        // A range delete that another shard has logged goes by the map (IsOutOfReach), and a leaf that found nothing new to read has not asked for it.
        if (_mapOfReading is null && deferredTerminals.Exists(held => held.Mutation.Kind == MutationKind.DeleteRange && IsOtherShards(held.Mutation)))
            _mapOfReading = await ResolveReplayShardMapAsync(treeId);
        _commitsRead = [.. deferredTerminals.Where(static read => read.Mutation.Kind == MutationKind.TxCommit).Select(static read => read.Mutation.TransactionId)];
        foreach (var terminal in isReadOn ? [] : InApplyOrder(deferredTerminals))
        {
            cancellationToken.ThrowIfCancellationRequested();

            using (LatticeApplyOffsetContext.BeginScope(terminal.Partition, terminal.Offset))
            {
                await ApplyReplayMutationAsync(terminal.Mutation);
            }

            deferredOffsets.Resolve(terminal.Partition, terminal.Offset);
            ResolveUnresolvedReplayWork(terminal.Partition, terminal.Offset);
            if (openingReport is not null)
                openingReport.Applied++;
            if (await TryFlushRecoveredCeilingAsync(
                terminal.Partition,
                perPartitionMaxScanned[terminal.Partition],
                deferredOffsets,
                projection,
                cancellationToken))
            {
                anyAdvanced = true;
            }
        }

        // Pass 2.5 (issue #2190). Self-terminalise any saga prepare still
        // resident after the deferred terminals drained whose saga the registry
        // has already decided but whose terminal never reached this leaf. This
        // lands the decision locally through ApplyTxCommit / ApplyTxAbort, so the
        // prepare's clamp on the flush ceiling lifts as a consequence of the
        // effect landing and the final reconciliation below can bank the freed
        // prefix instead of the leaf re-reading the same window on every future
        // activation. A prepare the registry has not decided - or whose decision
        // has aged out of retention - is left resident and still clamps, exactly
        // as before.
        if (!isReadOn)
        {
            await ForgetRestoredPreparesOfOtherOwnersAsync(treeId);
            await SelfTerminaliseResolvedPreparesAsync(cancellationToken);
            NoteDoubtsBesideGap();
            await SettleBeforeDecidedDeletesElsewhereAsync();
            DoubtEndWithoutWitness();
            await JoinStagedValuesOverMissingChangesAsync();
        }

        _stampsBeforeEarlyCommits = null;
        _changesRemovedByBatches = null;
        _commitsRead = null;
        _endsOfPlainValues = null;
        _mapOfReading = null;
        _changedByOtherShards = null;
        _ownPartsOfRows = null;
        if (!isReadOn)
            SettleLateChangesOnceRead(opens: !_replayBarrierSatisfied);

        // Final reconciliation: every pending-tx clamp has lifted now
        // that the terminals have drained, so the per-partition
        // checkpoint can advance to the highest offset scanned during
        // pass 1, including entries skipped as another leaf's work
        // (#2270). Without this step, a partition whose
        // pass-1 SetCheckpointOffsetAsync was clamped behind an
        // unresolved prepare (whose terminal would later land in
        // pass 2) would stay at the clamped offset forever, even
        // after the terminal drained its pending bucket - the next
        // activation would needlessly re-replay the prefix that was
        // already absorbed into the Cache.
        for (var partition = 0; partition < partitionCount; partition++)
        {
            // An end that is left, and that the ledger had no room for, is read again.
            var maxScanned = Math.Min(perPartitionMaxScanned[partition], deferredOffsets.MinUnresolved(partition) - 1);
            if (maxScanned <= GetPersistedCheckpointForPartition(partition))
                continue;
            using (LatticeApplyOffsetContext.BeginScope(partition, maxScanned))
            {
                var current = GetCurrentCheckpointForPartition(partition);
                if (maxScanned > current)
                {
                    await StoreOrGoOnAsync(() => projection.SetCheckpointOffsetAsync(maxScanned, cancellationToken));
                    anyAdvanced = true;
                }
            }
        }

        // Issue #5851 (O3a). The incremental banks above persisted on the interval alone,
        // so an advance they recorded in memory may still be pending. A catch-up banks it
        // once, here at its end, under the ordinary coalescing predicate - the one the
        // coverage-lag tick also applies - so a catch-up that moved a full entry threshold
        // persists now, and a shorter one stays pending exactly as it did before.
        if (IsResidualPendingCheckpointPersistDue(await GetOptionsAsync()))
        {
            await StoreOrGoOnAsync(() => projection.FlushCheckpointAsync(cancellationToken));
        }

        if (warmReplayProven && !_warmCacheTopologyChanged && _warmCacheHydrations == 1
            && !_warmCacheReplayFailed && _warmCacheReplaysInFlight == 1)
            _warmCacheProvenOffsets = perPartitionMaxScanned;
        OpenAgainIfEndWasRead();
        return (anyAdvanced, readCap.IsSet);
    }

    /// <summary>
    /// Mutation deferred during pass 1 of the activation-time replay
    /// to be applied in pass 2 once every partition's per-key Set /
    /// Delete entries have been absorbed into the leaf's Cache and
    /// every prepare into <c>_pendingTx</c>. Covers the two mutation
    /// shapes whose apply semantics depend on the global per-shard
    /// state being fully reconstructed:
    /// <para>
    ///     <see cref="MutationKind.TxCommit"/> /
    ///     <see cref="MutationKind.TxAbort"/> - the saga's per-key
    ///     prepares fan out across multiple WAL partitions while the
    ///     terminal lands in a single (shard-routed) partition. Per-
    ///     partition independent replay would observe the terminal
    ///     before some of its prepares had been absorbed into
    ///     <c>_pendingTx</c>, so the terminal's <c>ApplyTxCommit</c>
    ///     would drain an incomplete bucket and the late-arriving
    ///     prepares would be added to <c>_pendingTx</c> after the
    ///     <c>_recentlyTerminal</c> dedup had already accepted the
    ///     txid - leaving the late prepares stranded and silently
    ///     invisible.
    /// </para>
    /// <para>
    ///     <see cref="MutationKind.DeleteRange"/> - the tombstone
    ///     mutation iterates the leaf's Cache at apply time to
    ///     tombstone every in-range key. A range tombstone in
    ///     partition <c>P_t</c> whose target Set entries live in
    ///     partition <c>P_s</c> would see an empty Cache during
    ///     pass 1 (when partition <c>P_t</c> happens to replay
    ///     before partition <c>P_s</c>), tombstone nothing, and let
    ///     the Sets in <c>P_s</c> become visible. Deferring to pass 2
    ///     restores the tombstone-after-its-targets ordering invariant.
    /// </para>
    /// <para>
    ///     Both rationales are about entries in OTHER partitions that pass 1
    ///     has not absorbed yet, so both lapse once every other partition has
    ///     been fully absorbed: every prepare is then in <c>_pendingTx</c> and
    ///     every range-delete target is in the Cache, and the entries above the
    ///     terminal in its own partition were appended after it, so they are
    ///     not dependencies. Pass 1 therefore applies such a mutation in place
    ///     rather than deferring it (issue #1831), which keeps the incremental
    ///     flush ceiling moving for the remainder of the scan. The atomicity
    ///     contract above is unchanged: a terminal is only ever applied when
    ///     its complete prepared-mutation set is already reconstructed.
    /// </para>
    /// </summary>
    private readonly record struct DeferredTerminal(
        int Partition,
        long Offset,
        LatticeMutation Mutation);

    /// <summary>
    /// The minimum interval between over-budget replay warnings for one
    /// (tree, leaf, partition). Chosen so a cold start reports each replaying
    /// leaf partition roughly once a minute rather than once per re-activation
    /// attempt. This is the interval for a key's <b>second</b> line; each
    /// subsequent line for the same key doubles it, up to
    /// <see cref="OverBudgetLogIntervalCeiling"/>.
    /// </summary>
    internal static readonly TimeSpan OverBudgetLogInterval = TimeSpan.FromMinutes(1);

    /// <summary>
    /// Upper bound on the backed-off per-key interval. A leaf partition that
    /// keeps replaying over budget still reports periodically, because the
    /// warning's own fault criterion ("a checkpoint that does NOT advance
    /// across repeats for the SAME leaf is a fault") needs at least two
    /// comparable lines. Backoff makes those lines rarer, never absent, and a
    /// wider gap between them makes a non-advancing checkpoint more conclusive
    /// rather than less.
    /// </summary>
    internal static readonly TimeSpan OverBudgetLogIntervalCeiling = TimeSpan.FromHours(1);

    /// <summary>
    /// The most detail lines one tree may emit in a single
    /// <see cref="OverBudgetLogInterval"/> window, over and above the
    /// first-ever line for a leaf partition, which is never withheld.
    /// <para>
    /// This is the aggregate bound the per-key throttle alone cannot provide.
    /// A per-key throttle bounds each <i>key</i>, but a tree with L leaves and
    /// P WAL partitions has L x P keys, so the total was bounded only by the
    /// size of the tree: on one deployment this single warning was 12,364 of
    /// 26,800 container log lines (46 percent), rolling away the older entries
    /// that were the evidence needed to diagnose the condition producing it
    /// (issue #2100). With this cap the sustained cost of the warning is a
    /// constant per tree per window instead of a function of tree size.
    /// </para>
    /// </summary>
    internal const int OverBudgetDetailLogsPerTreeWindow = 8;

    /// <summary>
    /// Soft cap on <see cref="OverBudgetTreeWindows"/>, swept the same way and
    /// for the same reason as <see cref="OverBudgetLogStampCapacity"/>. Keyed
    /// by tree, so it is small in any ordinary deployment; the cap exists so a
    /// host that creates trees dynamically cannot grow a static map without
    /// bound.
    /// </summary>
    private const int OverBudgetTreeWindowCapacity = 256;

    /// <summary>
    /// How long a tree's window may be retained while it still owes a summary
    /// line before <see cref="PruneOverBudgetTreeWindows"/> drops it anyway.
    /// Without this bound a quiet tree's unreported tally pins its entry
    /// permanently, so the sweep frees nothing and the map grows with every
    /// distinct tree id the process ever sees.
    /// </summary>
    private static readonly TimeSpan OverBudgetTreeWindowRetention = OverBudgetLogIntervalCeiling;

    /// <summary>
    /// When <see cref="PruneOverBudgetLogStamps"/> last ran from the capacity
    /// trigger, or zero if it never has.
    /// </summary>
    private static long _overBudgetLogStampsSweptAtTicks;

    /// <summary>
    /// When <see cref="PruneOverBudgetTreeWindows"/> last ran from the capacity
    /// trigger, or zero if it never has.
    /// </summary>
    private static long _overBudgetTreeWindowsSweptAtTicks;

    /// <summary>
    /// Rate-limits a capacity sweep to at most once per
    /// <see cref="OverBudgetLogInterval"/>, and to one caller at a time.
    /// <para>
    /// A sweep is O(n) over its map, and the capacity trigger fires on every
    /// occurrence that misses while the map is at capacity - so without this
    /// guard a map that is legitimately full turns every novel key into a full
    /// scan. That is the same shape of defect as the log volume this whole gate
    /// exists to bound: work proportional to the size of the deployment on the
    /// path that is supposed to be bounding it.
    /// </para>
    /// </summary>
    /// <param name="lastSweptAtTicks">The sweep's own last-run timestamp field.</param>
    /// <param name="now">The timestamp the calling check is evaluated at.</param>
    /// <returns><see langword="true"/> when this caller should run the sweep.</returns>
    private static bool TryEnterCapacitySweep(ref long lastSweptAtTicks, long now)
    {
        var last = Interlocked.Read(ref lastSweptAtTicks);
        if (last != 0 && Stopwatch.GetElapsedTime(last, now) < OverBudgetLogInterval)
        {
            return false;
        }

        // Losing the swap means another caller is sweeping right now, which is
        // as good as having swept: the sweep is opportunistic housekeeping, not
        // an admission gate.
        return Interlocked.CompareExchange(ref lastSweptAtTicks, now, last) == last;
    }

    /// <summary>
    /// Soft cap on <see cref="OverBudgetLogStamps"/>. Reaching it triggers an
    /// opportunistic sweep that <b>retires</b> entries whose own backed-off
    /// interval has already elapsed and drops entries that have been retired
    /// for longer than <see cref="OverBudgetLogStampRetention"/>. The cap is a
    /// bound on retained keys, not a hard admission limit - a burst of more
    /// than this many distinct leaf partitions inside one interval is allowed
    /// to exceed it rather than silently losing suppression for the overflow.
    /// </summary>
    private const int OverBudgetLogStampCapacity = 4096;

    /// <summary>
    /// How long a retired stamp (see <see cref="OverBudgetLogStamp"/>) is kept
    /// after the key's last line, purely to deny that key the novelty exemption
    /// in <see cref="ClassifyOverBudgetReplayLog(string, string, int, long)"/>.
    /// <para>
    /// This is what makes novelty a durable property rather than an artefact of
    /// the sweep. Before it, <c>firstEver</c> meant only "no stamp exists", and
    /// <see cref="PruneOverBudgetLogStamps"/> deletes stamps for capacity - so
    /// at the scale this bound exists for, where the map sits at capacity and
    /// churns, an evicted key re-entered cap-exempt on its next occurrence and
    /// a one-time novel burst became a recurring one whose volume again scaled
    /// with the size of the tree. Retiring rather than deleting keeps the key's
    /// identity for a bounded window, so only a key that has genuinely been
    /// silent for the whole retention is treated as novel again - which is also
    /// the correct reading: a fresh run of the condition after that long a gap
    /// is a new report, not a repeat.
    /// </para>
    /// </summary>
    private static readonly TimeSpan OverBudgetLogStampRetention = OverBudgetLogIntervalCeiling;

    /// <summary>
    /// Last-logged timestamps for the over-budget replay warning, keyed by tree,
    /// leaf, and WAL partition. Static because the point is to suppress across
    /// the repeated ACTIVATIONS of the same leaf - per-activation state would
    /// reset every time and suppress nothing.
    /// <para>
    /// The leaf id is part of the key (issue #2023). Without it the key was
    /// (tree, WAL partition), which is <b>not</b> a leaf: the partition ordinal
    /// is iterated <c>[0, WalPartitions)</c> inside every leaf's activation, so
    /// the first leaf to trip the budget suppressed the warning for every other
    /// leaf in that tree and partition for a full minute.
    /// </para>
    /// <para>
    /// Growth is bounded by the number of distinct (tree, leaf, partition)
    /// triples that trip the budget within one backed-off interval, not by the
    /// leaf count and not by the attempt count, because
    /// <see cref="ShouldLogOverBudgetReplay(string, string, int)"/>
    /// sweeps entries whose interval has elapsed once the map reaches
    /// <see cref="OverBudgetLogStampCapacity"/>.
    /// </para>
    /// </summary>
    private static readonly ConcurrentDictionary<(string TreeId, string LeafId, int Partition), OverBudgetLogStamp> OverBudgetLogStamps = new();

    /// <summary>
    /// When a leaf partition last reported replaying over budget, and how many
    /// times it has reported in the current run of the condition.
    /// <para>
    /// The count drives the per-key backoff. It is what turns a permanently
    /// replaying leaf partition from a fixed one-line-per-minute cost into a
    /// decaying one, so a condition that persists for hours costs
    /// logarithmically many lines rather than linearly many.
    /// </para>
    /// <para>
    /// A count of zero means the stamp is <b>retired</b>: the key has reported
    /// before but is no longer suppressing anything, either because its own
    /// interval aged out under <see cref="PruneOverBudgetLogStamps"/> or
    /// because the leaf activated within budget again
    /// (<see cref="RetireOverBudgetLogStamp"/>). A retired stamp is due
    /// immediately, so backoff decays rather than being carried into a new run
    /// of the condition, and it still denies the key the novelty exemption
    /// until it is dropped after <see cref="OverBudgetLogStampRetention"/>.
    /// </para>
    /// </summary>
    /// <param name="LoggedAtTicks">
    /// The <see cref="Stopwatch.GetTimestamp"/> reading at which this key last
    /// emitted a line.
    /// </param>
    /// <param name="ConsecutiveLogs">
    /// How many lines this key has emitted in the current run of the condition,
    /// counting from its first-ever one, or zero when the stamp is retired.
    /// Incremented only when a detail line is actually emitted, so a line the
    /// aggregate cap withheld does not advance the backoff.
    /// </param>
    private readonly record struct OverBudgetLogStamp(long LoggedAtTicks, int ConsecutiveLogs);

    /// <summary>
    /// The aggregate detail-line budget for one tree, and the accounting for
    /// the lines that budget withheld. Mutable and guarded by locking the
    /// instance itself, because the roll-and-decide has to be one step: two
    /// activations racing on a plain interlocked counter could each conclude it
    /// had opened the window and both reset the suppressed count, losing the
    /// summary the reset exists to report.
    /// </summary>
    private sealed class OverBudgetTreeWindow
    {
        /// <summary>The <see cref="Stopwatch.GetTimestamp"/> reading the current window opened at.</summary>
        public long WindowStartedAtTicks;

        /// <summary>Detail lines already emitted for this tree in the current window.</summary>
        public int DetailsLogged;

        /// <summary>Detail lines the aggregate cap withheld in the current window.</summary>
        public int Suppressed;

        /// <summary>
        /// Set under this instance's own lock when
        /// <see cref="PruneOverBudgetTreeWindows"/> evicts it, so a caller that
        /// took this instance from <see cref="OverBudgetTreeWindows"/> just
        /// before the sweep can see that it is no longer the tree's window and
        /// take a fresh one. Without it a tally accrued in that gap would be
        /// discarded and the tree's budget would silently reset.
        /// </summary>
        public bool Removed;
    }

    /// <summary>
    /// Per-tree aggregate detail-line budgets. Static for the same reason
    /// <see cref="OverBudgetLogStamps"/> is: the flood being bounded spans
    /// repeated activations, so per-activation state would reset every time and
    /// bound nothing.
    /// </summary>
    private static readonly ConcurrentDictionary<string, OverBudgetTreeWindow> OverBudgetTreeWindows = new();

    /// <summary>
    /// What the over-budget replay logging gate decided for one occurrence.
    /// </summary>
    /// <param name="LogDetail">
    /// <see langword="true"/> when the full per-leaf warning should be emitted.
    /// </param>
    /// <param name="SuppressedInClosedWindow">
    /// How many detail lines the aggregate cap withheld in the window that this
    /// occurrence just closed, or zero when no window closed or none were
    /// withheld. A positive value must be reported as a single summary line, so
    /// that capping is visible in the log rather than silent.
    /// </param>
    internal readonly record struct OverBudgetReplayLogDecision(bool LogDetail, int SuppressedInClosedWindow);

    /// <summary>
    /// True when the over-budget replay warning for this leaf partition is due
    /// again. Suppression is deliberately best-effort under races: two silos may
    /// each emit one line, which is fine - the goal is to stop a re-activation
    /// storm flooding the log, not to guarantee exactly-once logging. The metric
    /// remains the exact count. Internal so the suppression itself is testable
    /// rather than only observable through log output.
    /// </summary>
    /// <param name="treeId">The tree the leaf belongs to.</param>
    /// <param name="leafId">
    /// The leaf's grain id. Load-bearing: it is what makes successive warnings
    /// comparable, so an operator can evaluate the "checkpoint does not advance"
    /// fault criterion the warning states (issue #2023).
    /// </param>
    /// <param name="partition">The WAL partition ordinal being replayed.</param>
    /// <returns><see langword="true"/> when the warning should be emitted.</returns>
    internal static bool ShouldLogOverBudgetReplay(string treeId, string leafId, int partition)
    {
        var key = (treeId, leafId, partition);
        var now = Stopwatch.GetTimestamp();

        if (!TryReserveOverBudgetReplayLog(key, now, out var observed, out var firstEver))
        {
            return false;
        }

        // The single-tier entry point has no aggregate cap to consult, so the
        // line it reserves is always emitted and the stamp is committed here.
        return firstEver || TryCommitOverBudgetLogStamp(key, observed, now);
    }

    /// <summary>
    /// Throttle stamps for the stalled-replay FAULT warning, kept in a map of
    /// their own rather than sharing <see cref="OverBudgetLogStamps"/>.
    /// <para>
    /// Separation is load-bearing (issue #2149). The cost warning and the fault
    /// warning are keyed identically, so a shared map would let a cost line for
    /// a leaf swallow the fault line for the same leaf for a whole
    /// <see cref="OverBudgetLogInterval"/> - silencing the only signal that
    /// found the livelocked leaf of issue #2165, which was 0.25% of warnings in
    /// one measurement window and 59% in the next. Two maps cost one dictionary
    /// and make the fault line unsuppressible by cost noise.
    /// </para>
    /// </summary>
    private static readonly ConcurrentDictionary<(string TreeId, string LeafId, int Partition), long> StalledReplayLogStamps = new();

    /// <summary>
    /// True when the stalled-replay fault warning for this leaf partition is due
    /// again. Throttled on the same interval as the cost warning but through an
    /// independent stamp map, so cost noise can never suppress a fault.
    /// </summary>
    /// <param name="treeId">The tree the leaf belongs to.</param>
    /// <param name="leafId">The leaf's grain id.</param>
    /// <param name="partition">The WAL partition ordinal being replayed.</param>
    /// <returns><see langword="true"/> when the warning should be emitted.</returns>
    internal static bool ShouldLogStalledReplay(string treeId, string leafId, int partition)
        => ShouldLogThrottled(StalledReplayLogStamps, treeId, leafId, partition);

    /// <summary>
    /// Shared body of the per-(tree, leaf, partition) log throttles. Suppression
    /// is deliberately best-effort under races: two silos may each emit one
    /// line, which is fine - the goal is to stop a re-activation storm flooding
    /// the log, not to guarantee exactly-once logging.
    /// </summary>
    /// <param name="stamps">The stamp map to evaluate and update.</param>
    /// <param name="treeId">The tree the leaf belongs to.</param>
    /// <param name="leafId">The leaf's grain id.</param>
    /// <param name="partition">The WAL partition ordinal being replayed.</param>
    /// <returns><see langword="true"/> when the warning should be emitted.</returns>
    private static bool ShouldLogThrottled(
        ConcurrentDictionary<(string TreeId, string LeafId, int Partition), long> stamps,
        string treeId,
        string leafId,
        int partition)
    {
        var now = Stopwatch.GetTimestamp();
        var key = (treeId, leafId, partition);
        if (!stamps.TryGetValue(key, out var last))
        {
            if (stamps.Count >= OverBudgetLogStampCapacity)
            {
                PruneLogStamps(stamps, now);
            }

            return stamps.TryAdd(key, now);
        }

        if (Stopwatch.GetElapsedTime(last, now) < OverBudgetLogInterval)
        {
            return false;
        }

        return stamps.TryUpdate(key, now, last);
    }

    /// <summary>
    /// Drops every stamp that has already aged past
    /// <see cref="OverBudgetLogInterval"/>. Such an entry would permit the
    /// next warning anyway, so removing it is semantically free - it keeps the
    /// map's retained size tracking the leaf partitions that are currently
    /// tripping the condition rather than every leaf that ever did.
    /// </summary>
    /// <param name="stamps">The stamp map to prune.</param>
    /// <param name="now">The timestamp the calling check is evaluated at.</param>
    private static void PruneLogStamps(
        ConcurrentDictionary<(string TreeId, string LeafId, int Partition), long> stamps,
        long now)
    {
        foreach (var stamp in stamps)
        {
            if (Stopwatch.GetElapsedTime(stamp.Value, now) >= OverBudgetLogInterval)
            {
                stamps.TryRemove(stamp);
            }
        }
    }

    /// <summary>
    /// Retires the stamp for a leaf partition that has just activated
    /// <b>within</b> budget, so the next run of the condition starts from the
    /// base interval instead of inheriting an hour of accumulated backoff.
    /// <para>
    /// Retiring rather than removing is deliberate. Removing would make the key
    /// look novel again, and a novel key is exempt from the aggregate cap, so a
    /// leaf that flapped in and out of budget could re-enter cap-exempt on every
    /// cycle - the exact defect
    /// <see cref="OverBudgetLogStampRetention"/> exists to prevent. A retired
    /// stamp is due immediately, so the regression is still reported promptly;
    /// it simply counts as a repeat rather than a first report, which is what it
    /// is.
    /// </para>
    /// </summary>
    /// <param name="treeId">The tree the leaf belongs to.</param>
    /// <param name="leafId">The leaf's grain id.</param>
    /// <param name="partition">The WAL partition ordinal that replayed in budget.</param>
    internal static void RetireOverBudgetLogStamp(string treeId, string leafId, int partition)
    {
        var key = (treeId, leafId, partition);
        if (OverBudgetLogStamps.TryGetValue(key, out var last) && last.ConsecutiveLogs != 0)
        {
            OverBudgetLogStamps.TryUpdate(key, last with { ConsecutiveLogs = 0 }, last);
        }
    }

    /// <summary>
    /// Peeks whether the per-key throttle would allow a line for this key,
    /// <b>without</b> committing the stamp that starts its next backoff.
    /// <para>
    /// The split is load-bearing. The aggregate cap runs after this check and
    /// may still withhold the line, and a key that emitted nothing must not pay
    /// the backoff penalty for it: on a tree with a thousand replaying leaf
    /// partitions, committing here drove every key to the one-hour ceiling
    /// within a handful of rounds while only
    /// <see cref="OverBudgetDetailLogsPerTreeWindow"/> lines an interval were
    /// emitted for the whole tree, so a specific livelocked leaf was named
    /// roughly once ever. That defeats the warning's own fault criterion, which
    /// needs two comparable lines for the SAME leaf. With the commit deferred to
    /// <see cref="TryCommitOverBudgetLogStamp"/>, capped keys genuinely stay due
    /// and rotate through the budget, and the cap alone bounds the volume.
    /// </para>
    /// <para>
    /// A genuinely novel key is the one exception: it is never withheld by the
    /// cap, so its line is certain and its stamp is added here. That also keeps
    /// the <see cref="ConcurrentDictionary{TKey, TValue}.TryAdd"/> race the
    /// single-winner behaviour it has always had - the loser is covered by the
    /// winner's line.
    /// </para>
    /// </summary>
    /// <param name="key">The (tree, leaf, partition) triple being evaluated.</param>
    /// <param name="now">
    /// The <see cref="Stopwatch.GetTimestamp"/> reading to evaluate against.
    /// Passed in rather than read here so the throttle's time-dependent
    /// behaviour is testable without sleeping through a real interval.
    /// </param>
    /// <param name="observed">
    /// The stamp this decision was made against, to be presented back to
    /// <see cref="TryCommitOverBudgetLogStamp"/> as a compare-and-swap witness.
    /// Meaningless when <paramref name="firstEver"/> is <see langword="true"/>.
    /// </param>
    /// <param name="firstEver">
    /// Set to <see langword="true"/> when this key had no stamp at all, so the
    /// occurrence is genuinely novel rather than a repeat, and the stamp has
    /// already been committed. Load-bearing: a novel occurrence is exempt from
    /// the aggregate cap in
    /// <see cref="ClassifyOverBudgetReplayLog(string, string, int, long)"/>,
    /// because bounding volume must never cost the first report of a condition
    /// on a leaf that has not reported one before.
    /// </param>
    /// <returns><see langword="true"/> when a line is due for this key.</returns>
    private static bool TryReserveOverBudgetReplayLog(
        (string TreeId, string LeafId, int Partition) key,
        long now,
        out OverBudgetLogStamp observed,
        out bool firstEver)
    {
        if (!OverBudgetLogStamps.TryGetValue(key, out var last))
        {
            if (OverBudgetLogStamps.Count >= OverBudgetLogStampCapacity
                && TryEnterCapacitySweep(ref _overBudgetLogStampsSweptAtTicks, now))
            {
                PruneOverBudgetLogStamps(now);
            }

            observed = default;
            firstEver = OverBudgetLogStamps.TryAdd(key, new OverBudgetLogStamp(now, 1));
            if (firstEver)
            {
                return true;
            }

            // Lost the add race: the winner is emitting this key's first line,
            // so this occurrence is a repeat and is withheld by the throttle.
            return false;
        }

        observed = last;
        firstEver = false;

        // A retired stamp (count zero) is due immediately: it records only that
        // the key has been seen, not that it is suppressing.
        return last.ConsecutiveLogs == 0
            || Stopwatch.GetElapsedTime(last.LoggedAtTicks, now) >= OverBudgetLogIntervalFor(last.ConsecutiveLogs);
    }

    /// <summary>
    /// Commits the stamp for a line that is actually being emitted, advancing
    /// the key's backoff. Called only once the aggregate cap has agreed to the
    /// line, so a withheld occurrence leaves the stamp untouched and stays due.
    /// </summary>
    /// <param name="key">The (tree, leaf, partition) triple being emitted for.</param>
    /// <param name="observed">
    /// The stamp <see cref="TryReserveOverBudgetReplayLog"/> decided against,
    /// used as the compare-and-swap witness.
    /// </param>
    /// <param name="now">The timestamp the calling check is evaluated at.</param>
    /// <returns>
    /// <see langword="false"/> when the stamp moved underneath this occurrence,
    /// meaning a concurrent activation for the same key emitted the line
    /// instead. Suppression is deliberately best-effort under races, but losing
    /// the swap is precisely the signal that this occurrence is the duplicate.
    /// </returns>
    private static bool TryCommitOverBudgetLogStamp(
        (string TreeId, string LeafId, int Partition) key,
        OverBudgetLogStamp observed,
        long now)
    {
        // Saturate rather than wrap: the interval is already pinned to the
        // ceiling long before the count could overflow, so clamping costs
        // nothing and removes the overflow case entirely.
        var next = observed.ConsecutiveLogs < int.MaxValue ? observed.ConsecutiveLogs + 1 : observed.ConsecutiveLogs;
        return OverBudgetLogStamps.TryUpdate(key, new OverBudgetLogStamp(now, next), observed);
    }

    /// <summary>
    /// The backed-off interval a key must wait before reporting again, given
    /// how many times it has already reported. Doubles per line from
    /// <see cref="OverBudgetLogInterval"/> and saturates at
    /// <see cref="OverBudgetLogIntervalCeiling"/>.
    /// </summary>
    /// <param name="consecutiveLogs">Lines this key has emitted so far, at least 1.</param>
    /// <returns>The interval before the key's next line is due.</returns>
    private static TimeSpan OverBudgetLogIntervalFor(int consecutiveLogs)
    {
        // Cap the shift well before it could overflow the tick count; the
        // ceiling clamp below has taken over many doublings earlier anyway.
        var shift = Math.Min(Math.Max(consecutiveLogs - 1, 0), 16);
        var ticks = OverBudgetLogInterval.Ticks << shift;
        return ticks >= OverBudgetLogIntervalCeiling.Ticks
            ? OverBudgetLogIntervalCeiling
            : TimeSpan.FromTicks(ticks);
    }

    /// <summary>
    /// Decides whether one over-budget occurrence is logged in full, and
    /// whether a summary line is owed for a window that has just closed.
    /// <para>
    /// Two tiers. The per-key throttle above stops one leaf partition
    /// re-flooding across its own re-activations. This adds the aggregate bound
    /// that a per-key throttle structurally cannot provide, because a tree with
    /// L leaves and P partitions has L x P keys and so L x P times the per-key
    /// rate (issue #2100).
    /// </para>
    /// <para>
    /// <b>The novelty exemption is the load-bearing part.</b> A first-ever
    /// occurrence for a leaf partition always logs, whatever the aggregate
    /// budget says. Bounding volume by dropping first occurrences would make
    /// the log quiet by destroying exactly the signal the warning exists to
    /// carry, and this warning is currently the only field-visible evidence of
    /// the condition in issue #2098. Only <i>repeats</i> are ever withheld by
    /// the cap, and when they are, the count is reported as a summary line, so
    /// capping is not silent while the tree keeps replaying. That summary is
    /// carried by a later occurrence, so a tree's final withheld tally goes
    /// unreported; see <see cref="FlushClosedOverBudgetWindow"/>. The metric
    /// remains the exact census.
    /// </para>
    /// </summary>
    /// <param name="treeId">The tree the leaf belongs to.</param>
    /// <param name="leafId">The leaf's grain id.</param>
    /// <param name="partition">The WAL partition ordinal being replayed.</param>
    /// <returns>The logging decision for this occurrence.</returns>
    internal static OverBudgetReplayLogDecision ClassifyOverBudgetReplayLog(string treeId, string leafId, int partition)
        => ClassifyOverBudgetReplayLog(treeId, leafId, partition, Stopwatch.GetTimestamp());

    /// <summary>
    /// Decides whether one over-budget occurrence is logged in full, evaluated
    /// against an explicit timestamp.
    /// </summary>
    /// <param name="treeId">The tree the leaf belongs to.</param>
    /// <param name="leafId">The leaf's grain id.</param>
    /// <param name="partition">The WAL partition ordinal being replayed.</param>
    /// <param name="now">
    /// The <see cref="Stopwatch.GetTimestamp"/> reading to evaluate against.
    /// Passed in rather than read here so the window roll and the backoff are
    /// testable without sleeping through a real interval.
    /// </param>
    /// <returns>The logging decision for this occurrence.</returns>
    internal static OverBudgetReplayLogDecision ClassifyOverBudgetReplayLog(string treeId, string leafId, int partition, long now)
    {
        var key = (treeId, leafId, partition);
        if (!TryReserveOverBudgetReplayLog(key, now, out var observed, out var firstEver))
        {
            // Withheld by the per-key throttle, which is not the aggregate cap
            // and is not itself summarised: the exact census is the metric.
            //
            // This occurrence still flushes a summary the tree already owes.
            // Doing so here rather than only on the logging path matters: keys
            // the cap withheld keep their stamp, so they stay due and normally
            // flush the tally promptly, but every key that did log has backed
            // off. Without this, a tally could sit unreported behind those
            // backed-off keys, and a bound nobody is told about reads exactly
            // like the signal having been dropped.
            return new OverBudgetReplayLogDecision(false, FlushClosedOverBudgetWindow(treeId, now));
        }

        if (OverBudgetTreeWindows.Count >= OverBudgetTreeWindowCapacity
            && !OverBudgetTreeWindows.ContainsKey(treeId)
            && TryEnterCapacitySweep(ref _overBudgetTreeWindowsSweptAtTicks, now))
        {
            PruneOverBudgetTreeWindows(now);
        }

        while (true)
        {
            // The state-carrying overload with a static factory. A capturing
            // lambda here would allocate a closure on EVERY occurrence,
            // including ones the gate then withholds - a rate limiter that
            // allocates per occurrence on the path it exists to bound just
            // trades log volume for garbage.
            var window = OverBudgetTreeWindows.GetOrAdd(
                treeId,
                static (_, startedAt) => new OverBudgetTreeWindow { WindowStartedAtTicks = startedAt },
                now);

            lock (window)
            {
                // Evicted by the sweep between the lookup and the lock. The
                // instance is already out of the map, so a fresh GetOrAdd
                // cannot hand back the same one and this cannot spin.
                if (window.Removed)
                {
                    continue;
                }

                var suppressedInClosedWindow = RollWindowIfClosed(window, now);

                // Novel first, and unconditionally. A novel occurrence still
                // spends budget, so that a burst of new leaves crowds out
                // repeats rather than the other way round, but it is never
                // itself withheld.
                if (!firstEver && window.DetailsLogged >= OverBudgetDetailLogsPerTreeWindow)
                {
                    // Withheld by the cap. The stamp is deliberately left
                    // untouched, so this key stays due and takes a slot in a
                    // later window rather than backing off having said nothing.
                    window.Suppressed++;
                    return new OverBudgetReplayLogDecision(false, suppressedInClosedWindow);
                }

                // The line is going out, so the backoff may advance. A novel
                // key committed its stamp when it was added.
                if (!firstEver && !TryCommitOverBudgetLogStamp(key, observed, now))
                {
                    // A concurrent activation for the same key won the swap and
                    // is emitting the line. This occurrence is the duplicate: it
                    // neither logs nor counts as withheld by the cap.
                    return new OverBudgetReplayLogDecision(false, suppressedInClosedWindow);
                }

                window.DetailsLogged++;
                return new OverBudgetReplayLogDecision(true, suppressedInClosedWindow);
            }
        }
    }

    /// <summary>
    /// Rolls <paramref name="window"/> if its interval has elapsed, returning
    /// the number of detail lines the closed window withheld (zero when the
    /// window is still open, or closed having withheld nothing).
    /// </summary>
    /// <param name="window">The tree's window. The caller must hold its lock.</param>
    /// <param name="now">The timestamp the calling check is evaluated at.</param>
    /// <returns>The count owed as a summary line, or zero.</returns>
    private static int RollWindowIfClosed(OverBudgetTreeWindow window, long now)
    {
        if (Stopwatch.GetElapsedTime(window.WindowStartedAtTicks, now) < OverBudgetLogInterval)
        {
            return 0;
        }

        var suppressed = window.Suppressed;
        window.WindowStartedAtTicks = now;
        window.DetailsLogged = 0;
        window.Suppressed = 0;
        return suppressed;
    }

    /// <summary>
    /// Returns any summary a tree's closed window owes, without opening one.
    /// Used on the path where the per-key throttle withheld the occurrence, so
    /// that a withheld tally is reported by the next occurrence on the tree
    /// whether or not that occurrence is itself logged.
    /// <para>
    /// Deliberately does not create a window: a tree whose occurrences are all
    /// withheld by the per-key throttle owes nothing, and creating an entry for
    /// it would grow the map without changing what is logged.
    /// </para>
    /// <para>
    /// <b>The flush is occurrence-driven, and that is a real limitation.</b>
    /// This path and the window roll are both reached only from a later
    /// occurrence on the same tree, so a tree that withholds repeats and then
    /// falls quiet - the condition resolves, the leaf deactivates, or the
    /// replay completes - never emits that last tally, and its window is
    /// retained rather than pruned precisely because it still owes one. So
    /// "capping is never silent" holds while a tree keeps replaying and does
    /// NOT hold for a tree's final window, which is the condition-resolved case
    /// a reader looking back through the log most wants. The metric is the
    /// exact census there. Closing the gap would need a timer or a background
    /// flush on a path that deliberately has neither, and a leaf deactivating
    /// is not the event to hang one on: the window is per TREE, so one leaf
    /// going away while its siblings still replay would roll the window early
    /// rather than close it.
    /// </para>
    /// </summary>
    /// <param name="treeId">The tree to flush.</param>
    /// <param name="now">The timestamp the calling check is evaluated at.</param>
    /// <returns>The count owed as a summary line, or zero.</returns>
    private static int FlushClosedOverBudgetWindow(string treeId, long now)
    {
        if (!OverBudgetTreeWindows.TryGetValue(treeId, out var window))
        {
            return 0;
        }

        lock (window)
        {
            // Evicted by the sweep between the lookup and the lock: it is no
            // longer the tree's window and owes this caller nothing.
            return window.Removed ? 0 : RollWindowIfClosed(window, now);
        }
    }

    /// <summary>
    /// Drops every <see cref="OverBudgetLogStamps"/> entry whose own backed-off
    /// interval has already elapsed. Such an entry would permit the next
    /// warning anyway, so removing it is semantically free - it keeps the map's
    /// retained size tracking the leaf partitions that are currently tripping
    /// the budget rather than every leaf that ever did.
    /// <para>
    /// The sweep must test each entry's <b>own</b> interval rather than the
    /// base <see cref="OverBudgetLogInterval"/>. A key that has backed off is
    /// still actively suppressing, so evicting it early would both reset its
    /// backoff and make it look novel again - and a novel key is exempt from
    /// the aggregate cap, which would turn the sweep into a way to defeat both
    /// bounds at once.
    /// </para>
    /// </summary>
    /// <param name="now">The timestamp the calling check is evaluated at.</param>
    /// <remarks>
    /// Internal rather than private so the retirement semantics - that a swept
    /// key is due again but is <b>not</b> novel - can be proven directly by a
    /// test instead of inferred from capacity pressure.
    /// </remarks>
    internal static void PruneOverBudgetLogStamps(long now)
    {
        foreach (var stamp in OverBudgetLogStamps)
        {
            var elapsed = Stopwatch.GetElapsedTime(stamp.Value.LoggedAtTicks, now);

            if (stamp.Value.ConsecutiveLogs == 0)
            {
                // Already retired. Drop it only once the key has been silent for
                // the whole retention, at which point treating its next
                // occurrence as novel is correct rather than an artefact.
                if (elapsed >= OverBudgetLogStampRetention)
                {
                    OverBudgetLogStamps.TryRemove(stamp);
                }

                continue;
            }

            if (elapsed >= OverBudgetLogIntervalFor(stamp.Value.ConsecutiveLogs))
            {
                OverBudgetLogStamps.TryUpdate(stamp.Key, stamp.Value with { ConsecutiveLogs = 0 }, stamp.Value);
            }
        }
    }

    /// <summary>
    /// Drops every <see cref="OverBudgetTreeWindows"/> entry that is closed and
    /// owes no summary line, plus any entry older than
    /// <see cref="OverBudgetTreeWindowRetention"/> whether or not it owes one.
    /// <para>
    /// The age escape hatch is what makes the sweep able to free anything at
    /// all. A tree that withholds repeats and then falls quiet keeps
    /// <see cref="OverBudgetTreeWindow.Suppressed"/> non-zero forever, because
    /// the flush is occurrence-driven (see
    /// <see cref="FlushClosedOverBudgetWindow"/>) - so a skip-if-owing rule
    /// alone pins exactly the entries that will never be reclaimed, and past
    /// the capacity the map grows monotonically with the number of distinct
    /// tree ids the process has ever seen. An hour-stale tally has no
    /// diagnostic value and the metric is the documented exact census, so
    /// dropping it is the right trade against unbounded growth.
    /// </para>
    /// </summary>
    /// <param name="now">The timestamp the calling check is evaluated at.</param>
    /// <remarks>
    /// Internal rather than private so the age escape hatch can be proven
    /// directly by a test instead of inferred from capacity pressure.
    /// </remarks>
    internal static void PruneOverBudgetTreeWindows(long now)
    {
        foreach (var entry in OverBudgetTreeWindows)
        {
            var window = entry.Value;
            lock (window)
            {
                var elapsed = Stopwatch.GetElapsedTime(window.WindowStartedAtTicks, now);
                if (elapsed < OverBudgetLogInterval)
                {
                    continue;
                }

                if (window.Suppressed != 0 && elapsed < OverBudgetTreeWindowRetention)
                {
                    continue;
                }

                // Mark and remove under the same lock. Checking here and
                // removing after the lock was released let a tally accrued in
                // the gap be discarded silently, resetting the tree's budget.
                window.Removed = true;
                OverBudgetTreeWindows.TryRemove(entry);
            }
        }
    }

    /// <summary>
    /// The minimum interval between activation-temperature sample lines for one
    /// tree. Matched to <see cref="OverBudgetLogInterval"/> so the two lines a
    /// replaying tree can emit stay on the same cadence.
    /// </summary>
    private static readonly TimeSpan ActivationTemperatureLogInterval = TimeSpan.FromMinutes(1);

    /// <summary>
    /// Soft cap on <see cref="ActivationTemperatureLogStamps"/>, with the same
    /// contract as <see cref="OverBudgetLogStampCapacity"/>: reaching it
    /// triggers an opportunistic sweep of entries older than
    /// <see cref="ActivationTemperatureLogInterval"/>, which is free to drop
    /// because an aged-out stamp suppresses nothing.
    /// </summary>
    private const int ActivationTemperatureLogStampCapacity = 4096;

    /// <summary>
    /// Hard cap on the per-tree distinct-cold-leaf set. Reaching it stops the
    /// set growing and latches the reported count as a floor, so the memory a
    /// pathological tree can cost is fixed rather than one entry per leaf.
    /// <para>
    /// 512 is chosen so the distinction the count exists to draw survives at
    /// realistic sizes: the deployed cold arm that prompted issue #2278 was 254
    /// replays on one tree, which resolves exactly here instead of saturating
    /// and collapsing to "at least N". A cap below the arm being diagnosed
    /// would report a floor in precisely the case the reader cares about, which
    /// is the one shape that cannot distinguish a broad arm from a loop.
    /// </para>
    /// <para>
    /// Deliberately not a metric dimension. The distinct population is
    /// unbounded in principle and leaf identity is high-cardinality, so it is
    /// carried in the sample line only - which is also where it is useful,
    /// since the deployed host exposes no metrics endpoint (issue #2148).
    /// </para>
    /// </summary>
    private const int DistinctColdLeafCapacity = 512;

    /// <summary>
    /// Last-emitted timestamps for the activation-temperature sample line,
    /// keyed by <b>tree only</b>. Static for the same reason as
    /// <see cref="OverBudgetLogStamps"/> - the point is to suppress across
    /// repeated activations, and per-activation state would reset every time
    /// and suppress nothing.
    /// <para>
    /// The leaf id is deliberately <b>not</b> part of this key, which is the
    /// opposite of the choice <see cref="OverBudgetLogStamps"/> documents for
    /// issue #2023. That reasoning does not transfer: the over-budget warning
    /// reports a per-leaf checkpoint, and comparing checkpoints across lines
    /// naming different leaves is meaningless, so its key must name the leaf.
    /// This line reports a per-tree aggregate that is already summed over every
    /// leaf, so successive lines for one tree are comparable by construction,
    /// and keying by leaf would emit one line per leaf per interval - the flood
    /// the throttle exists to prevent.
    /// </para>
    /// </summary>
    private static readonly ConcurrentDictionary<string, long> ActivationTemperatureLogStamps = new(StringComparer.Ordinal);

    /// <summary>
    /// Cumulative per-tree cold and warm activation-replay totals for the life
    /// of the process. Growth is bounded by the number of distinct trees the
    /// silo activates leaves for - the same bound
    /// <see cref="LatticeMetrics.TagTree"/> already assumes - so, unlike the
    /// stamp maps, this one is never swept: dropping an entry would reset the
    /// totals, and a line whose totals restarted at zero would report a ratio
    /// for an arbitrary sub-window while claiming to be cumulative.
    /// </summary>
    private static readonly ConcurrentDictionary<string, ActivationTemperatureTotals> ActivationTemperatureTotalsByTree = new(StringComparer.Ordinal);

    /// <summary>
    /// One tree's running cold and warm activation-replay totals. Each arm is
    /// exact under concurrency; the returned pair is a sample, so a concurrent
    /// activation on another silo thread may already have advanced the other
    /// arm by the time the pair is read. That is harmless for the ratio, which
    /// is a long-run quantity, and the counter remains the exact count.
    /// </summary>
    private sealed class ActivationTemperatureTotals
    {
        private readonly HashSet<GrainId> _coldLeaves = [];
        private long _cold;
        private long _warm;
        private bool _coldLeavesSaturated;

        /// <summary>
        /// Records one replay on the arm selected by <paramref name="cold"/>
        /// and returns the totals as observed immediately afterwards.
        /// </summary>
        /// <param name="cold">Whether this replay was a cold one.</param>
        /// <param name="leafId">
        /// The activating leaf, used to accumulate the distinct-cold-leaf
        /// population. Only consulted on the cold arm.
        /// </param>
        public ActivationTemperatureSample Add(bool cold, GrainId leafId)
        {
            long coldTotal;
            long warmTotal;
            int distinctCold;
            bool saturated;

            // The distinct set is not lock-free, so the whole update is taken
            // under one lock rather than mixing Interlocked with a guarded set
            // and reading a torn combination out the other side. This runs once
            // per permitted activation replay, which is orders of magnitude
            // rarer than a read.
            lock (_coldLeaves)
            {
                if (cold)
                {
                    _cold++;

                    // Bounded on purpose (see the field's capacity constant):
                    // once saturated the set stops growing and the count is
                    // reported as a floor, so a pathological tree costs a fixed
                    // amount of memory rather than one entry per leaf.
                    if (!_coldLeavesSaturated)
                    {
                        _coldLeaves.Add(leafId);
                        if (_coldLeaves.Count >= DistinctColdLeafCapacity)
                        {
                            _coldLeavesSaturated = true;
                        }
                    }
                }
                else
                {
                    _warm++;
                }

                coldTotal = _cold;
                warmTotal = _warm;
                distinctCold = _coldLeaves.Count;
                saturated = _coldLeavesSaturated;
            }

            return new ActivationTemperatureSample(coldTotal, warmTotal, distinctCold, saturated);
        }
    }

    /// <summary>
    /// A tree's cumulative activation-replay totals, plus the shape of its cold
    /// arm.
    /// </summary>
    /// <param name="Cold">Cumulative cold replays for the tree.</param>
    /// <param name="Warm">Cumulative warm replays for the tree.</param>
    /// <param name="DistinctColdLeaves">
    /// How many <em>distinct</em> leaves make up <paramref name="Cold"/>, capped
    /// at <see cref="DistinctColdLeafCapacity"/>.
    /// </param>
    /// <param name="DistinctColdLeavesSaturated">
    /// <see langword="true"/> when the cap was reached, so
    /// <paramref name="DistinctColdLeaves"/> is a floor rather than an exact
    /// count.
    /// </param>
    internal readonly record struct ActivationTemperatureSample(
        long Cold,
        long Warm,
        int DistinctColdLeaves,
        bool DistinctColdLeavesSaturated);

    /// <summary>
    /// Records one permitted activation replay against its tree's cumulative
    /// cold / warm totals, and returns those totals when the sample line is due
    /// again for that tree - or <see langword="null"/> when the line is
    /// currently suppressed.
    /// <para>
    /// Accumulation is unconditional and happens <b>before</b> the throttle is
    /// consulted, which is the property that makes the design work. A
    /// rate-limited line that announced each activation would undercount by an
    /// unknown factor, because suppression is invisible in the output; a
    /// rate-limited <b>sample of a counter</b> does not, because every
    /// suppressed activation is still in the totals the next emitted line
    /// prints. So any one line yields the cold:warm ratio and any two yield the
    /// rate between them.
    /// </para>
    /// <para>
    /// Suppression is best-effort under races, exactly as
    /// <see cref="ShouldLogOverBudgetReplay"/> is: two threads may each emit a
    /// line, which costs a duplicate sample and nothing else. Internal so the
    /// accumulate-then-throttle composition is testable as one unit rather than
    /// re-assembled by a test in an order production does not use.
    /// </para>
    /// </summary>
    /// <param name="treeId">The tree the activating leaf belongs to.</param>
    /// <param name="cold">
    /// <see langword="true"/> when the activation replays from the <c>-1</c>
    /// sentinel with no snapshot or cache anchor.
    /// </param>
    /// <param name="now">
    /// The <see cref="Stopwatch.GetTimestamp"/> reading to evaluate the
    /// throttle at. Supplied by the caller so a test can advance time
    /// deterministically instead of waiting out the interval.
    /// </param>
    /// <returns>
    /// The tree's cumulative <c>(cold, warm)</c> totals when a line is due,
    /// otherwise <see langword="null"/>.
    /// </returns>
    /// <param name="leafId">The leaf activation whose replay temperature is observed.</param>
    internal static ActivationTemperatureSample? ObserveLeafActivationReplay(
        string treeId, bool cold, GrainId leafId, long now)
    {
        var totals = ActivationTemperatureTotalsByTree
            .GetOrAdd(treeId, static _ => new ActivationTemperatureTotals())
            .Add(cold, leafId);

        return ShouldLogActivationTemperature(treeId, now) ? totals : null;
    }

    /// <summary>
    /// True when the activation-temperature sample line is due again for
    /// <paramref name="treeId"/>. Same shape as
    /// <see cref="ShouldLogOverBudgetReplay"/> - a sibling stamp map, its own
    /// interval, and the same aged-out sweep at capacity.
    /// </summary>
    /// <param name="treeId">The tree the activating leaf belongs to.</param>
    /// <param name="now">The timestamp to evaluate the interval against.</param>
    /// <returns><see langword="true"/> when the line should be emitted.</returns>
    private static bool ShouldLogActivationTemperature(string treeId, long now)
    {
        if (!ActivationTemperatureLogStamps.TryGetValue(treeId, out var last))
        {
            if (ActivationTemperatureLogStamps.Count >= ActivationTemperatureLogStampCapacity)
            {
                PruneActivationTemperatureLogStamps(now);
            }

            return ActivationTemperatureLogStamps.TryAdd(treeId, now);
        }

        if (Stopwatch.GetElapsedTime(last, now) < ActivationTemperatureLogInterval)
        {
            return false;
        }

        return ActivationTemperatureLogStamps.TryUpdate(treeId, now, last);
    }

    /// <summary>
    /// Drops every <see cref="ActivationTemperatureLogStamps"/> entry that has
    /// already aged past <see cref="ActivationTemperatureLogInterval"/>. Such an
    /// entry would permit the next line anyway, so removing it is semantically
    /// free. The cumulative totals are a separate map and are never swept.
    /// </summary>
    /// <param name="now">The timestamp the calling check is evaluated at.</param>
    private static void PruneActivationTemperatureLogStamps(long now)
    {
        foreach (var stamp in ActivationTemperatureLogStamps)
        {
            if (Stopwatch.GetElapsedTime(stamp.Value, now) >= ActivationTemperatureLogInterval)
            {
                ActivationTemperatureLogStamps.TryRemove(stamp);
            }
        }
    }

    /// <summary>
    /// How many cold activations of one leaf must be cancelled IN A ROW, with no
    /// successful activation in between, before the self-reinforcing cold replay
    /// loop of issue #2280 is escalated.
    /// <para>
    /// <b>Calibrated from the measured distribution, not chosen.</b> The field
    /// measurement on issue #2278 recorded 79 runtime cancellations over roughly
    /// 40 minutes, all on <c>bplusleaf</c>, across 67 distinct leaves: 55 leaves
    /// cancelled ONCE, 12 cancelled TWICE, and NONE more than twice. That is
    /// leaves occasionally repeating, not leaves trapped. A threshold of 2 would
    /// therefore fire on 12 of 67 leaves - roughly a fifth of the population -
    /// in a NORMAL 40-minute window, and a warning that fires always is a
    /// warning that gets muted, taking the real signal with it. 3 sits one above
    /// the highest value the field has produced, so this diagnostic is not
    /// expected to fire at all in healthy operation, which is what lets a single
    /// occurrence be treated as a finding.
    /// </para>
    /// <para>
    /// It is also robust to a real ambiguity in that evidence: the log never
    /// recorded whether the 12 twice-cancelled leaves activated successfully in
    /// between, so each reads as either two streaks of 1 or one streak of 2 -
    /// and NEITHER reading reaches 3. A threshold of 2 would have had to guess.
    /// </para>
    /// <para>
    /// (If you are re-deriving this: the figures originally published on #2278 -
    /// "27 cancelled more than once, one four times" - were impossible on their
    /// own arithmetic, since 79 cancellations spread over 67 distinct leaves
    /// leaves a surplus of only 12. Use the corrected distribution above.)
    /// </para>
    /// </summary>
    internal const int ColdReplayLoopThreshold = 3;

    /// <summary>
    /// The most leaves whose cold-cancellation streaks are tracked at once,
    /// sized like <see cref="DistinctColdLeafCapacity"/> to bound silo-static
    /// memory.
    /// <para>
    /// The saturation behaviour is deliberately ASYMMETRIC: at capacity the map
    /// stops admitting NEW leaves, while leaves already tracked keep counting.
    /// So saturation can only ever cause a false negative - the diagnostic is a
    /// floor, never an overstatement. That is the right way round for a signal
    /// whose entire value is that it can be believed when it fires.
    /// </para>
    /// </summary>
    private const int ColdReplayLoopStreakCapacity = 4096;

    /// <summary>
    /// Minimum interval between cold-replay-loop warnings for the same leaf.
    /// The counter is not throttled: a log line has a flood to prevent and a
    /// counter does not.
    /// </summary>
    private static readonly TimeSpan ColdReplayLoopLogInterval = TimeSpan.FromMinutes(1);

    /// <summary>
    /// Per-leaf runs of consecutive cold cancellations, silo-scoped.
    /// <para>
    /// <b>Why consecutive, and why the reset exists.</b> A CUMULATIVE count with
    /// a fixed threshold is not merely noisier - it is guaranteed to fire
    /// falsely given enough uptime. At the measured rate of 79 cancellations per
    /// 40 minutes a perfectly healthy leaf that is occasionally cancelled
    /// accumulates without bound, so it reaches ANY fixed threshold eventually.
    /// That makes the threshold a function of PROCESS AGE rather than of leaf
    /// health, which is precisely the property a diagnostic must not have.
    /// Resetting on a successful activation is what makes the count mean "this
    /// leaf cannot escape under its own power" instead of "this process has been
    /// up a while".
    /// </para>
    /// <para>
    /// The reset is therefore load-bearing, and it is also the part a later
    /// simplifier is most likely to remove as redundant bookkeeping. It is not.
    /// </para>
    /// <para>
    /// Static for the same reason the stamp maps are: the entire point is to
    /// remember across activations, and a failed activation destroys its grain
    /// instance, so per-activation state would reset every time and observe
    /// nothing.
    /// </para>
    /// </summary>
    private static readonly ConcurrentDictionary<GrainId, ColdReplayCancellationStreak> ColdReplayCancellationStreaks = new();

    /// <summary>
    /// Last-emitted timestamps for the cold-replay-loop warning, keyed by leaf.
    /// </summary>
    private static readonly ConcurrentDictionary<GrainId, long> ColdReplayLoopLogStamps = new();

    /// <summary>
    /// One leaf's run of consecutive cold cancellations, split by whether the
    /// activation had begun replaying or was still queued for the replay permit.
    /// </summary>
    /// <param name="ConsecutiveCancellations">
    /// Cold cancellations since this leaf last activated successfully.
    /// </param>
    /// <param name="DuringReplay">
    /// How many of them cancelled a replay already in progress, losing work.
    /// </param>
    /// <param name="AwaitingPermit">
    /// How many of them were cancelled while still queued for the replay permit,
    /// having done no work to lose. Carried separately because the two call for
    /// different remedies - a leaf starved at the gate is a concurrency problem,
    /// a leaf cut off mid-replay is a bounding problem - and a single total would
    /// let one masquerade as the other.
    /// </param>
    /// <param name="ResolvingOptions">
    /// How many of them were cancelled before the permit was even requested,
    /// while resolving the tree's options (issue #2770). These used to be
    /// counted under <paramref name="AwaitingPermit"/>, which made a stall on
    /// the shared registry singleton read as replay-gate saturation - a third
    /// remedy again, and the one the field measurement turned out to need.
    /// </param>
    internal readonly record struct ColdReplayLoopSample(
        int ConsecutiveCancellations,
        int DuringReplay,
        int AwaitingPermit,
        int ResolvingOptions);

    /// <summary>
    /// One leaf's mutable streak. Updated under its own lock: the three fields
    /// must advance together or a reader could observe a total that disagrees
    /// with its own split.
    /// </summary>
    private sealed class ColdReplayCancellationStreak
    {
        private int _consecutive;
        private int _duringReplay;
        private int _awaitingPermit;
        private int _resolvingOptions;

        public ColdReplayLoopSample Record(ReplayAdmissionPhase phase)
        {
            lock (this)
            {
                _consecutive++;
                switch (phase)
                {
                    case ReplayAdmissionPhase.ResolvingOptions:
                    case ReplayAdmissionPhase.RehydratingSnapshot:
                        _resolvingOptions++;
                        break;
                    case ReplayAdmissionPhase.QueuedForPermit:
                        _awaitingPermit++;
                        break;
                    default:
                        _duringReplay++;
                        break;
                }

                return new ColdReplayLoopSample(
                    _consecutive, _duringReplay, _awaitingPermit, _resolvingOptions);
            }
        }
    }

    /// <summary>
    /// Records one cold cancellation against <paramref name="leafId"/>'s streak
    /// and returns the streak as observed immediately afterwards, or
    /// <see langword="null"/> when the streak map is saturated and this leaf was
    /// not already being tracked (see
    /// <see cref="ColdReplayLoopStreakCapacity"/>).
    /// </summary>
    /// <param name="leafId">The leaf whose activation was cancelled.</param>
    /// <param name="phase">
    /// The replay-admission phase the cancellation landed in, which decides
    /// which of the sample's three buckets it is recorded under.
    /// </param>
    /// <returns>The streak after recording, or <see langword="null"/>.</returns>
    internal static ColdReplayLoopSample? ObserveColdReplayCancellation(
        GrainId leafId, ReplayAdmissionPhase phase)
    {
        if (!ColdReplayCancellationStreaks.TryGetValue(leafId, out var streak))
        {
            if (ColdReplayCancellationStreaks.Count >= ColdReplayLoopStreakCapacity)
            {
                return null;
            }

            streak = ColdReplayCancellationStreaks.GetOrAdd(
                leafId, static _ => new ColdReplayCancellationStreak());
        }

        return streak.Record(phase);
    }

    /// <summary>
    /// Clears <paramref name="leafId"/>'s cold-cancellation streak because the
    /// leaf activated successfully. This is the half of the mechanism that makes
    /// the count consecutive rather than cumulative - see
    /// <see cref="ColdReplayCancellationStreaks"/> for why that distinction
    /// decides whether the threshold measures leaf health or process age.
    /// <para>
    /// The warning's throttle stamp is dropped with it, so a leaf that recovers
    /// and later falls back into the loop warns immediately instead of being
    /// silenced by the interval left over from its previous run.
    /// </para>
    /// </summary>
    /// <param name="leafId">The leaf that activated successfully.</param>
    internal static void ForgetColdReplayCancellations(GrainId leafId)
    {
        ColdReplayCancellationStreaks.TryRemove(leafId, out _);
        ColdReplayLoopLogStamps.TryRemove(leafId, out _);
    }

    /// <summary>
    /// True when the cold-replay-loop warning is due again for
    /// <paramref name="leafId"/>. Same shape as the activation-temperature
    /// throttle: a sibling stamp map, its own interval, and the same aged-out
    /// sweep at capacity.
    /// </summary>
    /// <param name="leafId">The leaf the warning would name.</param>
    /// <param name="now">The timestamp to evaluate the interval against.</param>
    /// <returns><see langword="true"/> when the line should be emitted.</returns>
    private static bool ShouldLogColdReplayLoop(GrainId leafId, long now)
    {
        if (!ColdReplayLoopLogStamps.TryGetValue(leafId, out var last))
        {
            if (ColdReplayLoopLogStamps.Count >= ColdReplayLoopStreakCapacity)
            {
                PruneColdReplayLoopLogStamps(now);
            }

            return ColdReplayLoopLogStamps.TryAdd(leafId, now);
        }

        if (Stopwatch.GetElapsedTime(last, now) < ColdReplayLoopLogInterval)
        {
            return false;
        }

        return ColdReplayLoopLogStamps.TryUpdate(leafId, now, last);
    }

    /// <summary>
    /// Drops every <see cref="ColdReplayLoopLogStamps"/> entry that has already
    /// aged past <see cref="ColdReplayLoopLogInterval"/>. Such an entry would
    /// permit the next line anyway, so removing it is semantically free. The
    /// streaks themselves are a separate map and are never swept - dropping one
    /// would silently forgive a leaf that has not recovered.
    /// </summary>
    /// <param name="now">The timestamp the calling check is evaluated at.</param>
    private static void PruneColdReplayLoopLogStamps(long now)
    {
        foreach (var stamp in ColdReplayLoopLogStamps)
        {
            if (Stopwatch.GetElapsedTime(stamp.Value, now) >= ColdReplayLoopLogInterval)
            {
                ColdReplayLoopLogStamps.TryRemove(stamp);
            }
        }
    }

    /// <summary>
    /// Records one cold cancellation against this leaf's streak and, once the
    /// streak reaches <see cref="ColdReplayLoopThreshold"/>, emits the counter
    /// and the throttled warning that name the self-reinforcing cold replay loop
    /// of issue #2280.
    /// <para>
    /// The counter fires on EVERY cancellation at or above the threshold, so a
    /// leaf that stays stuck carries a rate rather than a single edge; the
    /// warning is throttled per leaf because a log line does have a flood to
    /// prevent and a counter does not.
    /// </para>
    /// </summary>
    /// <param name="treeId">The tree the cancelled leaf belongs to.</param>
    /// <param name="leafId">The cancelled leaf.</param>
    /// <param name="phase">
    /// The replay-admission phase the cancellation landed in. Replaces the old
    /// `awaitingPermit` flag, which was derived from `replayPermit is null` and
    /// so collapsed the options-resolve and permit-queue arms into one (issue
    /// #2770).
    /// </param>
    /// <param name="now">
    /// The <see cref="Stopwatch.GetTimestamp"/> reading to evaluate the warning
    /// throttle at. Supplied by the caller so a test can advance time
    /// deterministically instead of waiting out the interval.
    /// </param>
    private void EscalateColdReplayCancellation(
        string treeId, GrainId leafId, ReplayAdmissionPhase phase, long now)
    {
        var streak = ObserveColdReplayCancellation(leafId, phase);
        if (streak is not { } sample || sample.ConsecutiveCancellations < ColdReplayLoopThreshold)
        {
            return;
        }

        LatticeMetrics.LeafColdReplayLoop.Add(
            1,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
            LatticeTenantLabel.ForTree(treeId));

        if (!ShouldLogColdReplayLoop(leafId, now))
        {
            return;
        }

        var logger = ResolveLogger();
        if (logger is null || !logger.IsEnabled(LogLevel.Warning))
        {
            return;
        }

        // The line names the pathology in full, because the deployed host
        // exposes no metrics endpoint (issue #2148) and because this loop
        // previously ran for the entire life of a container without emitting a
        // single line that named it - it was found by correlating two unrelated
        // counters, which is not a thing an operator can be expected to do.
        logger.LogWarning(
            "SELF-REINFORCING COLD REPLAY LOOP: leaf '{LeafId}' of tree '{TreeId}' has now had "
            + "{ConsecutiveCancellations} cold activations cancelled in a row with no successful "
            + "activation in between ({DuringReplay} cancelled mid-replay, {AwaitingPermit} cancelled "
            + "while queued for a replay permit, {ResolvingOptions} cancelled while resolving tree "
            + "options, before the permit was requested), which is at or past the escalation threshold "
            + "of {Threshold}. A cold activation replays the whole readable WAL window. A cancellation "
            + "that lands MID-REPLAY banks the prefix it had already re-read as per-partition snapshot "
            + "coverage, so the next activation rehydrates that frontier and resumes above it instead "
            + "of restarting from the WAL start, and successive attempts are expected to ADVANCE. A "
            + "streak that reaches this threshold regardless means that banking is not happening, or "
            + "is not advancing far enough per attempt to converge. In that case no snapshot is banked "
            + "for the next activation to resume from, the window it faces is the one this attempt "
            + "already failed on, and the condition that causes the cancellation is REPRODUCED BY the "
            + "cancellation. Three shapes produce it: the replay is cut before its first slice "
            + "boundary, so there is nothing to bank; the banked claim is refused because it would "
            + "regress a partition's existing coverage; or each attempt advances by too little before "
            + "the next cancellation. Cancellations in the other two arms never entered replay at all "
            + "and bank nothing by construction. The count is CONSECUTIVE and resets on "
            + "any successful activation, so it measures this leaf's health and not how long this "
            + "process has been up. The threshold is set one above the highest value seen in the field "
            + "measurement behind issue #2280, so this line is not expected to appear in normal "
            + "operation. READ THE SPLIT BY ARM, and note that the third arm was added by issue #2770 "
            + "after the first two were folded together and a cold-start stall on the shared registry "
            + "singleton was misreported for six deployments as replay-gate saturation: a high "
            + "options-resolving share means activations are serialised behind a shared dependency and "
            + "the replay gate may be entirely idle (issue #2768); a high queued-for-permit share means "
            + "the gate itself is saturated (issues #2279, #2256); a high mid-replay share means a "
            + "single replay is too long to finish inside the deadline (issue #2411). Do NOT infer gate "
            + "saturation from a cancellation that never reached the gate. "
            + "This is a DIAGNOSTIC: nothing here changes the leaf's behaviour, and the activation "
            + "still fails as it did before.",
            leafId,
            treeId,
            sample.ConsecutiveCancellations,
            sample.DuringReplay,
            sample.AwaitingPermit,
            sample.ResolvingOptions,
            ColdReplayLoopThreshold);
    }

    /// <summary>
    /// Reports how far THIS activation's WAL replay got before the activation
    /// failed - the distance travelled that issue #2411's bounding design is
    /// blocked on.
    /// <para>
    /// <b>Why it has to be here.</b> The same figure is already reported by
    /// <c>RecordDeactivationCheckpointDelta</c>, which runs from
    /// <c>OnDeactivateAsync</c>. Orleans does not run that hook when
    /// <c>OnActivateAsync</c> throws - measured with a positive control against
    /// the Orleans runtime - and a cancelled replay leaves activation by throwing,
    /// so that emission is structurally blind to every activation that failed.
    /// This site is its exact complement, in the same way
    /// <see cref="LatticeMetrics.LeafActivationFailures"/> is the complement of
    /// <see cref="LatticeMetrics.LeafDeactivationCheckpointDelta"/>.
    /// </para>
    /// <para>
    /// <b>A log line rather than a new instrument, deliberately.</b> Per-leaf
    /// detail cannot be a metric tag here - the live-leaf population is
    /// unbounded, which is why the deactivation-side figure is on a log line
    /// too - and the host where this measurement has to be taken exposes no
    /// metrics endpoint at all (issue #2148), which is precisely why the loop
    /// this sits beside ran for the entire life of a container unnoticed. The
    /// field evidence on this issue family (issue #2278) was read off log
    /// lines for the same reason.
    /// </para>
    /// <para>
    /// <b>Not throttled, also deliberately.</b> The sibling loop warning is,
    /// because a diagnostic has a flood to prevent and only needs to fire once
    /// to be acted on. This line is a sample in a DISTRIBUTION, and throttling
    /// a distribution biases it by dropping exactly the bursts that carry the
    /// signal. It is bounded by the activation-failure rate, which is the
    /// population <see cref="LatticeMetrics.LeafActivationFailures"/> already
    /// counts one-for-one.
    /// </para>
    /// </summary>
    /// <param name="treeId">The tree the failed leaf belongs to.</param>
    /// <param name="leafId">The leaf whose activation failed.</param>
    /// <param name="cold">
    /// Whether this activation replayed the whole readable window. A warm
    /// activation resumed above a snapshot or cache anchor, so its distance
    /// answers a different question and must not be pooled with a cold one.
    /// </param>
    /// <param name="phase">
    /// The replay-admission phase the failure landed in, which decides whether
    /// a zero distance means "replay was cut before its first slice boundary"
    /// or "replay was never entered at all".
    /// </param>
    /// <param name="reason">The failure arm recorded on the activation-failure counter.</param>
    private void ReportReplayProgressAtActivationFailure(
        string treeId, GrainId leafId, bool cold, ReplayAdmissionPhase phase, string? reason)
    {
        var logger = ResolveLogger();
        if (logger is null || !logger.IsEnabled(LogLevel.Information))
        {
            return;
        }

        // HoldsPermit is the only phase from which replay is actually running,
        // so it is the only one whose entry count measures replay distance. In
        // every other phase the count is zero BY CONSTRUCTION, and pooling
        // those zeros with a genuine zero-distance replay would drag the
        // measured distance toward zero for a reason that has nothing to do
        // with replay.
        var entry = phase == ReplayAdmissionPhase.HoldsPermit
            ? "entered replay and held a permit"
            : "never entered replay";

        logger.LogInformation(
            "REPLAY PROGRESS AT CANCELLATION: leaf '{LeafId}' of tree '{TreeId}' left a {Temperature} "
            + "activation by throwing; it {Entry} and had applied {EntriesApplied} entries through the "
            + "projection seam. Failure arm '{Reason}', admission phase '{Phase}'. "
            + "THIS LINE IS A MEASUREMENT, NOT AN ALERT - nothing here changes replay behaviour, and a "
            + "single occurrence is an ordinary cancellation rather than a fault. It exists because the "
            + "bounding design for a replay that cannot finish inside the activation limit (issue #2411) "
            + "is UNDECIDABLE without it: resuming a cancelled replay from a banked prefix pays if and "
            + "only if a cancelled replay gets substantially through its range, and if it dies in the "
            + "first few percent every time it banks nearly nothing and buys a checkpoint mechanism for "
            + "no return. Those two worlds want opposite designs and the activation-failure counter "
            + "cannot separate them, because it counts the EVENT and carries no magnitude. "
            + "READ IT AS A DISTRIBUTION OVER MANY OCCURRENCES, not one sample, and FILTER TO THE COLD "
            + "ARM THAT ENTERED REPLAY: a warm activation resumed above a snapshot or cache anchor so "
            + "its distance answers a different question, and an activation cancelled while queued for "
            + "a permit or resolving tree options reports zero BY CONSTRUCTION rather than by having got "
            + "nowhere. A cold zero that DID enter replay is the real and distinct shape of a replay cut "
            + "before its first slice boundary. This site exists at all because the same figure is "
            + "otherwise emitted only on graceful deactivation, and Orleans does not run "
            + "OnDeactivateAsync when OnActivateAsync throws - so for every activation that failed, the "
            + "one quantity the design question turns on was maintained correctly and reported nowhere.",
            leafId,
            treeId,
            cold ? "cold" : "warm",
            entry,
            _replayEntriesAppliedThisActivation,
            reason ?? "unknown",
            phase);
    }

    /// <summary>
    /// Silo-scoped record of the persisted checkpoint each leaf partition was
    /// last seen replaying from, used to tell a slow replay from a STALLED one
    /// (issue #2149, fault shape of issue #2165).
    /// <para>
    /// The old over-budget warning stated the fault criterion in prose - "a
    /// checkpoint that does NOT advance across repeats of this warning for the
    /// SAME leaf and partition is a fault" - and left an operator to evaluate it
    /// by hand across a log. That is exactly the evaluation that found the leaf
    /// of issue #2165 (livelocked 6h52m at an unchanging checkpoint, losing
    /// ~15.8 writes/hour), and exactly the evaluation that could not be made
    /// once 19,604 benign lines were mixed in among the 35 that mattered. This
    /// map performs it in the process instead.
    /// </para>
    /// </summary>
    private static readonly ConcurrentDictionary<(string TreeId, string LeafId, int Partition), ReplayCheckpointObservation> ReplayCheckpointObservations = new();

    /// <summary>
    /// One leaf partition's most recent replay-checkpoint observation: the
    /// checkpoint itself, when this silo first saw that value for this leaf
    /// partition, and how many consecutive replays have re-entered from it
    /// without it moving.
    /// </summary>
    /// <param name="Checkpoint">The persisted checkpoint last observed.</param>
    /// <param name="FirstObservedAt">
    /// <see cref="Stopwatch.GetTimestamp"/> at the first observation of this
    /// checkpoint value, which is where the current stall run starts.
    /// </param>
    /// <param name="Repeats">
    /// Consecutive re-entries from an unchanged checkpoint. Zero on the first
    /// observation, which is not yet evidence of anything.
    /// </param>
    private readonly record struct ReplayCheckpointObservation(long Checkpoint, long FirstObservedAt, int Repeats);

    /// <summary>
    /// The verdict on one replay-checkpoint observation: whether the leaf
    /// partition re-entered replay from an unchanged checkpoint, and if so how
    /// many consecutive times and over what span.
    /// <para>
    /// <see cref="Repeats"/> and <see cref="Span"/> exist because a single
    /// repeat and a permanent freeze are the same event in isolation and must
    /// not read the same (issue #2285). An activation torn down mid-replay by a
    /// cancellation or a timeout produces a short burst that then stops; a leaf
    /// that genuinely cannot converge keeps reporting with a rising count over
    /// a widening span.
    /// </para>
    /// </summary>
    /// <param name="IsStall">Whether the checkpoint was unchanged on a repeat.</param>
    /// <param name="Repeats">Consecutive unchanged re-entries, 1 on the first stall.</param>
    /// <param name="Span">Elapsed time since this checkpoint was first observed.</param>
    internal readonly record struct ReplayStallObservation(bool IsStall, int Repeats, TimeSpan Span);

    /// <summary>
    /// Soft cap on <see cref="ReplayCheckpointObservations"/>. Unlike the log
    /// stamps there is no age at which an observation is free to drop - a stall
    /// is detected by comparing against an ARBITRARILY old prior observation -
    /// so overflow is handled by shedding entries rather than by pruning old
    /// ones. Which entries are shed is not arbitrary; see
    /// <see cref="EvictReplayCheckpointObservations"/>.
    /// </summary>
    internal const int ReplayCheckpointObservationCapacity = 8192;

    /// <summary>
    /// The point overflow eviction must get the map back below, so that the
    /// next eviction is at least this many insertions away. Without a low-water
    /// mark an eviction that freed only a handful of entries would leave the map
    /// at capacity and re-run its full scan on nearly every subsequent insert.
    /// </summary>
    private const int ReplayCheckpointObservationLowWater = ReplayCheckpointObservationCapacity / 2;

    /// <summary>
    /// Live entry count of <see cref="ReplayCheckpointObservations"/>. Test seam
    /// only, so the memory bound the capacity exists to enforce can be asserted
    /// rather than assumed.
    /// </summary>
    internal static int ReplayCheckpointObservationCountForTests => ReplayCheckpointObservations.Count;

    /// <summary>
    /// Records the checkpoint this leaf partition is replaying from and reports
    /// whether it is UNCHANGED since the previous observation on this silo -
    /// that is, whether the previous activation of this same leaf partition
    /// made no durable forward progress at all.
    /// </summary>
    /// <param name="treeId">The tree the leaf belongs to.</param>
    /// <param name="leafId">The leaf's grain id.</param>
    /// <param name="partition">The WAL partition ordinal being replayed.</param>
    /// <param name="checkpoint">The persisted checkpoint this replay starts from.</param>
    /// <returns>
    /// A <see cref="ReplayStallObservation"/> whose <c>IsStall</c> is
    /// <see langword="true"/> when a previous observation exists for this leaf
    /// partition and its checkpoint is identical, carrying the consecutive
    /// repeat count and the span since that checkpoint was first seen.
    /// <c>IsStall</c> is <see langword="false"/> on the first observation
    /// (nothing to compare against) and whenever the checkpoint has advanced.
    /// </returns>
    internal static ReplayStallObservation NoteReplayCheckpointObservation(string treeId, string leafId, int partition, long checkpoint)
    {
        var key = (treeId, leafId, partition);
        var now = Stopwatch.GetTimestamp();
        var stalled = ReplayCheckpointObservations.TryGetValue(key, out var previous)
            && previous.Checkpoint == checkpoint;

        if (!stalled)
        {
            if (ReplayCheckpointObservations.Count >= ReplayCheckpointObservationCapacity)
            {
                EvictReplayCheckpointObservations();
            }

            ReplayCheckpointObservations[key] = new ReplayCheckpointObservation(checkpoint, now, 0);
            return default;
        }

        var repeats = previous.Repeats + 1;
        ReplayCheckpointObservations[key] = previous with { Repeats = repeats };
        return new ReplayStallObservation(
            true,
            repeats,
            Stopwatch.GetElapsedTime(previous.FirstObservedAt, now));
    }

    /// <summary>
    /// Sheds observations when the map overflows, preferring the entries that
    /// carry NO stall run.
    /// <para>
    /// The map previously shed everything wholesale, on the ground that
    /// "clearing loses at most one repeat of the fault warning per affected
    /// leaf: a genuinely stuck leaf re-activates continuously and is re-observed
    /// on its next attempt". That was true when an observation held only a
    /// checkpoint. It stopped being true when issue #2285 added
    /// <see cref="ReplayCheckpointObservation.Repeats"/> and
    /// <see cref="ReplayCheckpointObservation.FirstObservedAt"/>: those are the
    /// two quantities the stall line now instructs an operator to judge a freeze
    /// by, and a wholesale clear restarts both, so the stuck leaf re-presents at
    /// repeat 1 over a zero span - wearing the exact signature of the transient
    /// burst that #2285 was mistakenly filed over. The observation immediately
    /// after a clear also compares against nothing, so it reports no stall and
    /// the counter the same line advertises as "the exact census of the
    /// condition" is not incremented.
    /// </para>
    /// <para>
    /// The asymmetry that fixes it: a converging entry is fully reconstructed by
    /// its very next observation, and a stall run is not reconstructible at all -
    /// it is the accumulated history. So evict the reconstructible entries and
    /// keep the rest. On a healthy silo virtually every entry is converging, so
    /// this sheds virtually everything, exactly as before.
    /// </para>
    /// <para>
    /// The wholesale clear survives as the fallback, which is what keeps the cap
    /// a real bound: if too few entries were reclaimable the map is emptied
    /// anyway, so a silo whose tracked leaf partitions are overwhelmingly
    /// stalling degrades to precisely today's behaviour and never grows past
    /// capacity. The low-water mark is what stops the scan being quadratic - it
    /// guarantees at least <see cref="ReplayCheckpointObservationLowWater"/>
    /// insertions before the next eviction, rather than letting an eviction that
    /// freed a handful of entries leave the map at capacity to re-scan on the
    /// next insert.
    /// </para>
    /// </summary>
    private static void EvictReplayCheckpointObservations()
    {
        foreach (var observation in ReplayCheckpointObservations)
        {
            if (observation.Value.Repeats == 0)
            {
                // Pair-wise removal, so an entry that acquired a stall run
                // between this scan reading it and removing it is left alone
                // rather than silently discarded.
                ReplayCheckpointObservations.TryRemove(observation);
            }
        }

        if (ReplayCheckpointObservations.Count > ReplayCheckpointObservationLowWater)
        {
            ReplayCheckpointObservations.Clear();
        }
    }

    /// <summary>
    /// Clears the throttle and observation state these warnings keep across
    /// activations. Test seam only: the maps are static and silo-scoped, so a
    /// test that asserts on first-observation or first-warning behaviour needs
    /// them empty regardless of what ran before it.
    /// </summary>
    internal static void ResetReplayWarningStateForTests()
    {
        OverBudgetLogStamps.Clear();
        StalledReplayLogStamps.Clear();
        ReplayCheckpointObservations.Clear();
        ColdReplayCancellationStreaks.Clear();
        ColdReplayLoopLogStamps.Clear();
    }

    /// <summary>
    /// Replay-scoped ledger of the WAL offsets whose mutations were deferred
    /// out of pass 1, kept per partition and <b>resolvable</b>: an offset is
    /// struck off the moment its mutation is actually applied, so the
    /// incremental-flush ceiling recovers instead of staying pinned behind the
    /// first deferred mutation for the whole replay (issue #1831).
    /// <para>
    /// Replaces the monotonically non-increasing <c>lowestDeferredOffset</c>
    /// scalar the incremental flush used to clamp against. That scalar was
    /// only ever lowered, so the first <see cref="MutationKind.DeleteRange"/> /
    /// <see cref="MutationKind.TxCommit"/> / <see cref="MutationKind.TxAbort"/>
    /// a partition emitted pinned its ceiling for the entire remainder of the
    /// replay, leaving all durable progress to the post-pass-2 reconciliation -
    /// which only runs when the whole replay fits inside the activation window.
    /// </para>
    /// <para>
    /// <b>Hot-path shape.</b> Offsets arrive in strictly increasing order
    /// within a partition (the WAL is read in offset order), so each
    /// partition's buffer is sorted and the lowest unresolved offset is the
    /// entry at a head cursor - an O(1) array read, allocation-free, evaluated
    /// once per slice. Buffers are allocated lazily per partition and grown by
    /// doubling, so the ledger's cost tracks the number of DEFERRED offsets and
    /// never the number of replayed records.
    /// </para>
    /// </summary>
    internal sealed class DeferredOffsetLedger
    {
        /// <summary>
        /// Marks a struck-off slot. WAL offsets are non-negative, so <c>-1</c>
        /// cannot collide with a real offset - including offset <c>0</c>, which
        /// a cold replay under the checkpoint override genuinely reads.
        /// </summary>
        private const long ResolvedSlot = -1L;

        private const int InitialCapacity = 4;

        private readonly long[]?[] _offsets;
        private readonly int[] _counts;
        private readonly int[] _heads;

        /// <summary>
        /// Creates a ledger covering <paramref name="partitionCount"/> WAL
        /// partitions. No per-partition buffer is allocated until that
        /// partition actually defers something.
        /// </summary>
        internal DeferredOffsetLedger(int partitionCount)
        {
            _offsets = new long[partitionCount][];
            _counts = new int[partitionCount];
            _heads = new int[partitionCount];
        }

        /// <summary>
        /// Records <paramref name="offset"/> as deferred (and therefore
        /// unapplied) under <paramref name="partition"/>. Callers append in
        /// increasing offset order within a partition.
        /// </summary>
        internal void Add(int partition, long offset)
        {
            var buffer = _offsets[partition];
            var count = _counts[partition];
            if (buffer is null)
            {
                buffer = new long[InitialCapacity];
                _offsets[partition] = buffer;
            }
            else if (count == buffer.Length)
            {
                var grown = new long[buffer.Length * 2];
                Array.Copy(buffer, grown, count);
                _offsets[partition] = grown;
                buffer = grown;
            }

            buffer[count] = offset;
            _counts[partition] = count + 1;
        }

        /// <summary>
        /// Strikes <paramref name="offset"/> off <paramref name="partition"/>'s
        /// unresolved set once its mutation has been applied. Resolution
        /// normally arrives in the same order the offsets were added, which is
        /// the O(1) head-advance path; an out-of-order resolution marks its
        /// slot and the head skips it when it gets there. An offset that was
        /// never added, or that was already resolved, is ignored.
        /// </summary>
        internal void Resolve(int partition, long offset)
        {
            var buffer = _offsets[partition];
            if (buffer is null)
                return;

            var count = _counts[partition];
            var head = _heads[partition];
            for (var i = head; i < count; i++)
            {
                if (buffer[i] != offset)
                    continue;
                buffer[i] = ResolvedSlot;
                break;
            }

            while (head < count && buffer[head] == ResolvedSlot)
                head++;
            _heads[partition] = head;
        }

        /// <summary>
        /// The lowest still-unresolved deferred offset in
        /// <paramref name="partition"/>, or <see cref="long.MaxValue"/> when
        /// the partition holds none. The incremental flush clamps strictly
        /// below this value, so a partition with nothing outstanding is free to
        /// advance to its applied frontier.
        /// </summary>
        internal long MinUnresolved(int partition)
        {
            var head = _heads[partition];
            return head < _counts[partition] ? _offsets[partition]![head] : long.MaxValue;
        }
    }

    /// <summary>
    /// Flushes <paramref name="partition"/>'s projection checkpoint up to the
    /// highest offset scanned by this replay, subject to the unresolved-work
    /// clamps below, and returns
    /// <c>true</c> when the durable position actually advanced. Shared by the
    /// per-slice flush in pass 1 and the per-terminal flush in pass 2 so both
    /// compute the ceiling from one place and can never drift apart.
    /// <para>
    /// The ceiling is the minimum of three bounds, so it can never license a
    /// checkpoint (or the durable materialiser pin it drives) past an offset
    /// this leaf has not safely consumed:
    /// </para>
    /// <list type="number">
    /// <item><paramref name="maxScanned"/> - the highest offset this replay has
    /// scanned in the partition, including entries skipped as another leaf's
    /// work.</item>
    /// <item>One below the partition's lowest still-unresolved deferred offset
    /// (<see cref="DeferredOffsetLedger.MinUnresolved"/>), because a deferred
    /// mutation is applied only when it drains.</item>
    /// <item>One below any unresolved saga prepare in the partition
    /// (<see cref="MinUnresolvedPrepareOffsetForPartition"/>), because a
    /// resumed replay must re-read the prepare to rebuild <c>_pendingTx</c>.
    /// <see cref="ILeafProjection.SetCheckpointOffsetAsync"/> applies this
    /// clamp internally too; applying it here as well keeps the cadence from
    /// issuing redundant force-flushes while a prepare sits open below
    /// <paramref name="maxScanned"/>.</item>
    /// </list>
    /// <para>
    /// The flush is skipped unless it strictly advances the partition's current
    /// position, which also keeps
    /// <see cref="ILeafProjection.SetCheckpointOffsetAsync"/>'s monotonic guard
    /// and its idempotent-re-assert force-flush out of the loop. Persisting is
    /// coalesced per <c>MaterialiserCheckpointInterval</c> /
    /// <c>MaterialiserCheckpointEntries</c> inside that seam and drives the
    /// periodic snapshot capture.
    /// </para>
    /// </summary>
    /// <param name="partition">The WAL partition whose recovered checkpoint is flushed.</param>
    /// <param name="maxScanned">The highest offset this replay has scanned in <paramref name="partition"/>.</param>
    /// <param name="deferredOffsets">The replay's deferred-offset ledger, whose lowest unresolved offset clamps the ceiling.</param>
    /// <param name="projection">The leaf projection the checkpoint offset is written through.</param>
    /// <param name="cancellationToken">Cancels the flush.</param>
    /// <param name="incremental">
    /// Whether this is a catch-up replay's incremental bank - a pass-1 slice or a pass-2
    /// terminal - rather than the apply-failure bank. An incremental bank persists by
    /// <c>MaterialiserCheckpointInterval</c> alone (issue #5851, O3a): the entry count it
    /// would otherwise also persist on is the replay's own scan, so a long catch-up paid
    /// one persist, and one upward digest publish, per few thousand offsets scanned.
    /// </param>
    private async Task<bool> TryFlushRecoveredCeilingAsync(
        int partition,
        long maxScanned,
        DeferredOffsetLedger deferredOffsets,
        ILeafProjection projection,
        CancellationToken cancellationToken,
        bool incremental = true)
    {
        if (maxScanned < 0)
            return false;

        var ceiling = maxScanned;
        var minDeferred = deferredOffsets.MinUnresolved(partition);
        if (minDeferred != long.MaxValue && minDeferred - 1 < ceiling)
            ceiling = minDeferred - 1;
        if (MinUnresolvedPrepareOffsetForPartition(partition) is long minPrepare && minPrepare - 1 < ceiling)
            ceiling = minPrepare - 1;

        // Record the re-read frontier BEFORE the monotonic short-circuit below.
        // On a cold rebuild the checkpoint still sits at its persisted value
        // while this activation re-reads from offset 0, so every ceiling below
        // that value is real progress the checkpoint cannot express - and the
        // `return false` below is exactly where it was being discarded (issue
        // #2280). Recording it here banks nothing on its own; it makes the
        // progress REPRESENTABLE so a mid-replay snapshot capture can bank it.
        // The checkpoint itself is untouched and stays strictly monotonic.
        if (_cacheRebuiltFromWalStartThisActivation)
            RecordColdReplayFrontier(partition, ceiling, partition + 1);

        if (ceiling <= GetCurrentCheckpointForPartition(partition))
            return false;

        // Issue #5851 (O3a). The ceiling is recorded in memory as before; only when it
        // is persisted changes. Every pin, cursor report, fall-off latch and coverage-lag
        // drive still reads the persisted checkpoint, which this leaves behind for at most
        // one interval; the replay's final reconciliation records its advance under the
        // ordinary predicate, so a catch-up that moved a full entry threshold banks at its
        // end, and a cancelled replay banks what it holds as before.
        _bankingIncrementalReplayProgress = incremental;
        try
        {
            using (LatticeApplyOffsetContext.BeginScope(partition, ceiling))
            {
                await projection.SetCheckpointOffsetAsync(ceiling, cancellationToken);
            }
        }
        catch (Exception ex) when (incremental && IsRefusedRow(ex))
        {
            NoteRefusedRow(ex);
            return false;
        }
        finally
        {
            _bankingIncrementalReplayProgress = false;
        }

        return true;
    }

    /// <summary>
    /// Banks the checkpoint-safe replay prefix after
    /// <see cref="ILeafProjection.Apply(in LatticeMutation)"/> failed, so the
    /// failure costs the replay only the entry it could not apply rather than
    /// every entry the slice had already absorbed (issue #3084).
    /// <para>
    /// <paramref name="maxScanned"/> is the caller's scanned-through frontier.
    /// It excludes <paramref name="failedOffset"/>; earlier scanned entries
    /// were applied by this leaf, skipped as another leaf's work, or remain
    /// below the deferred-work clamp.
    /// <see cref="TryFlushRecoveredCeilingAsync"/> then applies the same
    /// deferred-terminal and unresolved-prepare clamps the foot-of-slice flush
    /// uses, so this can never license a checkpoint past an offset this leaf
    /// has not safely consumed.
    /// </para>
    /// <para>
    /// A snapshot capture driven by that flush can contain partial effects of
    /// the entry that failed, because the projection is mutated in place. That
    /// is safe and is not an over-advance: the checkpoint remains below
    /// <paramref name="failedOffset"/>, so the resumed replay re-applies from
    /// that offset, and every mutation apply is an
    /// idempotent CRDT merge. The snapshot is therefore permitted to cover
    /// more than the checkpoint claims, never less.
    /// </para>
    /// <para>
    /// A fault raised by the flush itself is logged and swallowed. This runs
    /// inside the catch for <paramref name="applyFailure"/>, which the caller
    /// rethrows, and replacing the real diagnosis with a secondary failure
    /// would cost more than the banking was worth.
    /// </para>
    /// </summary>
    private async Task BankAppliedPrefixAfterApplyFailureAsync(
        IGrainContext context,
        string treeId,
        int partition,
        long maxScanned,
        long failedOffset,
        DeferredOffsetLedger deferredOffsets,
        ILeafProjection projection,
        Exception applyFailure,
        CancellationToken cancellationToken)
    {
        bool advanced;
        try
        {
            advanced = await TryFlushRecoveredCeilingAsync(
                partition,
                maxScanned,
                deferredOffsets,
                projection,
                cancellationToken,
                incremental: false);
        }
        catch (Exception flushFailure)
        {
            ReplayLogger(context)?.LogError(
                flushFailure,
                "Leaf {GrainId} could not bank replay progress for tree {TreeId} partition {Partition} "
                + "after the apply of offset {FailedOffset} failed. The original apply failure is being "
                + "rethrown and this activation will fail without having advanced its checkpoint.",
                context.GrainId,
                treeId,
                partition,
                failedOffset);
            return;
        }

        ReplayLogger(context)?.LogWarning(
            applyFailure,
            "Leaf {GrainId} could not apply offset {FailedOffset} of tree {TreeId} partition {Partition}. "
            + "Replay had scanned through offset {MaxScanned}; the safe checkpoint advance was {Advanced}. "
            + "This activation will fail and the next will resume from the shorter gap rather than re-reading "
            + "this slice from the same offset.",
            context.GrainId,
            failedOffset,
            treeId,
            partition,
            maxScanned,
            advanced ? "the checkpoint advanced" : "the checkpoint was already at or above the ceiling");
    }

    /// <summary>The sweep's head probes, issued together; per activation, reused, cleared after each sweep (#6166), and held by one sweep at a time (#6872).</summary>
    private Task<WalSplitCut>[]? _sweepHeadProbes;

    /// <summary>Test hook: runs <see cref="BuildPassOneSweepOrderAsync"/> directly.</summary>
    internal Task<List<(int Partition, long? ProbedHead, WalSplitCut Cut)>> BuildPassOneSweepOrderForTestAsync(string treeId, int partitionCount) =>
        BuildPassOneSweepOrderAsync(treeId, partitionCount, checkpointOverride: null, default, atActivation: false, CancellationToken.None);

    /// <summary>
    /// Builds the order in which pass 1 absorbs the WAL partitions, together
    /// with the head offset probed for each.
    /// <para>
    /// Only the partition absorbed LAST is drain-eligible (its cross-partition
    /// dependencies are all present by then), so which partition occupies that
    /// slot decides which one can resolve its own saga prepares during pass 1
    /// and keep banking durable progress. Ordering by backlog ascending awards
    /// the slot to the partition with the most to replay - see issue #2089.
    /// </para>
    /// <para>
    /// The head probe is the same call <see cref="ReplayPartitionAsync"/>
    /// already makes, hoisted so it can inform the ordering and then handed
    /// back down, so ordering costs no additional grain calls. A probe fault
    /// is caught PER PARTITION: the partitions that did probe still inform the
    /// order, the ones that did not keep their natural position and are handed
    /// back with a <c>null</c> head so <see cref="ReplayPartitionAsync"/>
    /// re-probes and surfaces the real fault in its own turn - which is exactly
    /// today's failure behaviour, after the partitions ahead of it have banked.
    /// The fault is logged at Warning naming the partitions, so a degraded
    /// ordering is never silent; see issues #2082 and #2089.
    /// </para>
    /// <para>
    /// A partition sitting at the "nothing applied" sentinel is likewise never
    /// awarded the drain slot: its apparent gap is the whole shard partition's
    /// WAL length rather than this leaf's own pending work, so it is not a
    /// comparable backlog. See the comment on the sentinel test below.
    /// </para>
    /// <para>
    /// A leaf whose row can hold no more replay work gives the slot to the partition of its
    /// batches' outcomes instead: see <see cref="MoveOutcomesLastWhenReplayWorkIsFull"/>.
    /// </para>
    /// </summary>
    private async Task<List<(int Partition, long? ProbedHead, WalSplitCut Cut)>> BuildPassOneSweepOrderAsync(
        string treeId,
        int partitionCount,
        long? checkpointOverride,
        ReplayReadCap readCap,
        bool atActivation,
        CancellationToken cancellationToken)
    {
        var order = new List<(int Partition, long? ProbedHead, WalSplitCut Cut)>(partitionCount);

        // A single-partition tree is drain-eligible throughout; there is
        // nothing to order and no reason to spend a probe.
        if (partitionCount <= 1)
        {
            order.Add((0, null, default));
            return order;
        }

        var cuts = new WalSplitCut[partitionCount];
        var probed = new bool[partitionCount];
        List<int>? unprobed = null;
        Exception? firstProbeFault = null;

        // Issue #6166: every probe is issued before any is awaited. Issued one at a
        // time, the probes cost one coordinator round trip per partition under the
        // activation's replay permit - about 215 ms of a cold activation that then read
        // nothing, on every leaf of a large tree after a seed. The task array is reused.
        // Issue #6872: a sweep takes the array for its own and returns it when done. Two
        // sweeps interleaved on one activation otherwise shared it, and the first to finish
        // cleared the slots the other had yet to await - every one an NRE at the await.
        var probes = _sweepHeadProbes;
        _sweepHeadProbes = null;
        if (probes is null || probes.Length != partitionCount)
            probes = new Task<WalSplitCut>[partitionCount];

        var awaited = 0;
        try
        {
            for (var p = 0; p < partitionCount; p++)
            {
                // Outside the try, which would otherwise absorb it as a probe fault
                // and fall through to a doomed ReplayPartitionAsync (issue #5100).
                ThrowIfReplayCoordinatorWithdrawn();

                // #5941: a capped catch-up reads nothing outside its scope, so it probes nothing there.
                if (readCap.IsOutOfScope(p))
                    continue;

                try
                {
                    probes[p] = ProbeReplayHeadAsync(treeId, p, atActivation, cancellationToken);
                }
                catch (Exception ex)
                {
                    probes[p] = Task.FromException<WalSplitCut>(ex);
                }
            }

            for (var p = 0; p < partitionCount; p++, awaited++)
            {
                ThrowIfReplayCoordinatorWithdrawn();
                if (probes[p] is null)
                    continue;

                try
                {
                    cuts[p] = await ReplaySliceReader.AwaitProviderReadAsync(probes[p], cancellationToken);
                    probed[p] = true;
                }
                catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
                {
                    // Fail soft, per partition. Aborting the whole sweep here would
                    // be strictly worse than today: nothing has been banked yet, so
                    // a transient probe fault would cost every partition's progress
                    // rather than only its own. Swallowing it silently would be the
                    // fault-masking shape issue #2082 closed on the trimmed-prefix
                    // probe. So: degrade this partition's ordering only, keep its
                    // natural position, and log it.
                    (unprobed ??= []).Add(p);
                    firstProbeFault ??= ex;
                    ObserveReplayCoordinatorFault(ex);
                }
            }
        }
        finally
        {
            // A probe left unawaited by a withdrawal or a cancellation is observed, so its
            // fault is not raised as unobserved; the array is cleared for the next sweep.
            for (var p = awaited; p < partitionCount; p++)
            {
                if (probes[p] is { } pending && (!pending.IsCompleted || pending.IsFaulted))
                    _ = pending.ContinueWith(static task => _ = task.Exception, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously | TaskContinuationOptions.OnlyOnFaulted, TaskScheduler.Default);
            }

            Array.Clear(probes);
            _sweepHeadProbes = probes;
        }

        if (unprobed is not null)
        {
            context.ActivationServices?
                .GetService<ILoggerFactory>()?
                .CreateLogger<BPlusLeafGrain>()?
                .LogWarning(
                    firstProbeFault,
                    "Replay sweep-order head probe failed for tree {Tree} partition(s) {Partitions} on leaf {GrainId}; those partitions keep their natural sweep position and will be re-probed during replay. Pass-1 drain eligibility may be awarded to a smaller backlog than intended.",
                    treeId,
                    string.Join(",", unprobed),
                    context.GrainId);
        }

        OrderPassOneSweep(order, cuts, probed, checkpointOverride);
        return order;
    }

    /// <summary>
    /// The pass-one sweep order from heads already read - a warm activation's consistent cut
    /// reads every partition's readable head, so its sweep needs no probes of its own (#6166).
    /// </summary>
    private List<(int Partition, long? ProbedHead, WalSplitCut Cut)> PassOneSweepFromCut(WalSplitCut[] cut)
    {
        var probed = new bool[cut.Length];
        Array.Fill(probed, true);

        var order = new List<(int Partition, long? ProbedHead, WalSplitCut Cut)>(cut.Length);
        OrderPassOneSweep(order, cut, probed, checkpointOverride: null);
        return order;
    }

    /// <summary>Appends every partition to <paramref name="order"/>, ranked as <see cref="BuildPassOneSweepOrderAsync"/> ranks them.</summary>
    private void OrderPassOneSweep(List<(int Partition, long? ProbedHead, WalSplitCut Cut)> order, WalSplitCut[] cuts, bool[] probed, long? checkpointOverride)
    {
        var partitionCount = cuts.Length;
        var backlogs = new long[partitionCount];
        var comparable = new bool[partitionCount];
        for (var p = 0; p < partitionCount; p++)
        {
            if (!probed[p])
                continue;

            var checkpoint = checkpointOverride ?? GetPersistedCheckpointForPartition(p);

            // A partition at the "nothing applied" sentinel (-1) has no
            // backlog COMPARABLE WITH one that holds a real checkpoint.
            // Its apparent gap is head + 1, which measures the whole shard
            // partition's WAL rather than this leaf's own pending work:
            // the materialiser's per-leaf range filter drops every entry
            // outside this leaf's key range on iteration, so the real cost
            // is bounded by the leaf's range, not by the head. Ranking a
            // MIXED set on that number awards the single drain-eligible
            // slot to the partition with the LEAST applied - and on legacy
            // state, where every non-zero partition reads -1, it would do
            // so systematically. LatticeFallOffLogDetector guards its own
            // budget trigger with the same `checkpointOffset >= 0` test
            // and for the same reason (the c2-vi split-sibling incident).
            //
            // This is about COMPARABILITY, not about the sentinel being
            // unrankable in itself - see the all-sentinel case below.
            comparable[p] = checkpoint >= 0;
            backlogs[p] = comparable[p] && cuts[p].Head > checkpoint ? cuts[p].Head - checkpoint : 0L;
        }

        // ALL-SENTINEL CASE. When no partition holds a real checkpoint, every
        // partition shares the SAME baseline, so head + 1 is a valid relative
        // measure of the work each has to read and the comparability objection
        // above does not apply - it concerns mixing two different baselines,
        // not the sentinel itself. This is the dominant case in practice: the
        // cold-start cache-empty override (step 0.5 of OnActivateAsync) drives
        // checkpointOverride to -1 for every partition, which is precisely the
        // activation with the most to replay and therefore the one this
        // ordering exists to help. Excluding sentinel partitions wholesale
        // would collapse the sweep to index order there and make issue #2089's
        // ordering inert in the only case that matters - while still passing a
        // mixed-baseline test. (Legacy state, where partition 0 reads the
        // scalar slot and the rest read -1, is MIXED, so it keeps the strict
        // guard above and the sentinel partitions never take the drain slot.)
        var anyComparable = false;
        for (var p = 0; p < partitionCount; p++)
            anyComparable |= comparable[p];

        if (!anyComparable)
        {
            for (var p = 0; p < partitionCount; p++)
            {
                if (!probed[p])
                    continue;
                comparable[p] = true;
                backlogs[p] = cuts[p].Head;
            }
        }

        var indices = new int[partitionCount];
        for (var p = 0; p < partitionCount; p++)
            indices[p] = p;

        // Ascending by backlog, partition index as the tie-break so the order
        // is deterministic and an evenly spread backlog keeps index order.
        // A partition whose backlog is not KNOWN sorts strictly first - either
        // because its head probe faulted, or because it sits at the "nothing
        // applied" sentinel and has no comparable gap. Neither is ever awarded
        // the single drain-eligible slot on the strength of a backlog we do
        // not actually know.
        Array.Sort(indices, (a, b) =>
        {
            if (comparable[a] != comparable[b])
                return comparable[a] ? 1 : -1;

            var byBacklog = backlogs[a].CompareTo(backlogs[b]);
            return byBacklog != 0 ? byBacklog : a.CompareTo(b);
        });

        MoveOutcomesLastWhenReplayWorkIsFull(indices, partition =>
            !probed[partition] || cuts[partition].Head - 1 > (checkpointOverride ?? GetPersistedCheckpointForPartition(partition)));
        foreach (var p in indices)
            order.Add((p, probed[p] ? cuts[p].Head : null, cuts[p]));
    }

    /// <summary>
    /// Per-partition replay inner loop extracted from
    /// <see cref="ReplayWalSinceCheckpointAsync"/>. Reads WAL slices
    /// from <paramref name="partition"/>'s coordinator strictly past
    /// <paramref name="checkpoint"/>, threads
    /// (<paramref name="partition"/>, offset) into
    /// <see cref="LatticeApplyOffsetContext.BeginScope(int, long)"/>
    /// for every Apply, then advances the per-partition projection
    /// checkpoint via the projection seam. Returns <c>true</c> when
    /// the per-partition checkpoint actually advanced.
    /// <para>
    /// <b>Pass 1 of two-pass replay.</b> Saga terminals
    /// (<see cref="MutationKind.TxCommit"/> / <see cref="MutationKind.TxAbort"/>)
    /// and range deletes are appended to <paramref name="deferredTerminals"/>
    /// instead of being applied inline - see the <see cref="DeferredTerminal"/>
    /// docstring for the saga atomicity rationale - unless
    /// <paramref name="drainDeferredInline"/> says every other partition has
    /// already been absorbed, in which case the mutation's cross-partition
    /// dependencies are all present and it is applied in place. Per-partition
    /// checkpoint advance beyond the safe contiguous prefix is deferred to
    /// pass 2: a partition that emitted a terminal would otherwise advance its
    /// checkpoint past the still-pending prepare offsets in the OTHER
    /// partitions' pending-tx clamp range (the per-partition clamp is scoped to
    /// the partition the prepare landed in, so the terminal's partition can
    /// advance unclamped) - but the terminal itself hasn't been applied yet, so
    /// the visible-state contract requires us to wait.
    /// </para>
    /// </summary>

    private async Task<(bool Advanced, long MaxScanned)> ReplayPartitionAsync(
        string treeId,
        int partition,
        long checkpoint,
        ILeafProjection projection,
        List<DeferredTerminal> deferredTerminals,
        DeferredOffsetLedger deferredOffsets,
        bool drainDeferredInline,
        LeafReplayOwnership replayOwnership,
        int maxRecordsPerTurn,
        int maxDurableUnresolvedWork,
        long? probedHead,
        int maxLeafReplayEntries,
        ReplayReadCap readCap,
        CancellationToken cancellationToken)
    {
        // The leaf's newest commits that change a CRDT value wait for a delete right behind them.
        var recentCommits = drainDeferredInline ? new List<DeferredTerminal>() : null;
        var copiesOfEnds = drainDeferredInline ? new CopiesOfEnds(partition, deferredTerminals, end => IsOtherShardsCopyOfEnd(end)) : null;
        // Those an earlier opening has left. Applied after a commit that stands behind them in the log, a change would be
        // added on top of what had removed it.
        var hasCommitsLeftOver = drainDeferredInline
            && deferredTerminals.Exists(left => left.Partition == partition && left.Mutation.Kind == MutationKind.TxCommit);
        var coordinator = grainFactory.GetGrain<ILeafReplayCoordinatorGrain>(
            $"{treeId}/{partition}");

        // Issue #2756. Zero-prime the deferred-terminal drop counter before any
        // drop can happen. A Counter exports no series at all until its first
        // Add, so without this a partition that has never dropped a terminal is
        // indistinguishable from a build in which the instrument was never
        // wired - which is exactly the ambiguity this counter exists to remove,
        // and the signal this repository has most often misread. Adding zero
        // mints the series with the precise tag set a later drop will carry and
        // cannot perturb the value.
        LatticeMetrics.LeafDeferredTerminalsDroppedAtCap.Add(
            0,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
            new KeyValuePair<string, object?>(LatticeMetrics.TagPartition, partition),
            LatticeTenantLabel.ForTree(treeId));

        // Owns this partition's slice width, its narrow-and-retry on memory
        // pressure, and the zero-priming of the narrowing counter (issues
        // #2742, #2867, #2899). Constructed here rather than beside the loop so
        // the prime still happens on a replay that returns before reading
        // anything, which is what makes a later zero a measurement. The width
        // it starts at is configured (issue #2898).
        //
        // It also carries this leaf's ownership down to storage (issue #3565).
        // A partition interleaves the writes of every sibling leaf of every
        // shard, and before the push-down every one of them was decoded, payload
        // and all, and carried across two grain boundaries only to be rejected
        // by the ownership test below - the partition gap's whole payload once
        // per leaf, which on a tree with large values was the dominant
        // allocation of the process. The filter comes from replayOwnership,
        // which also supplies the judgement below, so a slice is never judged by
        // different ownership than it was filtered with.
        var sliceReader = new ReplaySliceReader(
            coordinator,
            MetricTreeId,
            partition,
            (await GetOptionsAsync()).WalReplaySliceBudget,
            replayOwnership.Filter,
            ReplayReaderId,
            // Issue #6447: a request-driven replay is bounded per read too. An
            // unbounded read parked the replay turn on one stalled slice, and
            // every data call queued behind its barrier for the activation's life.
            DriveSliceReadDeadline.Value ?? ResolveDriveSliceReadDeadline(),
            replayOwnership.StampedShard,
            // Epic #6907 (#6909): the partition's storage account, named from the
            // placement pin this silo last read for the tree (the leaf resolved
            // its options, and with them the registry entry, before replaying), so
            // its slice reads are recorded against the account that serves them.
            StoragePressureRecorder.ForObservedWalPartition(
                context.ActivationServices, treeId, partition),
            // Epic #6907 (#6911): inside a starvation drive the reads are
            // background work, so a read given up at its deadline is a
            // background stall outcome on the partition's account.
            background: DriveSliceReadDeadline.Value is not null);

        // Reuse the head the sweep-order pre-pass already probed when it has
        // one, so ordering the sweep costs no extra grain call. A head probed
        // moments ago can only be behind the true head, which simply leaves
        // the newest entries for the materialiser or the next replay.
        // Every step below is a coordinator call; skip them all once the
        // coordinator type is gone from a stopping cluster (issue #5100).
        ThrowIfReplayCoordinatorWithdrawn();
        var head = readCap.HeadFor(partition, probedHead ?? await ReplaySliceReader.AwaitProviderReadAsync(
            coordinator.GetHeadOffsetAsync(cancellationToken), cancellationToken));
        var progress = NoteReplayPartitionStart(partition, checkpoint, head);

        // The offset of the NEWEST entry that actually exists on this partition
        // (issue #2668). These two quantities are measured from different
        // origins and must be reconciled before they can be compared.
        // GetHeadOffsetAsync is documented as "the next sequence number that
        // will be assigned to a future append", so head is EXCLUSIVE and sits
        // one past the last real entry. checkpoint is the highest offset this
        // leaf has SCANNED and is INCLUSIVE - it is assigned from entry.Offset
        // of an entry the loop below actually read, so it can never reach head.
        // A leaf that has read the whole partition therefore sits at head - 1.
        //
        // Comparing them directly (head <= checkpoint) tested an exclusive bound
        // against an inclusive one, so it was false for EVERY converged leaf.
        // Each one skipped this return, entered replay, read the empty range
        // (head - 1, head], applied nothing, correctly did not advance its
        // checkpoint, and was then reported by the stall detector below as a
        // leaf for which "writes routed to it are being lost" - 6,632 samples
        // across four trees on the measured deployment, every one of them at a
        // reported partition gap of exactly 1, which is the arithmetic signature
        // of this boundary (head - (head - 1)) rather than of any backlog.
        //
        // The condition is self-sustaining, which is what separates it from a
        // leaf that entered replay because a SIBLING wrote. That leaf reads the
        // sibling's entry, and the checkpoint advance at the bottom of the scan
        // loop sits deliberately OUTSIDE the ShouldApplyDuringReplay filter so
        // that an entry skipped as another leaf's work still moves the
        // checkpoint; it therefore advances and stops reporting. At this
        // boundary there is no entry to read at all, so nothing ever moves.
        //
        // The guard that should have caught this encoded "fully caught up" as
        // checkpoint == head, a state the checkpoint cannot occupy, so it passed
        // against an unreachable input while the reachable neighbour shipped.
        // BPlusLeafGrainTests.ReplayStallHeadBoundary pins the reachable one.
        var newestOffset = head - 1;
        if (newestOffset <= checkpoint)
        {
            // Nothing to replay, so this leaf applied zero entries: the
            // cleanest possible in-budget activation. It ends the run for the
            // same reason, and on the same quantity, as the completion path
            // below - zero is in budget for any positive budget.
            RetireOverBudgetLogStamp(treeId, ReplicaId, partition);
            return (false, checkpoint);
        }

        // The partition-wide extent this replay scans. It is NOT this leaf's
        // work (issue #2149) - every sibling leaf pinned to this WAL partition
        // contributes to it, ~1,350 of them on the measured deployment - but it
        // IS a sound upper bound on it, and it is the quantity the detector
        // compared against MaxLeafReplayEntries. The OVER-BUDGET warning below
        // reports it alongside the quantity actually compared so the two can
        // never again be conflated from the log alone. The STALL warning does
        // NOT print the budget at all (issue #2285): that warning is not about
        // the budget, the budget is advisory and does not bound replay, and
        // printing the two side by side manufactured exactly the comparison
        // its own trailing disclaimer forbade - which is how #2285 came to be
        // filed, by a reader who quoted the line and truncated the disclaimer.
        // A disclaimer that must survive quotation to work is not a control;
        // omitting the quantity is. The budget does still ROUTE that line
        // (issue #2291): it selects the level, which is a decision about
        // warning volume and not a claim about this leaf's work. Keeping it out
        // of the message is exactly what stops it being read as one.
        var gap = head - checkpoint;

        // STALL (FAULT) CHECK - issue #2149, fault shape of issue #2165,
        // sensitivity corrected by issue #2291.
        //
        // Run BEFORE the scan, so a replay torn down by the activation deadline
        // - which is precisely the fault being detected - still reports it.
        //
        // The criterion is the one the old warning stated in prose and left an
        // operator to evaluate by hand: the checkpoint does not advance across
        // repeats for the SAME leaf and partition. n >= 2 by construction, so
        // a single cold activation never trips it.
        //
        // NOT gated on the detector's over-budget candidate any more (issue
        // #2291). Nothing about the budget decides whether this fault is
        // detected, counted, or reported; it selects only the LOG LEVEL.
        //
        // That gate was defended on two grounds. The first was a strict-subset
        // safety property: the new line can never fire where the old cost line
        // did not. The second was that it was sound on its own terms, because
        // "a frozen checkpoint whose partition gap fits inside the budget is an
        // idle leaf, not a livelock". The second claim is false, and the code a
        // few lines above is what refutes it: an idle leaf returns on the
        // newestOffset <= checkpoint check and never arrives here, so past this
        // point there is unreplayed work by construction and a frozen checkpoint
        // is a livelock at ANY gap.
        //
        // The first claim was true but bought the wrong thing. The gap is
        // partition-wide and pre-filter, shared with ~1,350 sibling leaves,
        // while convergence is a property of THIS leaf; conjoining them made a
        // permanent stall silent wherever the partition happened to be shallow.
        // That blind spot is arithmetic rather than a matter of threshold: the
        // gap can never exceed its partition's readable WAL depth, so on a
        // partition holding at most MaxLeafReplayEntries entries the
        // conjunction is UNSATISFIABLE and no leaf pinned to it could be
        // reported however completely it was stuck. No value of
        // MaxLeafReplayEntries closes that. Measured on the deployed container,
        // the visible population sat between 2.64x and 8.18x the configured cap
        // of 10,000, with not one observation inside 164% of it, so the whole
        // under-cap region was unlit.
        //
        // THE COUNTER IS WHERE THIS BIT HARDEST. The line below tells an
        // operator in as many words that the exact census of the condition is
        // orleans.lattice.leaf.activation_stalled_replays (issue #2285). While
        // the counter sat inside the over-budget conjunction that claim was
        // false: it was an exact census of the over-cap SUBSET, undercounting by
        // an amount nothing in the system could observe, and it was documented
        // as a census in the very message an operator would use to check it.
        // Counting on the convergence predicate alone is what makes the shipped
        // claim true.
        //
        // The budget survives only as a volume governor on the WARNING stream,
        // and only because the size of the under-cap population is still
        // unknown: it has never been observable, so it cannot be estimated from
        // the visible one without reading a population off the very filter that
        // hid it. Over-cap keeps Warning, so warning volume is exactly what it
        // is today; under-cap emits at Information. When the distribution is
        // unknown, prefer the option whose worst case is bounded. The counter,
        // now un-gated, is what supplies the missing number, after which
        // promoting the under-cap arm is a one-line change decided on evidence.
        //
        // Volume stays bounded where it always actually was: ShouldLogStalledReplay
        // throttles per (tree, leaf, partition) on OverBudgetLogInterval, behind
        // a capacity cap with pruning, and it throttles BOTH levels.
        if (NoteReplayCheckpointObservation(treeId, ReplicaId, partition, checkpoint) is { IsStall: true } stall)
        {
            // Counted BEFORE the log throttle, and outside it, so the counter is
            // the exact census of the condition while the warning below stays a
            // bounded sample of it (issue #2285). Inside the throttle this would
            // have measured the throttle's rate - one per (tree, leaf, partition)
            // per minute - and a burst would have been indistinguishable from a
            // steady trickle, which is the distinction the counter exists to
            // make. The leaf is deliberately not a tag: leaf count is unbounded,
            // so per-leaf detail belongs in the warning, not in a time series.
            //
            // It is outside the BUDGET too (issue #2291), which is what makes
            // "exact census" true rather than merely intended.
            LatticeMetrics.LeafActivationStalledReplays.Add(
                1,
                new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                new KeyValuePair<string, object?>(LatticeMetrics.TagPartition, partition),
                LatticeTenantLabel.ForTree(treeId));

            var stalledLevel = gap > maxLeafReplayEntries
                ? LogLevel.Warning
                : LogLevel.Information;
            var stalledLogger = ResolveLogger();
            if (stalledLogger is not null
                && stalledLogger.IsEnabled(stalledLevel)
                && ShouldLogStalledReplay(treeId, ReplicaId, partition))
            {
                stalledLogger.Log(
                    stalledLevel,
                    "Leaf projection for tree '{TreeId}' leaf '{Leaf}' WAL partition {Partition} re-entered "
                    + "replay WITHOUT its persisted checkpoint having advanced (persistedCheckpoint "
                    + "{Checkpoint}, unchanged across {Repeats} consecutive replay(s) of this leaf partition "
                    + "on this silo, spanning {Span}; WAL partition head {Head}, partition gap {Gap} "
                    + "entries). The previous activation banked no durable forward progress at all for this "
                    + "partition. Judge it by the repeat count and the span, NOT by this line's existence: a "
                    + "short run of repeats over a few seconds is commonly transient, an activation torn down "
                    + "mid-replay by a cancellation or a timeout, and stops on its own; a leaf that cannot "
                    + "converge keeps reporting with a rising count over a widening span, and for as long as "
                    + "that continues writes routed to it are being lost. Note the gap is the whole "
                    + "PARTITION's extent, shared with every sibling leaf pinned to it, so it is an upper "
                    + "bound on this leaf's work and not a measurement of it. This line is throttled and is "
                    + "therefore a SAMPLE; the exact census of the condition is the counter "
                    + "orleans.lattice.leaf.activation_stalled_replays.",
                    treeId,
                    ReplicaId,
                    partition,
                    checkpoint,
                    stall.Repeats,
                    stall.Span,
                    head,
                    gap);
            }
        }

        var fromExclusive = checkpoint;

        // This is the highest offset scanned, not applied. It advances for
        // every entry the loop reads, including entries skipped as another
        // leaf's work (#2270). The checkpoint and WAL-retention contract is
        // pinned by BPlusLeafGrainTests.CheckpointScanSemantics.
        long maxScanned = checkpoint;

        // Exact, POST-filter count of the entries THIS leaf takes through the
        // projection rebuild seam - the unit MaxLeafReplayEntries is actually
        // documented in (issue #2149). Deferred terminals count: this same leaf
        // applies them in pass 2, so they are its work too.
        //
        // Counting here costs one increment per applied entry inside a scan
        // that is happening anyway. Establishing the same figure in the
        // detector, as a pre-check, would instead mean reading (checkpoint,
        // head] before the replay and then reading it again to perform the
        // replay - doubling the most expensive part of activation, and doubling
        // exactly the read whose ~30 s overrun IS the livelock of issue #2165.
        // That is why the verdict lives here and not there.
        long appliedEntries = 0;
        var overBudgetWarned = false;

        // Cooperative-yield budget (issue #1030): a long-tailed WAL would let
        // this replay monopolise its activation turn and block the silo
        // scheduler from interleaving other ready work (foreground reads,
        // health probes). Counting processed records and yielding every
        // maxRecordsPerTurn keeps a large replay cooperative. A non-positive
        // budget disables the yield (replay runs to completion uninterrupted).
        var recordsSinceYield = 0;

        // Resumable replay (issue #1513): historically the persisted
        // checkpoint was only advanced by the post-pass-2 reconciliation in
        // ReplayWalSinceCheckpointAsync, so a replay that could not finish
        // within its activation window (a large un-snapshotted WAL prefix
        // relative to the ~30 s RuntimeRequested budget) made no durable
        // progress: the deactivation discarded every applied entry and the
        // next activation restarted from the same offset, so the leaf never
        // converged and the coverage-gated WAL GC could never trim the
        // prefix. Flush the checkpoint incrementally over the strictly
        // contiguous, fully-applied prefix instead, at each slice boundary.
        // A deactivation then loses at most one flush interval, and the
        // checkpoint persist drives the existing periodic snapshot capture
        // (MaybeRunPeriodicSnapshotRecheckAsync) so the next activation can
        // rehydrate from a snapshot and resume from the last durable offset
        // rather than replaying from zero.
        //
        // The advance is bounded so it can NEVER pass an offset that is not
        // yet durably applied (the data-loss class #1492 guards), via two
        // clamps that together hold the checkpoint at the highest offset
        // below which every entry - inline, deferred, and cross-partition
        // saga - is applied:
        //   (a) below the lowest still-UNRESOLVED deferred terminal /
        //       DeleteRange offset in this partition, since those mutations
        //       are applied only when they drain (see the DeferredTerminal
        //       docstring); and
        //   (b) below any unresolved saga prepare in this partition
        //       (MinUnresolvedPrepareOffsetForPartition), because the
        //       matching terminal - even one routed to this same partition -
        //       may itself be deferred, so _pendingTx must be reconstructed
        //       by a resumed replay that re-reads the prepare.
        // TryFlushRecoveredCeilingAsync owns both clamps.
        //
        // Clamp (a) reads a RESOLVABLE ledger rather than a monotonically
        // non-increasing scalar (issue #1831). The old scalar was only ever
        // lowered, so the first deferred mutation a partition emitted pinned
        // its ceiling for the whole remainder of the replay and left every
        // further advance to the post-pass-2 reconciliation - which only runs
        // when the entire replay fits inside the activation window. A backlog
        // large enough to outrun that window therefore banked nothing, the
        // activation was torn down, and the next one replayed the identical
        // range: the #1513 livelock, reopened for any tree that uses range
        // deletes or atomic multi-key writes. With the ledger the ceiling
        // recovers the moment a deferred offset drains, here or in pass 2.

        // Slice width is owned by the reader, not by this loop and not by a
        // constant (issues #2742, #2899). The read that fills a slice was the
        // allocation this deployment could no longer afford, and the previous
        // loop had exactly one response to that: unwind the whole partition
        // replay. The next activation then re-read the identical window, failed
        // identically, and banked nothing - 3,080 stalled replays on one tree,
        // with the checkpoint frozen for the entire census. Width is now
        // something the replay can spend to keep going, at every site that
        // replays rather than only at this one.
        //
        // The bound is newestOffset, not head (issue #3489): head is the
        // exclusive next sequence while the reader's upper bound is inclusive,
        // so bounding by head asked for an offset that does not exist and the
        // loop paid one extra, empty read after the last real entry.

        while (fromExclusive < newestOffset)
        {
            cancellationToken.ThrowIfCancellationRequested();

            IReadOnlyList<CommitLogSliceEntry> slice;
            var sliceStarted = AwaitDiagnostics.StartedAt();
            try
            {
                slice = await ReadAgainPastDeadlineAsync(() => sliceReader.ReadSliceAsync(
                    fromExclusive,
                    newestOffset,
                    (ex, narrowedTo) => ReplayLogger(context)?.LogWarning(
                        ex,
                        "Leaf {GrainId} replay of tree {TreeId} partition {Partition} could not afford a commit-log "
                        + "read from offset {FromExclusive}; narrowing the slice budget to {SliceBudget} entries and "
                        + "Replay had scanned through offset {MaxScanned}; any safe prefix is already banked.",
                        context.GrainId,
                        treeId,
                        partition,
                        fromExclusive,
                        narrowedTo,
                        maxScanned),
                    cancellationToken), cancellationToken);
                if (AwaitDiagnostics.Enabled)
                {
                    _replaySlicesRead++;
                    _replaySliceEntries += slice.Count;
                    _replaySliceTicks += System.Diagnostics.Stopwatch.GetTimestamp() - sliceStarted;
                }
            }
            catch (Exception ex) when (IsReadMemoryPressure(ex))
            {
                // A single entry is the narrowest read there is, so there is
                // no smaller retry to make. Let the failure surface: the
                // activation must not come up serving a partition it did not
                // finish replaying. What makes this an exit rather than the
                // old livelock is that the checkpoint has MOVED - the next
                // activation replays a strictly shorter gap, which is a
                // strictly cheaper read.
                //
                // No flush is issued here, and the reason is narrower than
                // "the foot of the loop already flushed". The foot-of-loop
                // flush (issue #1513) is CALLED unconditionally after every
                // non-empty slice, but calling it is not the same as banking:
                // it clamps to the recovered ceiling and is skipped unless it
                // strictly advances the partition's position. What makes a
                // flush here pointless is that this path adds no progress the
                // foot of the loop has not already offered - the slice that
                // threw applied nothing. So a flush on this path can only
                // repeat an offer already made, at the single moment the
                // process is most starved. A perturbation arm that removed it
                // reddened nothing, which is the evidence rather than the
                // argument.
                //
                // That the absorbed prefix survives an interruption mid-replay
                // is pinned independently by
                // Cancellation_at_each_slice_boundary_banks_the_absorbed_prefix,
                // which interrupts at each slice boundary and asserts the
                // prefix banked. This throw is that same shape.
                //
                // One shape is exempt, and it is not this path's to repair:
                // when the ledger is unavailable and a deferred terminal sits
                // at the HEAD of the window, the ceiling clamps to the current
                // checkpoint and nothing banks, for an interrupted replay of
                // any kind. That is issue #2746, it predates this path (plain
                // cancellation reproduces it with none of this code present),
                // and it is unfixable here because the checkpoint is a single
                // watermark: an unapplied head offset admits no correct
                // checkpoint above the current one, however much of the rest
                // of the window was absorbed.
                ReplayLogger(context)?.LogError(
                    ex,
                    "Leaf {GrainId} replay of tree {TreeId} partition {Partition} could not afford even a "
                    + "single-entry commit-log read from offset {FromExclusive}. Replay had scanned through "
                    + "offset {MaxScanned}; any safe prefix was banked. This activation will fail and the next will resume from "
                    + "the shorter gap.",
                    context.GrainId,
                    treeId,
                    partition,
                    fromExclusive,
                    maxScanned);
                throw;
            }

            if (slice.Count == 0)
                break;

            // A permit holder advanced (issue #5877): both callers of this replay
            // hold a replay permit, so this is what lets admission tell slow
            // holders from stalled ones.
            NoteReplayHolderProgress();
            NoteReplayBarrierProgress();

            foreach (var entry in slice)
            {
                cancellationToken.ThrowIfCancellationRequested();
                // Maxima alone cannot certify the cache: a provider may return a
                // surviving suffix after trimming between classification and read.
                // An unfiltered slice proves it did not by being offset-dense. A
                // filtered slice is sparse by design (issue #3565), so here it is
                // held only to ascending offsets, and the caller proves its window
                // by the retained floor once the partition is read.
                if (replayOwnership.Filter.IsUnbounded
                        ? entry.Offset != maxScanned + 1
                        : entry.Offset <= maxScanned)
                    _warmCacheReplayFailed = true;

                // Issue #3601. A DeleteRange disjoint from this leaf's range is
                // consumed here, exactly like a sibling's Set: no deferral, no
                // ledger slot, no apply, and the scanned-through advance at the
                // foot of the loop carries the checkpoint past it. Deferring it
                // spent a durable ledger slot per range the leaf can never own
                // and, once the ledger filled, armed the flush clamp.
                //
                // A resident drive may have awaited this slice while a split
                // transferred and trimmed its right half (#5083). The captured
                // filter remains the read window; intersect it with the live
                // span so replay cannot restore those rows to the donor. Do not
                // broaden admission to the live span alone: filtered-out records
                // may carry routing metadata only. No await separates this check
                // from the key-scoped projection apply below.
                if (OwnsReplayedRecord(replayOwnership, entry.Mutation))
                {
                    var mutation = replayOwnership.OwnedPart(entry.Mutation);

                    // This entry is this leaf's own work: it either goes
                    // through ILeafProjection.Apply now, or is deferred to
                    // pass 2 where THIS leaf applies it. Either way it counts
                    // against MaxLeafReplayEntries, which is defined in
                    // exactly those terms.
                    appliedEntries++;

                    // Accumulated into the per-activation total HERE, as each
                    // entry is applied, rather than once per partition at the
                    // foot of this method (issue #2411).
                    //
                    // The bulk accumulation that used to do this sat AFTER the
                    // slice loop and carried a comment claiming the figure
                    // survived a cancellation. It did not, and could not: a
                    // cancelled replay throws out of the loop, so that
                    // statement was unreachable and every entry this partition
                    // had applied was discarded. The figure was therefore
                    // structurally ZERO on exactly the path that produces the
                    // cancellations issue #2411 needs to measure, and non-zero
                    // only for the rarer shape of a cancellation landing in a
                    // LATER partition than the one that did the work.
                    //
                    // That is worse than no measurement, because a zero is a
                    // readable value: it reports "this replay got nowhere" for
                    // a replay that got a long way, and the design question
                    // #2411 is blocked on turns on precisely that quantity -
                    // resuming a cancelled replay pays if and only if it gets
                    // substantially through its range. An always-zero reading
                    // argues against resumability from evidence that was never
                    // measured.
                    //
                    // One field increment per applied entry, inside a scan that
                    // already applies that entry to the projection.
                    _replayEntriesAppliedThisActivation++;

                    // OVER-BUDGET VERDICT (issue #2149). Emitted at the moment
                    // the exact per-leaf count first crosses the budget, and
                    // mid-scan rather than after the replay, so a teardown
                    // later in this activation cannot swallow it.
                    //
                    // This replaces the pre-check warning that compared the
                    // partition-wide gap against this per-leaf budget. At the
                    // measured fan-out of ~1,350 leaves per partition that
                    // comparison fired 19,639 times in 6.26 hours for leaves
                    // whose real work was order 10^2 against a 10^4 budget -
                    // one to two orders of magnitude BELOW budget. The count
                    // below cannot make that error: it is the same quantity
                    // the option documents.
                    //
                    // It also subsumes the detector's -1 sentinel exemption
                    // without needing one. A brand-new leaf is exempted there
                    // because head - (-1) charges it for every sibling's WAL
                    // contribution; here it is charged only for entries in its
                    // own range, so if it really does apply more than the
                    // budget, that is a true positive worth reporting.
                    if (!overBudgetWarned && maxLeafReplayEntries > 0 && appliedEntries > maxLeafReplayEntries)
                    {
                        overBudgetWarned = true;

                        // Tagged with the WAL partition as well as the tree
                        // (issue #2023). Partition is bounded by
                        // LatticeOptions.WalPartitions, so it is safe
                        // cardinality, and without it the counter cannot be
                        // split by the same axis the warning reports - leaving
                        // an operator who sees a rate spike with no way to tell
                        // whether one partition is hot or the whole tree is.
                        // The leaf identity is deliberately NOT a tag: leaf
                        // count is unbounded, so per-leaf detail belongs in the
                        // log line below, not in a time series.
                        LatticeMetrics.LeafActivationOverBudgetReplays.Add(
                            1,
                            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                            new KeyValuePair<string, object?>(LatticeMetrics.TagPartition, partition),
                            LatticeTenantLabel.ForTree(treeId));

                        // Gate on IsEnabled: the templated call would otherwise
                        // allocate a params object[] and box every argument on
                        // every over-budget activation even when warnings are
                        // filtered out.
                        //
                        // Also THROTTLE per (tree, leaf, partition). A cold
                        // start on a large volume re-activates these leaves
                        // continuously, and one warning per attempt buried a
                        // real deployment in 5,752 identical lines in fifteen
                        // minutes - enough to make the log useless for spotting
                        // the faults mixed in among them. The counter above
                        // already records every occurrence, so the log's job is
                        // only to say the condition is happening and let an
                        // operator find the checkpoint; the rate is a metric
                        // concern, not a logging one.
                        //
                        // The leaf id is load-bearing in both the key and the
                        // message (issue #2023). `partition` is the WAL
                        // partition ordinal, iterated [0, WalPartitions) inside
                        // EVERY leaf's activation - it does not identify a leaf.
                        // Keyed on (tree, partition) alone, the first leaf to
                        // trip the budget suppressed the warning for every other
                        // leaf in that tree and partition for a full minute, so
                        // consecutive lines were one-per-minute samples from
                        // arbitrary DIFFERENT leaves. Their checkpoints are not
                        // comparable, which made the "checkpoint that does not
                        // advance" criterion unevaluable and produced a false
                        // livelock report. That criterion is now evaluated in
                        // process by the stall check above; the qualification
                        // stays because it is also what makes successive lines
                        // for one leaf comparable to a human reader.
                        var overBudgetLogger = ResolveLogger();
                        if (overBudgetLogger is not null
                            && overBudgetLogger.IsEnabled(LogLevel.Warning))
                        {
                            // Two-tier per-leaf backoff PLUS the per-tree
                            // aggregate cap (issue #2100). The single-tier
                            // ShouldLogOverBudgetReplay entry point is
                            // deliberately NOT used here: it consults no
                            // aggregate cap, so routing the relocated
                            // warning through it would keep the per-leaf
                            // backoff while silently dropping the per-tree
                            // bound and the withheld-summary line that
                            // reports what the bound held back. Moving the
                            // warning to per-leaf units (issue #2149) must
                            // not cost the volume bound that made it
                            // affordable.
                            var logDecision = ClassifyOverBudgetReplayLog(treeId, ReplicaId, partition);

                            if (logDecision.SuppressedInClosedWindow > 0)
                            {
                                overBudgetLogger.LogWarning(
                                    "{Suppressed} further leaf partition replay(s) beyond the configured budget "
                                    + "on tree '{TreeId}' were not logged individually in the last window, to bound "
                                    + "this warning's share of the log. Every occurrence is still counted by the "
                                    + "orleans.lattice.leaf.activation_replays_over_budget metric, which is the "
                                    + "exact census; the lines above are a bounded sample of it. A leaf partition "
                                    + "reporting for the FIRST time is never withheld by this cap.",
                                    logDecision.SuppressedInClosedWindow,
                                    treeId);
                            }

                            if (logDecision.LogDetail)
                            {
                                overBudgetLogger.LogWarning(
                                    "Leaf projection for tree '{TreeId}' leaf '{Leaf}' WAL partition {Partition} is "
                                    + "replaying beyond the configured budget: it has taken {AppliedEntries} entries "
                                    + "through its projection rebuild seam, past MaxLeafReplayEntries {Budget} "
                                    + "(persistedCheckpoint {Checkpoint}, WAL partition head {Head}, partition gap "
                                    + "{Gap} entries). AppliedEntries is this leaf's OWN post-range-filter work and "
                                    + "is the quantity compared against the budget; Gap is the whole partition's "
                                    + "extent, shared with every sibling leaf pinned to it, and is only an upper "
                                    + "bound on it. The write-ahead log still covers the whole needed window, and "
                                    + "the replay flushes its checkpoint incrementally, so an activation torn down "
                                    + "early USUALLY banks durable forward progress. That is not unconditional: an "
                                    + "unresolved saga prepare clamps the incremental flush ceiling strictly below "
                                    + "its own offset, and while one is resident the activation banks nothing at "
                                    + "all (issue #2183). Activation may take longer than usual. A leaf whose "
                                    + "checkpoint does not advance at all is "
                                    + "reported separately as a fault, not by this line.",
                                    treeId,
                                    ReplicaId,
                                    partition,
                                    appliedEntries,
                                    maxLeafReplayEntries,
                                    checkpoint,
                                    head,
                                    gap);
                            }
                        }
                    }

                    // Defer saga terminals AND DeleteRange to pass 2:
                    // - Terminals: see the DeferredTerminal docstring
                    //   for the multi-partition saga atomicity rationale.
                    // - DeleteRange: ApplyDeleteRange iterates the leaf's
                    //   Cache at the moment of apply to tombstone every
                    //   in-range key, but under multi-partition pass 1
                    //   the Cache is still being rebuilt across partitions.
                    //   A DeleteRange that lands in partition 2 but whose
                    //   target Set entries land in partition 5 would
                    //   tombstone nothing in pass 1 (Cache empty for that
                    //   key range) and then the Sets in partition 5 would
                    //   replay AFTER the tombstone, leaving the keys
                    //   visible. Deferring DeleteRange to pass 2 (after
                    //   every Set has populated the Cache) restores the
                    //   tombstone-after-its-targets ordering invariant.
                    //
                    // Both rationales are about entries in OTHER partitions
                    // that pass 1 has not absorbed yet, so both evaporate once
                    // every other partition is absorbed - which is exactly what
                    // drainDeferredInline reports. Applying in place then costs
                    // nothing in safety and keeps the flush ceiling moving for
                    // the rest of the scan (issue #1831).
                    var isCopyOfEnd = copiesOfEnds is not null && IsOtherShardsCopyOfEnd(entry.Mutation);
                    List<DeferredTerminal>? needless = null;
                    if (copiesOfEnds is not null && !isCopyOfEnd && entry.Mutation.Kind is MutationKind.TxCommit or MutationKind.TxAbort
                        && _pendingTx?.ContainsKey(entry.Mutation.TransactionId) == true)
                    {
                        needless = copiesOfEnds!.NoteOwnRead(entry.Mutation.TransactionId);
                        foreach (var copy in needless ?? [])
                        {
                            deferredOffsets.Resolve(copy.Partition, copy.Offset);
                            ResolveUnresolvedReplayWork(copy.Partition, copy.Offset, hasNoEffect: true);
                        }
                    }

                    var waitsForDeletes = recentCommits is not null
                        && !isCopyOfEnd
                        && entry.Mutation.Kind == MutationKind.TxCommit
                        && _pendingTx?.ContainsKey(entry.Mutation.TransactionId) == true
                        && (recentCommits.Count > 0 || hasCommitsLeftOver || IsCrdtTree || _pendingTxDeltas?.ContainsKey(entry.Mutation.TransactionId) == true);
                    if (drainDeferredInline && !waitsForDeletes && !isCopyOfEnd && entry.Mutation.Kind == MutationKind.TxCommit)
                        SettleHeldRangeDeletesFor(entry.Mutation.TransactionId, deferredTerminals);

                    if (isCopyOfEnd && copiesOfEnds!.IsNeedless(entry.Mutation.TransactionId))
                    {
                        // This shard's own end is held already, and is kept until it has been applied.
                        copiesOfEnds.NoteDropped(entry.Mutation.TransactionId);
                        await ApplyCommitsPastWindowAsync(recentCommits!, copiesOfEnds, deferredTerminals, deferredOffsets);
                    }
                    else if (entry.Mutation.Kind is MutationKind.TxCommit or MutationKind.TxAbort
                        or MutationKind.DeleteRange
                        && (!drainDeferredInline || waitsForDeletes || isCopyOfEnd))
                    {
                        if (waitsForDeletes)
                        {
                            HoldRecentCommit(recentCommits!, new DeferredTerminal(partition, entry.Offset, entry.Mutation), deferredTerminals);
                            copiesOfEnds!.NoteCommitHeld(entry.Mutation.TransactionId);
                            copiesOfEnds.NoteDropped(entry.Mutation.TransactionId, needless?.Count ?? 0);
                        }
                        else if (isCopyOfEnd)
                            copiesOfEnds!.Hold(new DeferredTerminal(partition, entry.Offset, mutation));
                        else
                            deferredTerminals.Add(new DeferredTerminal(partition, entry.Offset, mutation));

                        // Issue #2165. Recording the deferred mutation durably
                        // is what lets the ceiling advance past it: a resumed
                        // activation reconstructs it from state instead of
                        // re-reading it, so this partition banks progress even
                        // though it is not the one pass 1 absorbs last. Only
                        // when the ledger is full does the offset go back on
                        // the in-memory clamp, which is the pre-#2165
                        // behaviour.
                        //
                        // Issue #2746. maxScanned has not yet taken THIS entry
                        // into account (it advances at the foot of the loop),
                        // so it is exactly "the highest offset already consumed
                        // below this one". Handing it and the window's opening
                        // checkpoint to the ledger is what lets the ledger tell
                        // a refusal that merely slows this partition down from
                        // one that freezes it outright - see
                        // RefusalWouldFreezePartition.
                        if (!TryRecordUnresolvedReplayWork(
                                partition,
                                entry.Offset,
                                mutation,
                                maxDurableUnresolvedWork,
                                consumedBelowOffset: maxScanned,
                                windowStartCheckpoint: checkpoint))
                        {
                            deferredOffsets.Add(partition, entry.Offset);
                            _refusedReplayWork ??= (partition, entry.Offset);

                            // Issue #2756. The fall-back above is the only clamp
                            // that can fire on a tree running no sagas, and it
                            // can pin this partition's checkpoint and so block
                            // WAL reclamation for the whole tree - yet it was
                            // previously silent. Without this a frozen tree is
                            // indistinguishable between "the clamp is pinning
                            // the checkpoint" and "the clamp never fired". The
                            // prepare-path counter is not a proxy: it is a
                            // different ledger arm and is blind at exactly the
                            // resting-at-cap value this drop implies.
                            LatticeMetrics.LeafDeferredTerminalsDroppedAtCap.Add(
                                1,
                                new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                                new KeyValuePair<string, object?>(LatticeMetrics.TagPartition, partition),
                                LatticeTenantLabel.ForTree(treeId));
                        }

                        if (recentCommits is not null)
                            await ApplyCommitsPastWindowAsync(recentCommits, copiesOfEnds!, deferredTerminals, deferredOffsets);
                    }
                    else
                    {
#if LATTICE_DIAG
                        DiagSink.Write($"[DIAG replay-apply] gid={context.GrainId} partition={partition} offset={entry.Offset} kind={entry.Mutation.Kind} key='{entry.Mutation.Key}' shardIndex={entry.Mutation.ShardIndex}");
#endif
                        // Issue #3084. The apply is the one large allocation in
                        // this loop (it hydrates the target block and
                        // materialises the record's value), so it is where a
                        // process under memory pressure fails - the field
                        // stack is ApplySet -> LeafEntryCache.HydrateBlock ->
                        // OutOfMemoryException. Before this guard that failure
                        // escaped the per-entry loop and skipped the
                        // foot-of-slice flush below, so every entry already
                        // applied from this slice was discarded with the
                        // activation and the attempt banked NOTHING. The retry
                        // then re-read the identical slice from the identical
                        // offset and failed identically.
                        //
                        // That zero is what closes the loop: a checkpoint that
                        // never advances holds the whole-tree WAL GC pin, an
                        // unreclaimed WAL keeps memory pressure high, and the
                        // pressure is what made the entry unapplyable. Under a
                        // fixed memory grant there is no exit, which is why the
                        // field census recorded 145 executed GC passes and 0
                        // reclaimed. Banking the prefix supplies the exit: the
                        // next activation resumes from a strictly shorter gap.
                        //
                        // What this deliberately does NOT do is skip the entry.
                        // The ceiling is maxScanned, assigned BELOW this block,
                        // so the failed entry is excluded. Earlier skipped
                        // entries can be included because they do not belong to
                        // this leaf; advancing past an owned, unapplied entry
                        // would be silent data loss - strictly worse than the stall.
                        //
                        // The catch is not narrowed to memory-pressure types.
                        // Banking progress that genuinely happened is correct
                        // whatever stopped the next entry, and narrowing it
                        // would leave the same discard-everything behaviour on
                        // every other apply fault. Cancellation is excluded so
                        // teardown semantics are untouched (issue #2746 owns
                        // the interrupted-replay case, and it is not fixable
                        // here).
                        try
                        {
                            var applyStarted = AwaitDiagnostics.StartedAt();
                            using (LatticeApplyOffsetContext.BeginScope(partition, entry.Offset))
                            {
                                await ApplyReplayMutationAsync(mutation);
                            }

                            if (applyStarted != 0)
                                _replayApplyTicks += System.Diagnostics.Stopwatch.GetTimestamp() - applyStarted;
                        }
                        catch (Exception applyFailure) when (applyFailure is not OperationCanceledException)
                        {
                            await BankAppliedPrefixAfterApplyFailureAsync(
                                context,
                                treeId,
                                partition,
                                maxScanned,
                                entry.Offset,
                                deferredOffsets,
                                projection,
                                applyFailure,
                                cancellationToken);
                            throw;
                        }

                        // An applied-but-unresolved saga prepare pins the
                        // ceiling for the same reason a deferred terminal does:
                        // it lives only in the activation-scoped _pendingTx
                        // bucket, which no snapshot captures. Recording it
                        // durably lifts that clamp too - see
                        // MinUnresolvedPrepareOffsetForPartition, which skips
                        // every recorded offset.
                        //
                        // Issue #2183. The prepare and the deferred terminal
                        // are NOT symmetric at the cap, though. A deferred
                        // terminal that cannot be recorded (ledger full) is
                        // safe to drop back onto the in-memory clamp: pass 2
                        // still drains it, so the clamp is released within the
                        // activation and the partition banks progress on the
                        // next one - the "slow but safe" degradation the cap
                        // was designed for. An unresolved prepare has no
                        // terminal to drain: nothing releases its clamp until
                        // its saga terminates, which for a genuinely orphaned
                        // prepare (registry InFlight forever) is never. So a
                        // prepare that is dropped at the cap pins the ceiling
                        // at (prepare - 1) PERMANENTLY, and the leaf banks zero
                        // forward progress across every future activation. This
                        // is the latent defect issue #2183 fixes, proven by the
                        // two-arm control in BPlusLeafGrainTests.ReplayFlushCeiling
                        // (a dropped prepare never advances the checkpoint; a
                        // recorded one does). It is NOT the freeze observed on
                        // the deployed repocontext leaf: that leaf's durable row
                        // was measured near-empty, so its cap was never hit, and
                        // its freeze is an activation aborted mid-replay by a
                        // digest-publish timeout (issue #2220) - a different
                        // mechanism on a disjoint path.
                        //
                        // A resident prepare must therefore be recorded
                        // unconditionally whenever the ledger is enabled: it is
                        // never safe to drop, because dropping it also risks
                        // losing an aged-out commit whose terminal truncated on
                        // another partition (the hazard #2190 preserves InFlight
                        // prepares for). The cap continues to bound the deferred
                        // terminals that CAN be safely re-read. When the ledger
                        // is disabled (cap <= 0) the in-memory clamp is the only
                        // protection and the prepare pins the ceiling exactly as
                        // before, which the no-ledger degradation tests assert.
                        if (entry.Mutation.IsPrepared && !IsSettledChange(entry.Mutation, entry.Offset))
                        {
                            if (RecordUnresolvedPreparesBeyondCap && maxDurableUnresolvedWork > 0)
                            {
                                EnsureUnresolvedPrepareRecorded(
                                    partition, entry.Offset, entry.Mutation, maxDurableUnresolvedWork);
                            }
                            else
                            {
                                // Issue #2183's control seam, reproducing the
                                // pre-#2183 behaviour in which a prepare went
                                // through the capped path and was DROPPED once
                                // the ledger filled. It is deliberately opted
                                // OUT of issue #2746's liveness-priority
                                // admission: the arm exists to reproduce the
                                // old drop, so admitting the offer here would
                                // silently disarm the control and the two arms
                                // would stop differing in the fix. The operands
                                // below make RefusalWouldFreezePartition false
                                // by construction.
                                if (!TryRecordUnresolvedReplayWork(
                                        partition,
                                        entry.Offset,
                                        entry.Mutation,
                                        maxDurableUnresolvedWork,
                                        consumedBelowOffset: long.MaxValue,
                                        windowStartCheckpoint: long.MinValue)
                                    && _pendingTx?.ContainsKey(entry.Mutation.TransactionId) == true)
                                {
                                    NotePrepareRecord(partition, entry.Offset, entry.Mutation);
                                }
                            }
                        }
                    }
                }
#if LATTICE_DIAG
                else
                {
                    DiagSink.Write($"[DIAG replay-skip] gid={context.GrainId} partition={partition} offset={entry.Offset} kind={entry.Mutation.Kind} key='{entry.Mutation.Key}' mutShard={entry.Mutation.ShardIndex} leafShard={state.State.ShardIndex} low='{state.State.LowKeyInclusive ?? "<null>"}' high='{state.State.HighKeyExclusive ?? "<null>"}'");
                }
#endif

                // SCANNED-through advance (issue #2270). Deliberately OUTSIDE
                // the ShouldApplyDuringReplay block above: an entry this leaf
                // skipped as another leaf's work still moves the checkpoint,
                // because the checkpoint records how far this leaf has READ
                // the partition, not how much of it was its own. Moving this
                // inside the filter is a severe regression, not a tightening -
                // see the declaration of maxScanned above.
                //
                // Since the key-range push-down (issue #3565) most such entries
                // never reach this loop at all: storage drops them, and the slice
                // is no longer offset-dense. The advance still covers them,
                // because the reader always delivers the window's last examined
                // entry - routing-only when it is foreign - so the next offset
                // this loop sees is at or beyond every record that was dropped.
                if (entry.Offset > maxScanned)
                    maxScanned = entry.Offset;

                if (maxRecordsPerTurn > 0 && ++recordsSinceYield >= maxRecordsPerTurn)
                {
                    recordsSinceYield = 0;
                    var yieldStarted = AwaitDiagnostics.StartedAt();
                    await Task.Yield();
                    if (yieldStarted != 0)
                        _replayYieldTicks += System.Diagnostics.Stopwatch.GetTimestamp() - yieldStarted;
                }
            }

            var lastOffset = slice[^1].Offset;
            if (lastOffset <= fromExclusive)
                break;
            fromExclusive = lastOffset;
            if (progress is not null)
            {
                progress.Scanned = lastOffset;
            }

            // Incremental checkpoint flush over the safe contiguous prefix
            // (issue #1513), clamped by TryFlushRecoveredCeilingAsync so it can
            // never license a checkpoint (or the materialiser pin) past a
            // not-yet-durably-applied offset.
            var flushStarted = AwaitDiagnostics.StartedAt();
            await TryFlushRecoveredCeilingAsync(
                partition,
                maxScanned,
                deferredOffsets,
                projection,
                cancellationToken);
            if (flushStarted != 0)
                _replayCeilingFlushTicks += System.Diagnostics.Stopwatch.GetTimestamp() - flushStarted;
        }

        if (recentCommits is not null)
            deferredTerminals.AddRange(recentCommits);
        if (copiesOfEnds is not null)
            deferredTerminals.AddRange(copiesOfEnds.StillWaiting);

        // Issue #6877. A partition trimmed through before this leaf ever
        // checkpointed it has nothing left to read, so the scan above cannot
        // move the checkpoint off -1, the never-written release can never fire,
        // and the leaf's (Zero, -1) block pin holds the whole tree's WAL for
        // ever. Every offset at or below the trim watermark is unreadable to
        // every replay from every start, so the scanned-through position starts
        // at the trim floor instead; LeafTrimFloorSeedCore states the bounds and
        // why the seed cannot lose data. The watermark is read only in that
        // state, which the seed itself ends.
        if (LeafTrimFloorSeedCore.NeedsProbe(
                GetPersistedCheckpointForPartition(partition), checkpoint, maxScanned, newestOffset))
        {
            var seed = LeafTrimFloorSeedCore.Resolve(
                GetPersistedCheckpointForPartition(partition),
                checkpoint,
                maxScanned,
                newestOffset,
                await TryReadTrimWatermarkAsync(treeId, partition, cancellationToken));
            if (seed > maxScanned)
            {
                maxScanned = seed;
                if (progress is not null)
                {
                    progress.Scanned = seed;
                }
            }
        }

        // Pass 1 flushes the checkpoint incrementally over the strictly
        // contiguous, fully-applied prefix (the TryFlushRecoveredCeilingAsync
        // clamps above), so partial replay progress is durable across a
        // mid-replay teardown (issue #1513). What it deliberately does NOT do
        // here is advance the checkpoint to the FULL maxScanned: a partition
        // may still hold an undrained deferred terminal or an unresolved
        // prepare below maxScanned, so the remaining advance up to maxScanned
        // is left to the post-pass-2 reconciliation step in
        // ReplayWalSinceCheckpointAsync, which waits until every deferred
        // terminal has applied (lifting the pending-tx clamps) before advancing
        // each partition's persisted checkpoint to its maxScanned. The
        // incremental flush is bounded strictly below those pending offsets by
        // construction, so it never over-advances: (a) a partition that
        // observed a prepare in pass 1 is held behind the prepare's offset, and
        // (b) a partition that deferred a terminal is held behind that
        // terminal's offset until it drains. Returning the per-partition
        // maxScanned here gives the caller the data it needs to do the
        // post-pass-2 advance with full knowledge of every partition's outcome.
        // The retire arm, on the same quantity as the commit arm above and as
        // its exact complement. A leaf whose own applied-entry count came in
        // within budget has ended its run of the condition, so its throttle
        // stamp is retired and a later regression reports at the base interval
        // rather than inheriting accumulated backoff (#2100). This is
        // deliberately NOT gated on the detector's verdict: that is the
        // partition-wide gap, and retiring on it leaves the window
        // gap > budget && applied <= budget permanently un-retired.
        if (!overBudgetWarned && maxLeafReplayEntries > 0 && appliedEntries <= maxLeafReplayEntries)
            RetireOverBudgetLogStamp(treeId, ReplicaId, partition);

        // The per-activation applied-entry total is accumulated at the apply
        // site inside the slice loop above, NOT here. It used to be added once
        // per partition at this point, which discarded the whole of a
        // partition's work whenever the replay was cancelled inside it - see
        // the comment at that site (issue #2411).

        return (Advanced: maxScanned > checkpoint, MaxScanned: maxScanned);
    }

    /// <summary>
    /// Reads <paramref name="partition"/>'s trim watermark for the trim-floor seed
    /// of issue #6877, or <see langword="null"/> when the shard cannot vouch for
    /// one or the read faults. Fails closed: no watermark seeds nothing, so the
    /// partition keeps its block pin exactly as before.
    /// </summary>
    private async Task<long?> TryReadTrimWatermarkAsync(
        string treeId, int partition, CancellationToken cancellationToken)
    {
        try
        {
            return await ReplaySliceReader.AwaitProviderReadAsync(
                grainFactory.GetGrain<IWalShardGrain>($"{treeId}/{partition}")
                    .GetTrimWatermarkAsync(cancellationToken),
                cancellationToken);
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            return null;
        }
    }

    private static ILogger? ReplayLogger(IGrainContext context) =>
        context.ActivationServices?
            .GetService<ILoggerFactory>()?
            .CreateLogger<BPlusLeafGrain>();

    /// <summary>
    /// Reports whether a failed commit-log read means "this machine cannot
    /// afford this read right now" rather than "this read is wrong".
    /// </summary>
    /// <remarks>
    /// The distinction decides whether narrowing the window is a sensible
    /// response, and it is the only reason narrowing is safe to do
    /// automatically: a corrupt log, a missing offset, or a cancelled
    /// activation would fail identically at every width, so retrying them
    /// smaller would just spend the activation window discovering that. A
    /// resource verdict is the one failure class where a smaller attempt is
    /// genuinely a different attempt.
    /// <para>
    /// The chain is walked rather than matched on the outermost type
    /// because the read crosses a grain boundary and is wrapped on the way
    /// back, and <see cref="OutOfMemoryException"/> is accepted alongside the
    /// typed verdict because a provider that has not been taught to raise
    /// the typed one still fails for exactly this reason. Matching only the
    /// typed exception would quietly restrict the fix to the file provider.
    /// </para>
    /// </remarks>
    internal static bool IsReadMemoryPressure(Exception? exception)
    {
        for (var depth = 0; exception is not null && depth < 16; depth++)
        {
            switch (exception)
            {
                case WalReadUnderPressureException:
                case OutOfMemoryException:
                    return true;
                case AggregateException aggregate:
                    foreach (var inner in aggregate.InnerExceptions)
                    {
                        if (IsReadMemoryPressure(inner))
                        {
                            return true;
                        }
                    }

                    return false;
            }

            exception = exception.InnerException;
        }

        return false;
    }

    /// <summary>
    /// Best-effort resolution of the leaf's current slot-ownership map for the
    /// activation-time replay filter. Returns the routing map published for
    /// <paramref name="treeId"/> when (a) this leaf carries a non-null
    /// <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.ShardIndex"/> and (b) that shard index is
    /// actually referenced by the map's physical shard set. In every other
    /// case - a system tree, a legacy slot-less leaf, a registry lookup that
    /// returns no map or throws, or a map drawn from a foreign physical shard
    /// space - this returns <see langword="null"/> so
    /// <see cref="ShouldApplyDuringReplay"/> falls back to the legacy
    /// stamped-<see cref="LatticeMutation.ShardIndex"/> axis. The guard is what
    /// makes the map-based ownership resolution safe to enable unconditionally:
    /// a transient registry failure or a mismatched map can never cause a leaf
    /// to reject its own writes.
    /// <para>
    /// System trees (IDs starting with
    /// <see cref="LatticeConstants.SystemTreePrefix"/>) skip the registry lookup
    /// entirely. The registry is itself backed by the
    /// <see cref="LatticeConstants.RegistryTreeId"/> system tree, so a registry
    /// leaf that called back into the (non-reentrant, singleton) registry grain
    /// during its own activation - which happens inside the registry's own
    /// write turn - would deadlock. System trees never undergo the adaptive
    /// shard split that this slot-ownership resolution guards against, so the
    /// legacy stamp axis is always correct for them. This mirrors the
    /// system-tree guard every other leaf-to-registry call site uses.
    /// </para>
    /// </summary>
    /// <param name="treeId">The tree.</param>
    /// <param name="isOpening">Whether the leaf opens, and not one that is open reads on. Beside a silo of an older build it then takes the slots it has given away for ones that may be on their way back.</param>
    private async Task<ShardMap?> ResolveReplayShardMapAsync(string treeId, bool isOpening = false)
    {
        if (state.State.ShardIndex is not int leafShardIndex)
            return null;

        // The registry is backed by a system tree; a system-tree leaf must
        // never call the registry during activation or it deadlocks the
        // singleton registry grain inside its own write turn.
        if (treeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
            return null;

        // The lookup is made under the replay's permit, after acquisition so the map is
        // current. It keeps the permit (issue #6166): it returned it for the call (issue
        // #5775) only because the registry's system-tree leaves replayed under the same
        // gate, and since #6270 they are exempt from it, so the call needs no permit.
        // Returning it re-queued the replay behind every waiter - seconds per activation
        // in a cold mass activation.
        try
        {
            var registry = grainFactory.GetLatticeRegistry();
            var map = await registry.GetShardMapAsync(treeId);
            if (map is not null && map.GetPhysicalShardIndices().Contains(leafShardIndex))
            {
                // A fold can bring back slots that this leaf has given away. Its coordinator notes that in the map before the last copy, but one of v10.6.0 does not. An opening would then pass over the rows it was sent,
                // and once its snapshot is past them they are lost if the other shard's leaf opens too (issue #7131). A leaf that is open has them, and does not read an old delete of its own before the copy it is still to
                // get (IsMergedInto).
                if (!isOpening)
                    return map;
                // Before its last copy a fold has passed on the changes of open batches. An opening that passes over them and stores how far it has read never gets to know those batches, and a write or delete
                // of the key, once the slots are here, takes their changes for ended ones.
                var coming = map.SlotsOfStartedFoldsInto(leafShardIndex);
                if (state.State.MovedAwaySlots is { Length: > 0 } away && state.State.MovedAwayVirtualShardCount == map.VirtualShardCount
                    && context.ActivationServices?.GetService<IRoutedIncarnationGate>() is { MayRunOlderSilo: true })
                    coming = coming is null ? away : [.. coming.Union(away).Order()];
                return coming is null ? map : map.WithSlotsMaybeComingBack(coming);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // Best-effort: a registry hiccup must never block leaf recovery.
            // Fall back to the stamp-based filter (pre-#909 behaviour).
        }

        return null;
    }

    /// <summary>
    /// Per-WAL-entry filter for the activation-time materialiser.
    /// Decides whether a given WAL entry should be replayed against
    /// this leaf's projection, keyed on the leaf's slot ownership and on
    /// the leaf's persisted [<see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.LowKeyInclusive"/>,
    /// <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.HighKeyExclusive"/>) ownership
    /// range.
    /// <para>
    ///     <see cref="MutationKind.Set"/> /
    ///     <see cref="MutationKind.Delete"/> are applied iff the entry's
    ///     <see cref="LatticeMutation.Key"/> is owned by this leaf's
    ///     shard <em>and</em> the key falls in the leaf's persisted
    ///     ownership range. Shard ownership is resolved positively by
    ///     the key's virtual slot under
    ///     <paramref name="currentShardMap"/> when one is available
    ///     (<c>currentShardMap.Resolve(key) == leafShardIndex</c>);
    ///     otherwise it falls back to the stamped
    ///     <see cref="LatticeMutation.ShardIndex"/>. Resolving by slot
    ///     rather than by the stamp is what keeps a shadow-forwarded
    ///     record (a post-split write routed to the donor for an
    ///     already-moved slot, forwarded into the target's WAL with the
    ///     donor's stamp) applied on the target leaf that now owns the
    ///     slot, while still dropping genuine sibling-shard data that a
    ///     shared WAL partition multiplexes through (its slot resolves
    ///     to another shard) and donor orphans on the donor leaf (their
    ///     slot has moved away). The range check is open on either side
    ///     - a <see langword="null"/> bound means "no constraint on
    ///     that side", used for the chain's leftmost and rightmost
    ///     leaves and for legacy state shapes that pre-date the slot.
    ///     Keying on key-range (not on authoring leaf grain id) is
    ///     essential for the rebuild-from-WAL scenario: a leaf born from
    ///     a split has no Entries until replay populates them, and the
    ///     entries that belong to it were authored by the donor sibling
    ///     pre-split. Pre-Option A leaves whose
    ///     <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.ShardIndex"/> slot is null
    ///     apply unconditionally on the shard axis; leaves with both
    ///     range bounds null apply unconditionally on the range axis -
    ///     both axes preserve the legacy V1 single-leaf-per-shard
    ///     semantics so a legacy-shaped state must not start dropping
    ///     its own writes after a binary upgrade.
    /// </para>
    /// <para>
    ///     <see cref="MutationKind.Tombstone"/> reap envelopes
    ///     authored by <c>CompactTombstonesAsync</c> are gated by the
    ///     same shard-and-range filter as <see cref="MutationKind.Set"/>
    ///     / <see cref="MutationKind.Delete"/>: a sibling leaf's reap
    ///     must not unintentionally remove keys from this leaf's
    ///     projection. Reap envelopes that pass the filter route into
    ///     <c>ApplyTombstoneReap</c> which physically removes the
    ///     stamped key iff the existing entry is still a tombstone or
    ///     an expired live entry.
    /// </para>
    /// <para>
    ///     <see cref="MutationKind.DeleteRange"/> passes the filter
    ///     whichever shard logged it, and the handler decides per row: one
    ///     that another shard logged removes only what this leaf knows from
    ///     another shard's records (issue #7052). The handler iterates this
    ///     leaf's own entries only, so the call is naturally a no-op on
    ///     leaves that own no keys in the range. Replay nonetheless consumes a range disjoint from the
    ///     leaf's bounds, or one that lists no key of the leaf, before it reaches the deferral decision (see
    ///     <see cref="LeafReplayOwnership.IsDisjointRangeDelete"/>, issue
    ///     #3601), so it never occupies a durable unresolved-work slot.
    /// </para>
    /// <para>
    ///     <see cref="MutationKind.TxCommit"/> /
    ///     <see cref="MutationKind.TxAbort"/> are applied
    ///     whichever shard logged them: a key that came here from
    ///     another shard needs that shard's. A batch over several
    ///     shards has one in the log of each, and this leaf reads
    ///     them all (see <see cref="IsOtherShardsCopyOfEnd"/>). The
    ///     per-leaf <c>_recentlyTerminal</c> dedup makes a terminal
    ///     whose pending bucket is empty a trivial no-op.
    /// </para>
    /// <para>
    ///     Unknown <see cref="MutationKind"/> values are dropped -
    ///     defensive forward-compat against future kinds whose replay
    ///     semantics the materialiser has not been taught.
    /// </para>
    /// </summary>
    internal static bool ShouldApplyDuringReplay(
        in LatticeMutation mutation,
        int? leafShardIndex,
        string? lowKeyInclusive,
        string? highKeyExclusive,
        ShardMap? currentShardMap) => mutation.Kind switch
    {
        MutationKind.Set or MutationKind.Delete or MutationKind.Tombstone =>
            OwnsKeyDuringReplay(mutation.Key, mutation.ShardIndex, leafShardIndex, lowKeyInclusive, highKeyExclusive, currentShardMap),
        MutationKind.DeleteRange => true,
        MutationKind.TxCommit => true,
        MutationKind.TxAbort => true,
        _ => false,
    };

    /// <summary>
    /// <see cref="ShouldApplyDuringReplay"/> for a record of <paramref name="key"/> that the shard
    /// <paramref name="recordShardIndex"/> logged.
    /// </summary>
    internal static bool OwnsKeyDuringReplay(
        string key,
        int recordShardIndex,
        int? leafShardIndex,
        string? lowKeyInclusive,
        string? highKeyExclusive,
        ShardMap? currentShardMap) =>
        IsShardOwnedDuringReplay(key, recordShardIndex, leafShardIndex, currentShardMap)
        && SplitBoundary.Owns(key, lowKeyInclusive, highKeyExclusive);

    /// <summary>
    /// Shard-axis half of <see cref="ShouldApplyDuringReplay"/>. A
    /// slot-less (legacy) leaf owns every shard-axis entry. Otherwise the
    /// entry is owned iff the current routing map resolves its key's slot to
    /// this leaf's shard; when no map is available the legacy stamped
    /// <see cref="LatticeMutation.ShardIndex"/> is used instead.
    /// <para>
    /// While a fold makes its last copy the map still routes the slots to the donor, so a record
    /// of such a slot is also owned by the survivor when it was logged for the survivor
    /// (issue #6978). That keeps what the survivor held before it restarted: the copied rows and
    /// tombstones, and, in a fold back onto a split's source, the rows that source had kept
    /// sealed. The donor's own records are in the same log and stay the donor's.
    /// </para>
    /// </summary>
    private static bool IsShardOwnedDuringReplay(
        string key,
        int recordShardIndex,
        int? leafShardIndex,
        ShardMap? currentShardMap)
    {
        if (leafShardIndex is not int shard)
            return true;

        if (currentShardMap is not null)
        {
            var slot = ShardMap.GetVirtualSlot(key, currentShardMap.VirtualShardCount);
            return currentShardMap.Slots[slot] == shard
                || (recordShardIndex == shard && currentShardMap.IsFoldingInto(slot, shard));
        }

        return recordShardIndex == shard;
    }
}
