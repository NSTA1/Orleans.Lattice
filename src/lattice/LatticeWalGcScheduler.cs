using System.Collections.Immutable;
using System.Globalization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;
using Orleans.Storage;

namespace Orleans.Lattice;

/// <summary>
/// Per-silo background service that drives the WAL garbage collector
/// (<see cref="ILatticeWalGc"/>) for every registered tree on a
/// backlog-responsive cadence, so a durable-WAL host gets bounded WAL
/// retention without any caller invoking
/// <see cref="ILatticeWalGc.RunOnceAsync"/> and without depending on the
/// replication package.
/// <para>
/// The core library ships the WAL GC but, before this scheduler, the
/// only production driver of <see cref="ILatticeWalGc.RunOnceAsync"/>
/// was the replication package's per-tree maintenance grain. That left
/// two retention gaps: a durable-WAL host without replication never
/// trimmed its WAL at all, and every <i>non-replicated</i> tree in a
/// replicated host was never collected. Both grew without bound and
/// made <see cref="LatticeOptions.WalRetention"/> inert. This scheduler
/// closes the gap by running a GC pass for every tree the registry
/// reports, replicated or not.
/// </para>
/// <para>
/// <b>Startup stagger.</b> The first pass is deliberately not run at
/// activation time: it is offset by a random delay in
/// <c>[<see cref="LatticeOptions.WalGcStartupDelay"/> / 2,
/// <see cref="LatticeOptions.WalGcStartupDelay"/>)</c> (30 seconds by
/// default, so 15 to 30 seconds) so the silo finishes activating before
/// the scheduler adds WAL scan/trim I/O, and so a rolling cluster restart
/// does not align every silo's full-tree fan-out into a correlated I/O
/// storm. The window is capped at <see cref="LatticeOptions.WalGcInterval"/>
/// so a host configured with a short cadence is never made to wait longer
/// than one interval. Before this knob existed the stagger was drawn from
/// <c>[interval / 2, interval)</c>, which at the default hourly cadence put
/// the first pass 30 to 60 minutes out - so a box recreated more often than
/// that never reclaimed a single WAL entry.
/// </para>
/// <para>
/// <b>Backlog-responsive cadence.</b> Each tree carries an independent
/// interval inside the closed band
/// <c>[<see cref="LatticeOptions.WalGcMinInterval"/>,
/// <see cref="LatticeOptions.WalGcInterval"/>]</c>. A pass that trims at
/// least one entry - the direct observation that the tree had backlog above
/// the trim floor - snaps that tree back to the floor so a fast-growing log
/// keeps being collected; a pass that trims nothing doubles the tree's
/// interval up to the configured ceiling, so an idle tree geometrically
/// relaxes and costs nothing. Because the state is per tree, a busy tree
/// never drags a quiet one into a tight loop and a quiet one never delays a
/// busy one. Setting <see cref="LatticeOptions.WalGcMinInterval"/> to zero
/// collapses the band to a single value and restores a fixed-interval tick.
/// </para>
/// <para>
/// This changes only <i>when</i> a pass runs. What a pass may reclaim is
/// unchanged: trim eligibility and the coverage-gated trim floor live in the
/// GC itself and are neither consulted nor relaxed from here.
/// </para>
/// <para>
/// Running on every silo is safe and composes with the replication
/// maintenance grain: <see cref="ILatticeWalGc.RunOnceAsync"/> and the
/// underlying <see cref="IWalStorageProvider.TrimAsync"/> are
/// idempotent, the GC scan is conservative (it stops at the first
/// non-eligible entry and never trims past the minimum consumer cursor
/// or the leaf-materialiser checkpoint floor), and a silo that cannot
/// resolve a partition's pinned provider skips it. A redundant pass
/// from a sibling silo therefore at worst issues a duplicate trim that
/// the provider collapses to a no-op.
/// </para>
/// <para>
/// Enablement is controlled by <see cref="LatticeOptions.WalGcInterval"/>,
/// a global knob read from the default (unnamed) options; set
/// <see cref="TimeSpan.Zero"/> (or any non-positive value) to disable the
/// scheduler and restore the historical caller-driven behaviour. All three
/// cadence knobs are read once at start.
/// </para>
/// <para>
/// <b>Estate load shedding</b> (epic #6907, item #6912). Before it collects a
/// due tree the scheduler asks the silo's <see cref="IEstateLoadGate"/>. While
/// the grain-state target that holds the pin, offset and override-hold census
/// sheds, the whole pass is deferred: the tree keeps its due time and is asked
/// about again shortly, until its deferral is overdue. While a WAL partition's
/// target sheds, the pass skips only that target's partitions. Blocked-leaf
/// reactivation drives are deferred while any of their targets sheds, and run
/// one at a time when they do run. A deferred or skipped read never counts as
/// an empty census or an empty partition, so shedding only ever retains more
/// WAL; it never lifts a pin. See <c>LatticeWalGcScheduler.LoadShedding.cs</c>.
/// </para>
/// </summary>
internal sealed partial class LatticeWalGcScheduler(
    IGrainFactory grainFactory,
    ILatticeWalGc gc,
    IOptionsMonitor<LatticeOptions> optionsMonitor,
    ILogger<LatticeWalGcScheduler> logger,
    TimeProvider? timeProvider = null,
    BPlusTree.Grains.SnapshotPinCensus? snapshotPins = null,
    [FromKeyedServices(LatticeOptions.StorageProviderName)] IGrainStorage? leafStateStorage = null,
    BPlusTree.Grains.ILeafCursorReporter? cursorReporter = null,
    BPlusTree.LatticeOptionsResolver? optionsResolver = null,
    IWalOrphanPinSweepCoordinator? orphanSweepCoordinator = null,
    ILoggerFactory? loggerFactory = null,
    IEstateLoadGate? estateLoadGate = null,
    StorageTargetResolver? storageTargets = null) : BackgroundService, IWalOrphanPinSweepRunner
{
    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;

    /// <summary>
    /// The log category of the per-sweep floor-holder classification line, a
    /// child of this scheduler's own category. That line is a sampled diagnostic
    /// written on every sweep of a tree whose floor is held, healthy or not, so a
    /// host that wants it quiet can raise this category alone and keep the
    /// scheduler's state-change lines (repair episodes, unblocked trees, retired
    /// orphan pins). A filter on the parent category still covers it.
    /// </summary>
    internal const string FloorHolderClassificationLogCategory =
        "Orleans.Lattice.LatticeWalGcScheduler.FloorHolderClassification";

    /// <summary>
    /// The logger for <see cref="FloorHolderClassificationLogCategory"/>. Without a
    /// logger factory (a test constructing the scheduler directly) it is the
    /// scheduler's own logger.
    /// </summary>
    private readonly ILogger _floorHolderClassificationLogger =
        loggerFactory?.CreateLogger(FloorHolderClassificationLogCategory) ?? logger;

    /// <summary>
    /// The log category of the per-sweep and per-leaf progress lines of the
    /// dormant floor-holder repair arm ("driving N dormant floor-holding pins"
    /// and "drove leaf ... graded it on the offset axis"), a child of this
    /// scheduler's own category. Repair episodes recur on a healthy, written
    /// tree, so these lines are a steady stream; a host that wants them quiet
    /// can raise this category alone and keep the episode start and end lines,
    /// which summarise the same work. A filter on the parent category still
    /// covers it.
    /// </summary>
    internal const string FloorHolderRepairLogCategory =
        "Orleans.Lattice.LatticeWalGcScheduler.FloorHolderRepair";

    /// <summary>
    /// The logger for <see cref="FloorHolderRepairLogCategory"/>. Without a
    /// logger factory (a test constructing the scheduler directly) it is the
    /// scheduler's own logger.
    /// </summary>
    private readonly ILogger _floorHolderRepairLogger =
        loggerFactory?.CreateLogger(FloorHolderRepairLogCategory) ?? logger;

    /// <summary>
    /// Longest delay <see cref="Task.Delay(TimeSpan, TimeProvider, CancellationToken)"/>
    /// accepts. A larger value throws <see cref="ArgumentOutOfRangeException"/>
    /// synchronously, so every delay this scheduler arms is clamped to it
    /// first. None of the three cadence knobs
    /// (<see cref="LatticeOptions.WalGcInterval"/>,
    /// <see cref="LatticeOptions.WalGcMinInterval"/>,
    /// <see cref="LatticeOptions.WalGcStartupDelay"/>) carries an upper bound or
    /// is validated, so a startup stagger, cadence wait, or quiet backoff longer
    /// than this (a configured interval above roughly 49 days) would otherwise
    /// throw out of <see cref="SafeDelayAsync"/> and, because this is a
    /// <see cref="BackgroundService"/> under the default
    /// <see cref="BackgroundServiceExceptionBehavior.StopHost"/>, take the whole
    /// silo host down. Clamping wakes the scheduler at least this often to
    /// re-evaluate, which is strictly more collection than the extreme interval
    /// asked for, never less. This mirrors the guard
    /// <see cref="LatticeStorageUsagePoller"/> already applies to its
    /// <see cref="System.Threading.PeriodicTimer"/> cadence.
    /// </summary>
    private static readonly TimeSpan MaxSchedulableDelay = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    /// <summary>
    /// Per-tree cadence state, keyed by tree id. Bounded by the number of
    /// registered trees: an entry is seeded the first time a tree is seen and
    /// dropped once the registry stops reporting it, so a deleted tree cannot
    /// leak an entry for the life of the silo.
    /// <para>
    /// This and the fields below are confined to the single
    /// <see cref="ExecuteAsync"/> loop - the only thing that ever runs a pass -
    /// so they need no synchronisation.
    /// </para>
    /// </summary>
    private readonly Dictionary<string, TreeCadence> _cadence = new(StringComparer.Ordinal);

    /// <summary>
    /// Each tree's registry-pinned WAL partition count, refreshed at the top of
    /// every collection of that tree (issue #4238). Every consumer-id parse and
    /// every partition-addressed read in this class takes its count from here,
    /// never from <see cref="IOptionsMonitor{TOptions}"/>: the pin is set when
    /// the tree is registered and is immutable after it, so the configured
    /// value is wrong for any tree registered under a different one.
    /// <para>
    /// A tree with no entry - its resolve faulted on this pass - parses no
    /// consumer id at all, so it reaches no leaf and removes no pin until a
    /// later pass resolves it. Concurrent because a heal abandoned by a bounded
    /// await can still be reading it while the next tree's collection writes.
    /// </para>
    /// </summary>
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, int> _pinnedWalPartitions =
        new(StringComparer.Ordinal);

    /// <summary>
    /// Wait applied when a pass <b>succeeded</b> at reading the registry and
    /// observed no collectable tree - an empty registry, or one reporting only
    /// blank ids. Relaxes on each such pass exactly as a per-tree interval does,
    /// so a silo whose first tree is about to register still picks it up promptly
    /// while a permanently empty one settles at the configured ceiling.
    /// <para>
    /// Before issue #3064 this field also absorbed the <i>faulted</i> case, which
    /// is why it kept saying "or a registry that faulted". Those two are opposites:
    /// an empty registry is a correct observation that nothing needs doing, and
    /// relaxing all the way to <see cref="LatticeOptions.WalGcInterval"/> is right;
    /// a faulted enumeration is the absence of any observation, and relaxing to the
    /// same ceiling means an hour of blindness after the fault clears. The faulted
    /// case now has its own, far tighter ladder in <see cref="_faultWait"/>.
    /// </para>
    /// </summary>
    private TimeSpan _quietWait;

    /// <summary>
    /// Wait applied when a pass <b>failed</b> to read the registry at all (issue
    /// #3064). A separate ladder from <see cref="_quietWait"/>, capped at
    /// <see cref="FaultRetryCeiling"/> rather than the configured GC interval.
    /// <para>
    /// The cap is the entire point. A faulted pass has learned nothing, so the
    /// wait it picks is the operator's blindness window: the scheduler cannot
    /// notice the fault clearing until it next tries. Sharing the quiet ceiling
    /// made that window an hour, and the fault that motivated this issue cleared
    /// long before the scheduler looked again - the subsystem was healthy and idle
    /// at the same time, with nothing emitted to say so.
    /// </para>
    /// <para>
    /// Reset to the floor by any pass whose enumeration succeeded, <b>including one
    /// that found no trees</b>: a registry that answered "nothing here" has proved
    /// it can be read, which is the only thing this ladder is measuring.
    /// </para>
    /// </summary>
    private TimeSpan _faultWait;

    /// <summary>
    /// Consecutive passes whose registry enumeration threw, reset to zero by the
    /// first that did not. Published as
    /// <see cref="LatticeMetrics.WalGcSchedulerConsecutiveFaults"/> so an operator
    /// can tell a single absorbed blip from a registry the scheduler has not been
    /// able to read for hours.
    /// </summary>
    private int _consecutiveFaults;

    /// <summary>
    /// Pass counter used to drop cadence state for trees the registry no longer
    /// reports. Pre-incremented, so a live generation is always 1 or greater and
    /// <c>0</c> is free to mark a never-observed entry.
    /// </summary>
    private int _generation;

    /// <summary>
    /// Trees whose zero-primed WAL-retention counter series have already been
    /// emitted. Confined to the <see cref="ExecuteAsync"/> loop like the fields
    /// above, and pruned alongside <see cref="_cadence"/> so a deleted tree
    /// cannot leak an entry for the life of the silo. Re-priming a tree that
    /// was retired and re-registered is harmless - the prime adds zero.
    /// </summary>
    private readonly HashSet<string> _primedTrees = new(StringComparer.Ordinal);

    /// <summary>
    /// Consecutive terminal-breach candidate passes per tree (issue #3149): a
    /// pass over the byte ceiling, with an available cursor floor, that
    /// reclaimed nothing. Absent means a run of zero. Confined to the
    /// <see cref="ExecuteAsync"/> loop like the fields above, and pruned
    /// alongside <see cref="_cadence"/>.
    /// </summary>
    private readonly Dictionary<string, int> _terminalBreachRuns = new(StringComparer.Ordinal);

    /// <summary>
    /// Consecutive breaching passes a tree must accumulate before
    /// <see cref="LatticeMetrics.WalGcTerminalBreach"/> starts advancing for it
    /// (issue #3149). A breaching tree polls at the interval floor, so this is
    /// several minutes of uninterrupted zero-reclaim over-ceiling passes at the
    /// default floor - long past any consumer that is merely a pass or two
    /// behind, and far short of the hundreds of passes the condition persisted
    /// for, unannounced, before the signal existed.
    /// </summary>
    internal const int TerminalBreachPasses = 10;

    /// <summary>
    /// Minimum time a tree must have been continuously blocked by the same
    /// consumer before the sweep will reactivate its leaf.
    /// </summary>
    /// <remarks>
    /// A blocked tree polls at the interval floor, so without this delay the
    /// very first blocked pass after a silo restart would reactivate leaves -
    /// exactly when a deployment is least able to absorb the load, and before
    /// the ordinary activation traffic that would have healed them for free has
    /// had any chance to. Blocked-ness that clears on its own inside this
    /// window costs nothing.
    /// </remarks>
    private static readonly TimeSpan ReactivationMinBlockAge = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Minimum interval between reactivation attempts for the same blocking
    /// consumer.
    /// </summary>
    /// <remarks>
    /// A touch that heals clears the block within a pass or two, so anything
    /// still blocked after this long did not heal and will not heal by being
    /// touched again immediately. Without the cooldown a blocked tree polling
    /// at the 30s floor would reactivate the same leaf 120 times an hour.
    /// </remarks>
    private static readonly TimeSpan ReactivationRetryCooldown = TimeSpan.FromMinutes(15);

    /// <summary>
    /// Reactivation attempts permitted per blocking consumer before the sweep
    /// gives up on it and reports it as abandoned.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The budget exists because reactivation is <b>not</b> guaranteed to heal.
    /// A leaf whose snapshot capture cannot complete - the live case is an
    /// <c>OutOfMemoryException</c> serialising an oversized leaf - activates,
    /// fails, and deactivates still holding its blocking pin. The
    /// activation-time repair already retries such a leaf without backpressure,
    /// so an unbounded sweep would stack a second retry loop on top of a first,
    /// aimed at precisely the leaves least able to absorb it.
    /// </para>
    /// <para>
    /// Exhausting the budget stops the sweep <b>for a cycle</b>, not for the
    /// life of the process. See <see cref="ReactivationRearmBaseBackoff"/> for
    /// why a permanent stop was wrong and what replaced it.
    /// </para>
    /// </remarks>
    private const int MaxReactivationAttempts = 3;

    /// <summary>
    /// How many blocking leaves a single pass may touch on one tree.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A blast-radius bound, not a tuning knob. Before issue #2768 this bound
    /// was 1 and was structural rather than chosen: the floor reported a single
    /// blocking consumer, so a pass could not discover a second blocker to act
    /// on even in principle. That made the sweep's throughput one leaf per
    /// <see cref="ReactivationRetryCooldown"/> per tree no matter how many
    /// leaves were blocked, which cannot converge on a tree with thousands of
    /// them - measured as 2 attempts and 0 heals across 46 blocked passes.
    /// </para>
    /// <para>
    /// The per-leaf limits are unchanged; only the number of leaves a pass may
    /// apply them to at once has moved off 1. Touches are issued concurrently,
    /// no wider than the replay gate's GC share (issue #3761, see
    /// <see cref="ShareBoundedTouchRunner"/>), and the real work they start is
    /// bounded downstream by the leaf replay-admission gate rather than by this
    /// number. Trees are swept sequentially, so this is
    /// also the whole silo's concurrent touch ceiling and not a per-tree ceiling
    /// multiplied by the tree count.
    /// </para>
    /// </remarks>
    internal const int MaxReactivationTouchesPerPass = 4;

    /// <summary>
    /// Hard ceiling on the leaves one pass may drive once the touch budget is
    /// scaled up by the tree's floor-holding pin population (issue #3279).
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Why the budget scales at all.</b> Measured on a live estate, the WAL
    /// head of one tree advanced at 79.3 offsets a minute while its offset floor
    /// advanced at 0.148 - a ratio of 536 - and the gap between them more than
    /// doubled, from 11,098 to 26,603 offsets, over 3.3 hours. The floor was not
    /// converging slowly; it was losing ground monotonically. A drive is already
    /// maximally effective per leaf - every one measured carried its pin the
    /// entire gap to the head in a single activation - so per-drive efficiency
    /// cannot be improved and the only remaining term is how many leaves a pass
    /// may touch. A <i>constant</i> there cannot converge against a moving head
    /// whatever constant is chosen, which is why this is a scaled budget with a
    /// ceiling and not simply a larger number.
    /// </para>
    /// <para>
    /// <b>Why it must still be bounded, and why the ceiling is this low
    /// relative to <see cref="MaxOrphanRetirementsPerPass"/>.</b> That budget is
    /// 512 because retiring an orphan deletes a row: no leaf to activate,
    /// nothing to replay, no permit to take. A reactivation touch is the
    /// opposite on every one of those axes, and touches are issued concurrently
    /// up to the replay gate's GC share, so this number bounds the grain
    /// activations and WAL replays one pass may start. Do not reach for 512 here by analogy
    /// with that constant: its own remarks are explicit that the two must not
    /// share a bound, and copying the number would repeat the error in the
    /// other direction. Trees are swept sequentially, so this remains the whole
    /// silo's concurrent touch ceiling.
    /// </para>
    /// </remarks>
    internal const int MaxReactivationTouchesCeiling = 32;

    /// <summary>
    /// How long one tree's reactivation pass keeps starting touches, including
    /// in-pass retries of a touch refused admission (issue #3761).
    /// </summary>
    /// <remarks>
    /// Sizing the fan-out to the replay gate's GC share serialises a pass that
    /// used to run all at once, and trees are swept sequentially, so a pass of
    /// slow touches must not be allowed to hold the silo's sweep indefinitely.
    /// Past this budget no further touch is started; those in flight are
    /// awaited, each bounded by the cluster response timeout, and a selected
    /// consumer that was never started is handed back uncharged for the next
    /// pass.
    /// </remarks>
    internal static readonly TimeSpan ReactivationPassLaunchBudget = TimeSpan.FromMinutes(1);

    /// <summary>
    /// Floor-holding pins that must be present before the per-pass touch budget
    /// is widened by one above <see cref="MaxReactivationTouchesPerPass"/>.
    /// </summary>
    /// <remarks>
    /// Deliberately coarser than <see cref="FloorHolderPinsPerRemedyCandidate"/>
    /// so the candidate pool always outgrows the drive it feeds: a pool that
    /// merely matched the drive would starve it again the moment
    /// <see cref="ReactivationMinBlockAge"/> and
    /// <see cref="ReactivationRetryCooldown"/> took their share, which is the
    /// measured failure this change exists to remove. A tree holding fewer than
    /// this many pins keeps the historical budget of
    /// <see cref="MaxReactivationTouchesPerPass"/> exactly.
    /// </remarks>
    internal const int FloorHolderPinsPerReactivationTouch = 512;

    /// <summary>
    /// How many orphaned durable materialiser pins the bulk sweep may retire
    /// from one tree in a single pass (issue #3105).
    /// </summary>
    /// <remarks>
    /// <para>
    /// Three orders of magnitude above <see cref="MaxReactivationTouchesPerPass"/>
    /// because it bounds an entirely different operation. A reactivation touch
    /// drives a live leaf: it activates a grain, takes a permit from the
    /// per-silo replay gate, and replays a WAL prefix, so four of them is a
    /// blast-radius bound on real work. Retiring an orphan deletes a row whose
    /// publisher no longer exists - there is no leaf to activate, nothing to
    /// replay, and no permit to take - so the only cost it can impose is one
    /// grain call per pin per key it was found under.
    /// </para>
    /// <para>
    /// <b>Why the two must not share a bound.</b> Before this sweep existed, an
    /// orphan could only be retired as a by-product of a reactivation touch,
    /// which inherited every limit sized for driving a live leaf:
    /// <see cref="ReactivationMinBlockAge"/>, <see cref="ReactivationRetryCooldown"/>,
    /// <see cref="MaxReactivationAttempts"/>, and a report capped at
    /// <c>LatticeWalGc.MaxReportedBlockingConsumers</c>. The resulting ceiling
    /// was about eight pins per minimum block age, measured at 63 pins an hour
    /// on a deployment carrying 9,468 orphans on one tree - a 6.3-day drain
    /// during which the trim floor, being a minimum over every pin, reclaimed
    /// nothing at all and 11.7 GB of WAL stayed resident. This is the same
    /// class of defect as issue #2768, which moved
    /// <c>MaxReportedBlockingConsumers</c> off 1 for exactly the reason that a
    /// bound justified for one population was strangling another.
    /// </para>
    /// </remarks>
    private const int MaxOrphanRetirementsPerPass = 512;

    /// <summary>
    /// How many leaf-state reads the orphan sweep issues concurrently while
    /// classifying a tree's durable pins.
    /// </summary>
    /// <remarks>
    /// The reads go straight to the storage provider and never activate a
    /// grain, so this bounds provider I/O and nothing else. Kept modest so a
    /// sweep over a tree with tens of thousands of pins cannot crowd out the
    /// foreground request path on a shared provider connection pool.
    /// </remarks>
    private const int OrphanSweepReadConcurrency = 16;

    /// <summary>
    /// How many orphan-sweep retirements per tree per pass are named on their
    /// own audit log line (issue #4246). Retirements past this count are
    /// reported as a single suppressed count, so a pass draining a backlog of
    /// <see cref="MaxOrphanRetirementsPerPass"/> pins cannot emit that many
    /// lines while the first few still identify which pins went and why.
    /// </summary>
    private const int MaxOrphanRetirementAuditLines = 32;

    // Indices into the sweep's per-pass decision tally (issue #4246), in the
    // order of OrphanPinDecisionStatuses.
    private const int OrphanPinDecisionRetired = 0;
    private const int OrphanPinDecisionRetireFailed = 1;
    private const int OrphanPinDecisionDeferred = 2;
    private const int OrphanPinDecisionRefusedMalformedId = 3;
    private const int OrphanPinDecisionRefusedAmbiguousPartition = 4;

    // Indices into SweepRetirementCauses.
    private const int SweepCauseOrphaned = 0;
    private const int SweepCauseNoDurableState = 1;

    /// <summary>
    /// The arms of <see cref="LatticeMetrics.WalGcOrphanPinSweep"/> that record
    /// a removal decision, each crossed with <see cref="SweepRetirementCauses"/>
    /// (issue #4246). Every branch of the decision is one of these, including
    /// the two on which the fail-safe gate declines to act.
    /// </summary>
    private static readonly KeyValuePair<string, object?>[] OrphanPinDecisionStatuses =
    [
        LatticeMetrics.OrphanPinRetired,
        LatticeMetrics.OrphanPinRetireFailed,
        LatticeMetrics.OrphanPinDeferred,
        LatticeMetrics.OrphanPinRefusedMalformedId,
        LatticeMetrics.OrphanPinRefusedAmbiguousPartition,
    ];

    /// <summary>
    /// The two storage readings a sweep removal decision can rest on, which
    /// mean opposite things and are therefore never folded (issue #4246).
    /// </summary>
    private static readonly KeyValuePair<string, object?>[] SweepRetirementCauses =
    [
        LatticeMetrics.PinRetirementCauseOrphaned,
        LatticeMetrics.PinRetirementCauseNoDurableState,
    ];

    /// <summary>
    /// Every arm of <see cref="LatticeMetrics.WalGcDriveOrphanPinRetirements"/>
    /// (issue #4246), primed together.
    /// </summary>
    private static readonly KeyValuePair<string, object?>[] DriveOrphanPinRetirementStatuses =
    [
        LatticeMetrics.OrphanPinRetired,
        LatticeMetrics.OrphanPinRetireFailed,
        LatticeMetrics.OrphanPinRefusedMalformedId,
        LatticeMetrics.OrphanPinRefusedAmbiguousPartition,
    ];

    /// <summary>
    /// Minimum interval between bulk orphan sweeps of the same tree.
    /// </summary>
    /// <remarks>
    /// The sweep enumerates the whole durable pin store for a tree, so it is
    /// materially more expensive than a pass and must not run at the blocked
    /// tree's cadence floor. It is only ever entered for a tree whose floor is
    /// actually blocked, so an unblocked tree pays nothing for it at all.
    /// </remarks>
    internal static readonly TimeSpan OrphanSweepInterval = TimeSpan.FromMinutes(2);

    /// <summary>
    /// Bounds the pin read that grades a timed-out drive's progress (issue
    /// #6007, N2). An expired read counts as no progress, the fail-closed
    /// direction: the consumer stays owed and is never abandoned for it.
    /// </summary>
    internal static readonly TimeSpan StallPinReadBudget = TimeSpan.FromSeconds(10);

    /// <summary>Bounds each orphan-sweep I/O operation, not the whole census.</summary>
    internal static TimeSpan OrphanSweepOperationBudget => RetentionProbeBudget;

    private readonly SemaphoreSlim _orphanSweepGate = new(1, 1);
    private readonly SemaphoreSlim _orphanLeafReadSlots = new(OrphanSweepReadConcurrency, OrphanSweepReadConcurrency);

    /// <summary>Whether all orphan leaf reads have completed and returned their admission slots.</summary>
    internal bool OrphanLeafReadsDrained => _orphanLeafReadSlots.CurrentCount == OrphanSweepReadConcurrency;

    /// <summary>
    /// How many durable materialiser pins one sweep may classify onto
    /// <see cref="LatticeMetrics.WalGcBlockingPinStates"/> when no floor-blocked
    /// report named a blocker (issue #3158).
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>This is a read budget, and it is the whole safety argument.</b> Each
    /// classification is a durable leaf-state read, and the population it is
    /// drawn from is unbounded: the tree this diagnostic exists for was measured
    /// holding 52,224 pins on a single sweep. Classifying a population is the
    /// same defect as the one the latch in
    /// <see cref="ClassifyBlockingPinsAsync"/> already guards against - turning
    /// a diagnostic into an unbounded stream of storage calls on a tree that is,
    /// by construction, already unhealthy - four orders of magnitude larger.
    /// The bound is therefore applied where the candidates are <i>selected</i>,
    /// so it caps the sample in memory as well as the reads it licenses, and it
    /// is a constant rather than a fraction so that it cannot grow with the
    /// population it is protecting against.
    /// </para>
    /// <para>
    /// <b>Why so few are enough.</b> A reader needs to know which state the
    /// floor's holder is in, not a census. The durable materialiser offset
    /// floor is a minimum over the pins that constrain it, so a bounded sample
    /// taken from the low end of <i>that same axis</i> is drawn from the
    /// holders themselves and every pin above it is, by construction, not the
    /// answer. Eight matches <c>LatticeWalGc.MaxReportedBlockingConsumers</c>,
    /// which is the width the floor's own blocking report settled on for the
    /// same question on the blocked arm, so the two arms report a comparable
    /// number of holders rather than one being arbitrarily richer.
    /// </para>
    /// <para>
    /// <b>The axis is load-bearing, and it is the offset one.</b> Do not
    /// restate the paragraph above as "the pins carrying the lowest frontier
    /// are the ones holding it". Frontier and offset advance independently -
    /// <c>FlushDurableMaterialiserFrontierAsync</c> reads the clock once and
    /// then loops per partition - so ordering by frontier does not order by
    /// offset, and a sample selected on the frontier axis need not contain the
    /// offset floor's holder at all. An earlier revision of this remark drew
    /// exactly that conclusion from an offset premise, and because a wrong
    /// warrant for a right conclusion gives a reader no reason to go and look,
    /// it was repeated as the justification for trusting this diagnostic before
    /// the implementation below was read (issue #3194).
    /// </para>
    /// <para>
    /// The selection in <see cref="SweepOrphanedMaterialiserPinsAsync"/>
    /// accordingly keeps <b>two</b> capped lists, split on whether a pin
    /// constrains an offset floor and ascending by offset, precisely because
    /// <c>ComputeMaterialiserOffsetFloorAsync</c> skips every -1: a sentinel
    /// pin is the <i>weakest</i> pin on that axis rather than the strongest, so
    /// a single ascending list would fill with pins that hold no offset floor
    /// at all and evict every pin that does (issue #3178). That comment and
    /// this one are the same claim stated at the two ends of one mechanism -
    /// change them together or not at all.
    /// </para>
    /// </remarks>
    internal const int MaxFloorHolderClassificationsPerSweep = 8;

    /// <summary>
    /// Hard ceiling on each floor-holder candidate sample the #3178 remedy
    /// draws from, and on the durable reads spent filling that sample.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Why this exists at all, stated as the defect it removes (issue
    /// #3279).</b> <see cref="MaxFloorHolderClassificationsPerSweep"/> is a
    /// <i>diagnostic</i> read budget, and its own remarks say so: a reader needs
    /// to know which state the floor's holder is in, not a census. Issue #3178
    /// then took that capped diagnostic sample and used it, unchanged, as the
    /// <i>candidate set for a remedy</i>. Those are different jobs with
    /// different right answers, and sharing one bound between them is the same
    /// error <see cref="MaxOrphanRetirementsPerPass"/>'s remarks already
    /// describe once and issue #2768 describes again: a bound justified for one
    /// population strangling another.
    /// </para>
    /// <para>
    /// <b>The measurement.</b> On a live estate the sample was saturated at
    /// exactly 8 on 43 of 43 consecutive sweeps of one tree carrying 20,992
    /// floor-holding pins - a coverage of 0.04% - while the drive it feeds
    /// averaged 1.79 leaves against a budget of
    /// <see cref="MaxReactivationTouchesPerPass"/>. The drive was not saturated
    /// and widening it alone would have changed nothing: the pool was starving
    /// it. A candidate must clear <see cref="ReactivationMinBlockAge"/> before
    /// it may be driven and then serves <see cref="ReactivationRetryCooldown"/>
    /// afterwards, so a pool of 8 refilled from the bottom of the offset order
    /// holds, at any instant, mostly candidates that are too young to drive or
    /// still cooling down. The pool must exceed the drive budget by enough to
    /// cover both waits, which is what <see cref="FloorHolderPinsPerRemedyCandidate"/>
    /// buys.
    /// </para>
    /// <para>
    /// <b>Why a ceiling and not an unbounded pool.</b> Each admitted candidate
    /// costs exactly one durable read in
    /// <c>ClassifyFloorHolderPinsAsync</c>, so each sample is a read budget even
    /// after it stops being only a diagnostic one. A classifying sweep builds
    /// one offset sample per partition, plus bounded samples for unusable and
    /// unresolved pins; its total read bound therefore scales with the partition
    /// count. The offer itself is a bounded in-memory insertion and is free; the
    /// reads are not. This ceiling keeps each sample bounded.
    /// </para>
    /// </remarks>
    internal const int MaxFloorHolderRemedyCandidatesPerSample = 256;

    /// <summary>
    /// Floor-holding pins that must be present before the remedy's candidate
    /// pool is widened by one above <see cref="MaxFloorHolderClassificationsPerSweep"/>.
    /// </summary>
    /// <remarks>
    /// The deficit signal is the tree's own floor-holding pin population, which
    /// <see cref="SweepOrphanedMaterialiserPinsAsync"/> already counts to report
    /// classification coverage, so no new plumbing measures it. A tree holding
    /// fewer than this many pins keeps the historical pool of
    /// <see cref="MaxFloorHolderClassificationsPerSweep"/> exactly, which is why
    /// a healthy tree sees no behaviour change at all.
    /// </remarks>
    internal const int FloorHolderPinsPerRemedyCandidate = 128;

    /// <summary>
    /// UTC instant of the last bulk orphan sweep per tree, so the sweep honours
    /// <see cref="OrphanSweepInterval"/> rather than the blocked tree's pass
    /// cadence.
    /// </summary>
    private readonly Dictionary<string, DateTimeOffset> _lastOrphanSweep = new(StringComparer.Ordinal);

    /// <summary>
    /// Trees whose <see cref="LatticeMetrics.WalGcOrphanPinSweep"/> arms have
    /// been zero-primed in this process, so a reader sees a measured zero on
    /// every status rather than an absence they must interpret.
    /// </summary>
    /// <remarks>
    /// Concurrent because the sweep body also runs on the tree's
    /// <see cref="BPlusTree.Grains.IWalOrphanPinSweepGrain"/> activation through
    /// <see cref="IWalOrphanPinSweepRunner"/>, alongside this service's own loop.
    /// </remarks>
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, byte> _primedOrphanSweepTrees =
        new(StringComparer.Ordinal);

    /// <summary>
    /// Per tree, the repairable dormant pins the most recent classifying sweep
    /// found holding its WAL floor (issue #3164).
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Why this is cached at all, rather than read per pass.</b> The
    /// classification is produced by
    /// <see cref="SweepOrphanedMaterialiserPinsAsync"/>, which is rate limited
    /// per tree to <see cref="OrphanSweepInterval"/> because it enumerates the
    /// whole durable pin store. Passes on a tree under byte pressure run at the
    /// cadence floor, an order of magnitude more often - measured as 4 sweeps
    /// across 15 passes. So most passes have no fresh classification, and the
    /// alternative to caching is to drive the arm only on sweep passes and
    /// clear the episode on the rest. That is issue #2772 rebuilt: the episode
    /// carries the attempt budget, the abandoned flag and the backoff cycle, so
    /// clearing it on 11 of every 15 passes would destroy the give-up budget
    /// before it could ever be spent. A tree admitted on the stranded disjunct
    /// alone (issue #3229) relaxes toward <c>StrandedRelaxCeiling</c> rather
    /// than sitting on the floor, so it sweeps closer to every pass and leans on
    /// the cache less - but it is the same cache and the same reasoning, and the
    /// three-valued return below is what keeps both populations safe.
    /// </para>
    /// <para>
    /// <b>It cannot outlive the condition that justified it.</b> The entry is
    /// replaced by every classifying sweep, dropped when the tree is neither
    /// breaching its byte ceiling nor holding a retained backlog (issue #3229) -
    /// whether or not the pass reclaimed anything, since a pass that trims a
    /// little behind a still-pinned floor is not healthy (issue #3609) - and
    /// dropped when the tree becomes genuinely floor-blocked - at which
    /// point the blocked arm's own report is a better answer to the same
    /// question than a sample of it.
    /// </para>
    /// <para>
    /// <b>A stale id cannot starve a live one.</b> A consumer repaired on the
    /// pass after a sweep stays cached until the next one, but it cannot absorb
    /// a touch slot: <see cref="ReactivationRetryCooldown"/> skips it by
    /// <c>continue</c> in <see cref="ObserveAndHealBlockedTreeAsync"/> before it
    /// reaches the touch list, and <see cref="MaxReactivationTouchesPerPass"/>
    /// is checked against that list rather than against the iteration index, so
    /// a skipped consumer costs nothing. The cooldown is 15 minutes against a
    /// 2-minute sweep interval, so a repaired pin - which now carries a real
    /// frontier, and a checkpoint offset advanced past the floor it was holding,
    /// and therefore sorts above the pins still holding it - has left the
    /// ascending sample several sweeps before its cooldown expires.
    /// </para>
    /// </remarks>
    private readonly Dictionary<string, FloorHolderRepairSet> _repairableFloorHolders =
        new(StringComparer.Ordinal);

    /// <summary>
    /// The floor-holding durable pin population most recently counted per tree,
    /// which is the deficit signal the global unusable-pin sample and drive
    /// budget are scaled by (issue
    /// #3279).
    /// </summary>
    /// <remarks>
    /// <para>
    /// Written by <see cref="SweepOrphanedMaterialiserPinsAsync"/> from the
    /// count it already takes to report classification coverage, so measuring
    /// the deficit costs nothing new. Read on the following pass rather than the
    /// one that wrote it: the pool is filled <i>during</i> the enumeration that
    /// produces the count, so the current sweep's population is not yet known
    /// when the pool must be sized. That lag is harmless because the quantity is
    /// a population, which moves over hours, not an instantaneous reading.
    /// </para>
    /// <para>
    /// A tree absent from this map has never completed a counting sweep, and
    /// both budgets fall back to their historical constants. That is the
    /// deliberate fail-safe direction: an unmeasured tree behaves exactly as it
    /// did before this change.
    /// </para>
    /// </remarks>
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, int> _floorHolderPinPopulation =
        new(StringComparer.Ordinal);

    /// <summary>
    /// The most recently measured offset-bearing pin population per tree
    /// partition, used to size each partition's candidate sample on the next
    /// classifying sweep.
    /// </summary>
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, IReadOnlyDictionary<int, int>> _floorHolderPinPopulationByPartition =
        new(StringComparer.Ordinal);

    /// <summary>
    /// The most recently measured offset-bearing pin population per tree, the
    /// sum of <see cref="_floorHolderPinPopulationByPartition"/>.
    /// </summary>
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, int> _floorHolderOffsetPinPopulation =
        new(StringComparer.Ordinal);

    /// <summary>
    /// Per tree, the (activation epoch, generation) of the last coordinated
    /// orphan-sweep outcome whose measured populations this silo applied
    /// (issue #5097).
    /// </summary>
    private readonly Dictionary<string, (Guid Epoch, long Generation)> _appliedOrphanSweep =
        new(StringComparer.Ordinal);

    /// <summary>
    /// Per tree, the (activation epoch, generation) of the last coordinated
    /// classifying outcome whose repair set this silo handed to a caller, so one
    /// classification is reported as fresh exactly once - the same contract the
    /// local rate limit gave <see cref="SweepOrphanedMaterialiserPinsAsync"/>.
    /// </summary>
    private readonly Dictionary<string, (Guid Epoch, long Generation)> _returnedOrphanSweep =
        new(StringComparer.Ordinal);

    /// <summary>
    /// Scales a floor-holder budget by its measured pin population, clamped to
    /// the budget's own floor and ceiling (issue #3279).
    /// </summary>
    /// <param name="population">
    /// The measured floor-holding pin population, or a non-positive
    /// value when none has been measured yet.
    /// </param>
    /// <param name="baseBudget">
    /// The historical constant, which is also the minimum. A population with no
    /// measured population, or one below <paramref name="pinsPerUnit"/>, gets
    /// exactly this and so is unaffected by this change.
    /// </param>
    /// <param name="ceiling">The hard upper bound; the budget never exceeds it.</param>
    /// <param name="pinsPerUnit">
    /// Pins required per unit of budget above <paramref name="baseBudget"/>.
    /// </param>
    /// <remarks>
    /// Integer division throughout, and the result is clamped on both ends, so
    /// this cannot return a value outside
    /// <c>[baseBudget, ceiling]</c> for any population including a negative or
    /// overflowing one. The clamp is the whole safety argument for scaling a
    /// budget at all, so it is expressed once, here, rather than at each call
    /// site where it could drift apart. Kept a pure function of the population
    /// rather than of the tree id so that the arithmetic - which is the part
    /// carrying the safety argument - is assertable without standing a
    /// scheduler up and driving a sweep to populate the map.
    /// </remarks>
    internal static int ScaleFloorHolderBudget(int population, int baseBudget, int ceiling, int pinsPerUnit)
    {
        if (population <= 0)
        {
            return baseBudget;
        }

        var scaled = population / pinsPerUnit;
        if (scaled <= baseBudget)
        {
            return baseBudget;
        }

        return scaled >= ceiling ? ceiling : scaled;
    }

    internal static int ScaleFloorHolderPartitionBudget(
        int partitionPopulation,
        int treePopulation,
        int partitionCount)
    {
        if (partitionCount <= 0)
        {
            return 1;
        }

        var treeBudget = ScaleFloorHolderBudget(
            treePopulation,
            MaxFloorHolderClassificationsPerSweep,
            MaxFloorHolderRemedyCandidatesPerSample,
            FloorHolderPinsPerRemedyCandidate);
        var partitionMinimum = Math.Min(treeBudget, MaxReactivationTouchesPerPass);
        var budgetAfterPartitionMinimums = (int)Math.Max(
            0L,
            treeBudget - ((long)partitionMinimum * partitionCount));
        var proportionalShare = partitionMinimum;
        if (partitionPopulation > 0 && treePopulation > 0)
        {
            proportionalShare += (int)((long)budgetAfterPartitionMinimums * partitionPopulation / treePopulation);
        }

        return Math.Clamp(proportionalShare, partitionMinimum, treeBudget);
    }

    internal static int ScaleUnmeasuredFloorHolderPartitionBudget(int treeBudget, int partitionCount) =>
        Math.Max(
            Math.Min(treeBudget, MaxReactivationTouchesPerPass),
            treeBudget / Math.Max(1, partitionCount));

    private int ScaleFloorHolderBudget(string treeId, int baseBudget, int ceiling, int pinsPerUnit) =>
        ScaleFloorHolderBudget(
            _floorHolderPinPopulation.TryGetValue(treeId, out var population) ? population : 0,
            baseBudget,
            ceiling,
            pinsPerUnit);

    /// <summary>
    /// How many global unusable floor-holding candidates the sample may retain,
    /// severed from the diagnostic read budget
    /// <see cref="MaxFloorHolderClassificationsPerSweep"/> (issue #3279).
    /// </summary>
    private int FloorHolderRemedyCandidateBudget(string treeId) =>
        ScaleFloorHolderBudget(
            treeId,
            MaxFloorHolderClassificationsPerSweep,
            MaxFloorHolderRemedyCandidatesPerSample,
            FloorHolderPinsPerRemedyCandidate);

    private int FloorHolderRemedyCandidateBudget(string treeId, int partition)
    {
        if (!_floorHolderPinPopulationByPartition.TryGetValue(treeId, out var populations))
        {
            var partitionCount = _pinnedWalPartitions.TryGetValue(treeId, out var measuredPartitionCount)
                ? measuredPartitionCount
                : 1;
            return ScaleUnmeasuredFloorHolderPartitionBudget(
                FloorHolderRemedyCandidateBudget(treeId),
                partitionCount);
        }

        var partitionPopulation = populations.TryGetValue(partition, out var measuredPopulation)
            ? measuredPopulation
            : 0;
        var treePopulation = _floorHolderOffsetPinPopulation.TryGetValue(treeId, out var measuredTreePopulation)
            ? measuredTreePopulation
            : 0;
        return ScaleFloorHolderPartitionBudget(partitionPopulation, treePopulation, populations.Count);
    }

    /// <summary>
    /// How many distinct leaves this pass may drive for the tree, scaled off
    /// <see cref="MaxReactivationTouchesPerPass"/> (issue #3279).
    /// </summary>
    private int ReactivationTouchBudget(string treeId) =>
        ScaleFloorHolderBudget(
            treeId,
            MaxReactivationTouchesPerPass,
            MaxReactivationTouchesCeiling,
            FloorHolderPinsPerReactivationTouch);

    /// <summary>
    /// A classifying sweep's repairable floor holders, carrying with them the
    /// subset whose admission was granted on the <b>offset</b> axis.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Two admission branches feed one list (see
    /// <see cref="ClassifyFloorHolderPinsAsync"/>), and they differ in what
    /// would count as the drive having worked. The leaf's own
    /// <see cref="LeafStarvationDriveOutcome.Lifted"/> means the leaf's pins are
    /// <i>usable</i>, not that any of them <i>moved</i>. For the issue #3164
    /// holder those coincide: its pin sits at the sentinel, so making it usable
    /// is moving it. For the issue #3178 holder the pin was already usable and
    /// already on the offset floor, so the verdict is near-vacuous on that
    /// population (issue #3185).
    /// </para>
    /// <para>
    /// Two independent reasons, either sufficient. <b>Scope:</b> all three
    /// inputs to that verdict are leaf-wide - the advance is any partition's,
    /// the coverage scan is every partition's, and the empty-WAL release count
    /// is the leaf's - while the offset floor is held by <i>one</i> partition,
    /// so a sibling partition advancing satisfies it while the floor holder sits
    /// bit-identical. <b>Quantity:</b> the published pin is
    /// <c>min(checkpoint, covered)</c>, so even within one partition a genuine
    /// checkpoint advance does not entail that the pin the floor is computed
    /// from moved at all.
    /// </para>
    /// <para>
    /// Both are observed together, and <b>Scope</b> is the one that was
    /// confirmed. On the tree that produced issue #3185 three consecutive drives
    /// each reported the leaf-wide success verdict while the floor-holding
    /// partition's pin stayed not merely close but byte-identical, and that
    /// partition's own classification reported no coverage deficit. Settling
    /// which partition had moved took three drives, a per-partition telemetry
    /// scrape and a source audit of the teardown capture gate, and established
    /// only what a per-partition verdict would have reported in a single pass:
    /// the floor holder's checkpoint did not advance, and the leaf-wide flag was
    /// carried by a sibling. That cost, not any claim about trimming, is the
    /// argument for grading the admission on its own axis.
    /// </para>
    /// <para>
    /// <b>This does not make the floor advance, and must not be read as doing
    /// so.</b> Why the floor holder's checkpoint stays put is a separate defect
    /// on a separate axis, deliberately not absorbed here. What changes is that
    /// the remedy stops recording a repair it did not make, so the population
    /// stays eligible and terminates at a loud <c>abandoned</c> report instead
    /// of a silent <c>healed</c> one.
    /// </para>
    /// <para>
    /// Carrying the reason with the list is what keeps the two separable at the
    /// drive. Deriving it there from the pin's offset would be one field and no
    /// plumbing, and would be wrong: it would silently re-verdict a
    /// <c>CheckpointedUncovered</c> holder that happens to carry a non-negative
    /// offset, which is a shape
    /// <c>FlushDurableMaterialiserFrontierAsync</c> documents as reachable, and
    /// the branch whose success predicate is already sound is precisely the one
    /// that must not move.
    /// </para>
    /// </remarks>
    /// <param name="ConsumerIds">Every consumer the classification admitted, in sample order.</param>
    /// <param name="RequireOffsetAdvance">
    /// The subset admitted on the offset axis, for which only a durable
    /// checkpoint offset that actually advanced counts as the drive having
    /// worked.
    /// </param>
    private readonly record struct FloorHolderRepairSet(
        IReadOnlyList<string> ConsumerIds,
        IReadOnlySet<string> RequireOffsetAdvance);

    /// <summary>
    /// How long a consumer's budget survives after the floor stops reporting it
    /// as blocking, before it is pruned from the episode's map.
    /// </summary>
    /// <remarks>
    /// Only ever applied to a consumer with no live attempt state, so pruning
    /// can never destroy the evidence that a heal is not working - which is the
    /// defect issue #2772 fixed and this must not reintroduce. It exists solely
    /// to bound the map on a tree whose reported blockers rotate for a long
    /// time; a consumer that has been touched, abandoned or re-armed is retained
    /// for the life of the episode regardless.
    /// </remarks>
    private static readonly TimeSpan BlockedConsumerRetention = TimeSpan.FromHours(1);

    /// <summary>
    /// How many faulted touches a cycle may refund before faults start
    /// consuming the attempt budget like any other outcome.
    /// </summary>
    /// <remarks>
    /// Refunding a faulted touch is correct (see the budget comment in
    /// <see cref="ObserveAndHealBlockedTreeAsync"/>) because a fault measures
    /// the silo, not the leaf. Refunding <i>without limit</i> is not: a leaf
    /// that faults every time would then be touched once per
    /// <see cref="ReactivationRetryCooldown"/> for the life of the process,
    /// never reaching abandonment and so never entering the escalating backoff
    /// that exists to make a hopeless tree cheap. The cap keeps the worst case
    /// finite at <c>MaxReactivationRefunds + MaxReactivationAttempts</c> touches
    /// per cycle, after which a permanently-faulting tree decays on exactly the
    /// same schedule as a permanently-blocked one.
    /// </remarks>
    private const int MaxReactivationRefunds = 3;

    /// <summary>
    /// Delay from a consumer's abandonment before its attempt budget is
    /// restored and the sweep tries again.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Abandonment used to be permanent, which was a defect (issue #2783): the
    /// conditions that make a reactivation futile - memory pressure, an ingest
    /// burst saturating the replay gate, a silo mid-recovery - are <b>transient
    /// by nature</b>, while the budget they consume was not. A budget spent
    /// during a burst is spent against precisely the window in which no touch
    /// could have worked, and the sweep then stayed extinguished through the
    /// quiet period in which it would have succeeded. That is a system that
    /// cannot converge without an operator restarting the silo, which is the
    /// one remedy this subsystem is not allowed to require.
    /// </para>
    /// <para>
    /// The replacement is a bounded periodic retry, not an unbounded one: the
    /// budget is restored, never widened, so each cycle still costs at most
    /// <see cref="MaxReactivationAttempts"/> touches spaced by
    /// <see cref="ReactivationRetryCooldown"/>, and the interval between cycles
    /// doubles toward <see cref="ReactivationRearmMaxBackoff"/>. A genuinely
    /// unfixable tree therefore converges on a handful of touches every few
    /// hours rather than either stopping forever or looping hot.
    /// </para>
    /// <para>
    /// This is per consumer, which matters given issue #2772's per-consumer
    /// budget map: a tree working through several distinct blocking leaves
    /// re-arms each on its own schedule, so one hopeless leaf decaying to the
    /// ceiling never slows the retry of a sibling that has only just been
    /// abandoned.
    /// </para>
    /// </remarks>
    private static readonly TimeSpan ReactivationRearmBaseBackoff = TimeSpan.FromMinutes(30);

    /// <summary>
    /// Ceiling on the re-arm backoff, so a consumer that can never be healed
    /// settles at a floor rate instead of doubling away to never retrying.
    /// </summary>
    /// <remarks>
    /// The doubling is what keeps a hopeless tree cheap; the ceiling is what
    /// keeps it <i>alive</i>. Without one, a silo up for a week would push the
    /// interval past any window in which a repair could plausibly be noticed,
    /// which is permanent abandonment again with extra steps.
    /// </remarks>
    private static readonly TimeSpan ReactivationRearmMaxBackoff = TimeSpan.FromHours(6);

    /// <summary>
    /// Shortest interval a re-arm may ever wait.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <see cref="RearmBackoff"/> clamps to this floor, and it must stay no
    /// shorter than <see cref="ReactivationRetryCooldown"/> so the first touch
    /// of a restored cycle is never made to serve a further cooldown.
    /// </para>
    /// <para>
    /// It used to be the backoff every abandoned consumer collapsed to once any
    /// other leaf in the process healed (issue #2783). That is no longer the
    /// case (issue #3605): a heal elsewhere says nothing about why <i>this</i>
    /// consumer's touches were futile, and on an estate where some leaf heals
    /// every few minutes the collapse fired on every cycle, so the advertised
    /// 30 minute / 1 hour escalation never took effect and an unfixable
    /// consumer re-armed every 15 minutes indefinitely.
    /// </para>
    /// </remarks>
    private static readonly TimeSpan ReactivationRearmMinBackoff = TimeSpan.FromMinutes(15);

    /// <summary>
    /// How long a tree's cursor floor may stay continuously blocked with the
    /// sweep having done nothing about it before the block is reported as one
    /// the sweep cannot act on at all.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This exists because every other give-up path is gated on an attempt
    /// having been made, and an attempt is itself gated on the reported blocker
    /// holding still for <see cref="ReactivationMinBlockAge"/>. A tree whose
    /// reported blocker changes faster than that is never touched at all, so an
    /// attempt-derived budget can never be reached on it however monotonic the
    /// budget is made. That is the one shape of permanently-blocked tree
    /// <see cref="MaxReactivationAttempts"/> cannot reach, and it is the shape
    /// with the least excuse for going unreported.
    /// </para>
    /// <para>
    /// The interval is derived rather than chosen: it is exactly the wall-clock
    /// a single stable blocker needs to spend its whole budget - one
    /// <see cref="ReactivationMinBlockAge"/> to become eligible, then one
    /// <see cref="ReactivationRetryCooldown"/> per permitted attempt. Past it, a
    /// stable blocker has certainly been abandoned already, so a tree still
    /// blocked and still untouched is one the sweep has no purchase on. Being a
    /// function of the gating constants and not of the GC cadence, it stays
    /// correct on a host collecting at any interval and moves on its own if the
    /// gating is ever retuned.
    /// </para>
    /// </remarks>
    private static readonly TimeSpan UnreachableBlockEscalation =
        ReactivationMinBlockAge + (MaxReactivationAttempts * ReactivationRetryCooldown);

    /// <summary>
    /// Per-tree record of the consumer currently blocking its cursor floor and
    /// what the sweep has done about it. Bounded by the number of blocked trees
    /// and pruned alongside <see cref="_cadence"/>.
    /// </summary>
    private readonly Dictionary<string, BlockedConsumerObservation> _blockedConsumers =
        new(StringComparer.Ordinal);

    /// <summary>
    /// Trees whose WAL retention is currently held by a deleted physical copy
    /// and whose hold has already been reported, so the report is made once per
    /// episode rather than once per pass (issue #3930). Cleared when the tree is
    /// next found live and pruned alongside <see cref="_cadence"/>.
    /// </summary>
    private readonly HashSet<string> _deletedTreeHolds = new(StringComparer.Ordinal);

    /// <summary>
    /// How long a physical-retention probe may take before the pass treats the
    /// tree as live and applies its ordinary remedies, which is what it did
    /// before the probe existed.
    /// </summary>
    private static readonly TimeSpan RetentionProbeBudget = TimeSpan.FromSeconds(30);

    /// <summary>
    /// One tree's blocked-floor episode: the episode-wide alarm state plus the
    /// rate-limiter state and attempt budget for every consumer the episode has
    /// seen reported as blocking.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Why the budgets are a map and not a counter.</b> The reported blocker
    /// is not stable, and the sweep is what destabilises it: the floor skips any
    /// consumer present in the live cursor registry before it evaluates the pin,
    /// and a touched leaf reports a cursor as soon as it activates, so touching
    /// the reported blocker is precisely what moves the report onto a different
    /// one. Keyed on the reported consumer, the budget was therefore reset by
    /// the sweep's own remedy and the give-up branch was unreachable rather than
    /// merely slow (issue #2772). Keyed on the blocking leaf, a blocker that
    /// rotates off the head and returns resumes its count.
    /// </para>
    /// <para>
    /// A single per-tree counter would fix the same reset and break a tree that
    /// is genuinely draining, because each newly revealed leaf would inherit its
    /// predecessors' spent budget instead of getting its own. The map is what
    /// separates "this leaf will not heal" from "this tree has several leaves to
    /// work through".
    /// </para>
    /// <para>
    /// <b>Bound.</b> An entry is created for every consumer the floor reports as
    /// blocking, which is bounded per pass by
    /// <see cref="LatticeWalGc.MaxReportedBlockingConsumers"/> but accumulates
    /// across an episode as blockers rotate, so the map is pruned: an entry that
    /// has not been reported for <see cref="BlockedConsumerRetention"/> and has
    /// no live attempt state is dropped. Pruning is deliberately conservative
    /// about attempt state, because destroying the evidence that a heal is not
    /// working is exactly the defect issue #2772 fixed. The whole map is dropped
    /// when the episode ends, and the record itself is pruned alongside
    /// <see cref="_cadence"/> when the tree is retired.
    /// </para>
    /// </remarks>
    /// <param name="EpisodeStarted">When this tree's floor was first seen blocked in this episode.</param>
    /// <param name="LastAnyAttempt">When the sweep last touched any consumer on this tree, if ever.</param>
    /// <param name="AnyAbandoned">Whether some consumer on this tree has spent its budget and been reported.</param>
    /// <param name="Escalated">Whether the unreachable-block escalation has already fired for this episode.</param>
    /// <param name="Budgets">Per-consumer attempt budgets, shared across the episode and mutated in place.</param>
    /// <param name="WarnedBlocked">
    /// Whether the cannot-reclaim warning has already fired for this episode. It
    /// is what throttles that warning per episode rather than per change of
    /// reported blocker (issue #2815).
    /// </param>
    /// <param name="DistinctBlockers">
    /// How many consumers this episode has admitted to <paramref name="Budgets"/>.
    /// <para>
    /// It is a count of <i>admissions</i>, not of distinct identities, and the
    /// two differ in one direction only: pruning can drop a consumer that has
    /// not been reported for <see cref="BlockedConsumerRetention"/> and has no
    /// live attempt state, so an identity that rotates out for over an hour and
    /// returns is counted twice. Keeping an exact distinct count would need a
    /// set that is never pruned, which is the unbounded growth pruning exists to
    /// prevent - so this is deliberately the bounded approximation. It is read
    /// as a churn width, where an over-count by re-admission is still evidence
    /// of churn, and never as a leaf inventory.
    /// </para>
    /// </param>
    /// <param name="FirstBlocker">The first consumer admitted in this episode, which is the one the warning named.</param>
    /// <param name="LatestBlocker">The most recently admitted consumer, which is the one holding the floor now.</param>
    /// <param name="AnyTerminal">
    /// Whether some consumer on this tree has reached a terminal outcome
    /// (<see cref="ConsumerReactivationBudget.Terminal"/>) in this episode. It
    /// suppresses the unreachable-block escalation, which would otherwise read a
    /// consumer the sweep deliberately stopped driving as one it never managed to
    /// reach (issue #3478).
    /// </param>
    /// <param name="LatchedStaleLeaves">
    /// The leaves whose drive was refused as latched stale in this episode, or
    /// <see langword="null"/> while there are none (issue #3478). Held per leaf
    /// rather than per consumer because the latch is leaf-wide: a leaf publishes
    /// one pin per WAL partition, and every one of them would rethrow the same
    /// fault, so a sibling pin of a latched leaf is made terminal without being
    /// driven. Its count is the "N latched stale leaves" the tree is reported
    /// blocked by. Bounded by the leaves the floor reports in one episode, and
    /// dropped with the observation when the episode ends.
    /// </param>
    /// <param name="FloorUsable">
    /// Whether this episode was last driven by the floor-holder repair arm,
    /// which runs only while the tree's cursor floor reports usable (issue
    /// #3613). It selects the episode's log texts: the blocked arm's warnings
    /// state a blocked floor and unbounded retention, which are false on a
    /// usable floor, so a repair episode logs its own wording instead. Updated on
    /// every call, so an episode that changes arm reports the arm now driving it.
    /// </param>
    /// <param name="DriveDeferredSince">
    /// When estate load shedding first deferred this tree's reactivation drives
    /// (epic #6907, item #6912), or <see langword="null"/> while they are not
    /// deferred. Carried back to the gate on every pass, so the deferral ages
    /// toward overdue, and cleared only when the drives run; it ends with the
    /// episode, since an ended episode owes no drive.
    /// </param>
    private readonly record struct BlockedConsumerObservation(
        DateTimeOffset EpisodeStarted,
        DateTimeOffset? LastAnyAttempt,
        bool AnyAbandoned,
        bool Escalated,
        Dictionary<string, ConsumerReactivationBudget> Budgets,
        bool WarnedBlocked = false,
        int DistinctBlockers = 0,
        string? FirstBlocker = null,
        string? LatestBlocker = null,
        bool AnyTerminal = false,
        HashSet<GrainId>? LatchedStaleLeaves = null,
        bool FloorUsable = false,
        DateTimeOffset? DriveDeferredSince = null);

    /// <summary>
    /// One blocking leaf's reactivation budget and rate-limiter state, carried
    /// across changes in which consumers the floor happens to report.
    /// </summary>
    /// <remarks>
    /// <see cref="FirstObserved"/> and <see cref="LastAttempt"/> live here, per
    /// consumer, and not on the tree's observation (issue #2768). Held per tree
    /// they turned three limits that are all reasoned about per blocking leaf -
    /// the minimum block age, the retry cooldown and the attempt budget - into a
    /// single per-tree rate limit of roughly one leaf per cooldown, which cannot
    /// converge on a tree with many blocked leaves however long it runs.
    /// </remarks>
    /// <param name="FirstObserved">When this consumer was first reported as blocking in this episode.</param>
    /// <param name="LastObserved">When this consumer was last reported as blocking. Drives pruning only.</param>
    /// <param name="LastAttempt">When the sweep last touched this consumer, if ever.</param>
    /// <param name="Attempts">How many reactivations the sweep has issued for this consumer.</param>
    /// <param name="Abandoned">Whether the budget has been spent and reported.</param>
    /// <param name="AbandonedAt">When the budget was last spent, if it ever has been.</param>
    /// <param name="Cycles">How many times the budget has been restored after a backoff.</param>
    /// <param name="Refunds">Faulted touches excused in the current cycle.</param>
    /// <param name="HealCredited">
    /// Whether this consumer has already been credited a heal in the current
    /// episode. The credit fires when the cursor floor becomes usable, which can
    /// happen while the observation is still retained for rate limiting, so the
    /// credit and the retirement are no longer the same event and the counter
    /// needs its own idempotence (issue #3175).
    /// </param>
    /// <param name="OffsetAdvanceOwed">
    /// Whether this consumer's most recent drive was graded on the offset axis
    /// and failed to move its durable pin offset (issue #3185). Set only for a
    /// consumer whose caller asked for that grading, and it withholds the heal
    /// credit rather than accelerating anything: the retry cooldown, the attempt
    /// ceiling and the re-arm backoff are all untouched, so the consumer merely
    /// rejoins the ordinary eligible pool and walks its budget down to
    /// <c>abandoned</c> with its loud report.
    /// </param>
    /// <param name="Terminal">
    /// Why the sweep has stopped driving this consumer for the rest of the
    /// episode, or <see cref="ReactivationTerminal.None"/> while it is still
    /// eligible (issue #3478). A terminal consumer is skipped before every other
    /// gate: it is never touched, never abandoned and never re-armed, because
    /// abandonment is a pause that re-arms and would re-create the loop this
    /// state exists to end. It is also never credited a heal, since the sweep
    /// gave up on it. Its pin is not retired, so it keeps holding the cursor
    /// floor and nothing is trimmed past it.
    /// </param>
    /// <param name="AdmissionRefusals">
    /// Consecutive touches of this consumer whose drive was refused admission to
    /// the leaf silo's WAL replay gate (issue #3575). It sizes the next
    /// <see cref="AdmissionRefusedRetryDelay"/> and is reset by any other
    /// outcome.
    /// </param>
    /// <param name="AdmissionRetryAt">
    /// When a consumer whose latest touch was refused admission may be touched
    /// again, or <see langword="null"/> when the ordinary
    /// <see cref="ReactivationRetryCooldown"/> after
    /// <paramref name="LastAttempt"/> applies (issue #3575). Cleared when the
    /// next touch is issued.
    /// </param>
    /// <param name="PinStateClassified">Whether the blocking consumer has already been classified by its pin state.</param>
    /// <param name="PinState">The blocking pin's classified state, when it has been classified.</param>
    /// <param name="StorageStalls">
    /// Consecutive touches of this consumer whose drive timed out (issue #6007).
    /// It sizes the next retry delay, which <see cref="AdmissionRetryAt"/>
    /// carries, and is reset by any other outcome.
    /// </param>
    /// <param name="StallsWithoutProgress">
    /// Consecutive timed-out touches after which this consumer's durable pin
    /// offset had not moved since the previous one, or could not be read (issue
    /// #6007). At <see cref="MaxStorageStallsWithoutProgress"/> the consumer is
    /// reported <c>stalled_without_progress</c> and retried at the cooldown; it is
    /// never abandoned for it.
    /// </param>
    /// <param name="StallPinOffset">The pin offset read after the latest timed-out touch, the baseline for the next.</param>
    private readonly record struct ConsumerReactivationBudget(
        DateTimeOffset FirstObserved,
        DateTimeOffset LastObserved,
        DateTimeOffset? LastAttempt = null,
        int Attempts = 0,
        bool Abandoned = false,
        DateTimeOffset? AbandonedAt = null,
        int Cycles = 0,
        int Refunds = 0,
        bool PinStateClassified = false,
        bool HealCredited = false,
        bool OffsetAdvanceOwed = false,
        ReactivationTerminal Terminal = ReactivationTerminal.None,
        int AdmissionRefusals = 0,
        DateTimeOffset? AdmissionRetryAt = null,
        WalGcBlockingPinState? PinState = null,
        int StorageStalls = 0,
        int StallsWithoutProgress = 0,
        long? StallPinOffset = null);

    /// <summary>
    /// Why the reactivation sweep has stopped driving a blocking consumer for the
    /// rest of its blocked episode (issue #3478).
    /// </summary>
    /// <remarks>
    /// <para>
    /// A terminal state is the verdict "driving this pin again cannot help",
    /// which is a stronger statement than abandonment. Abandonment is a pause
    /// that re-arms after a backoff, because the conditions it concludes from -
    /// memory pressure, a saturated replay gate - are transient. A terminal state
    /// concludes from a property of the leaf that no retry can change, so it is
    /// skipped outright rather than re-armed.
    /// </para>
    /// <para>
    /// It never retires the pin, and that is what separates it from
    /// <see cref="ReactivationOutcome.Orphaned"/>. An orphan's pin protects
    /// nothing; a terminal consumer's pin still guards WAL its leaf needs, so it
    /// stays in the cursor floor and the tree stays blocked until it is repaired
    /// by other means.
    /// </para>
    /// <para>
    /// Deliberately separate from <see cref="ReactivationOutcome"/>: that enum is
    /// the metric arm of one touch, whereas this is the budget's standing. A
    /// later terminal kind can be reached from a touch whose outcome is an
    /// ordinary one, such as a completed drive graded no-advance (issue #3453),
    /// and it is carried on <see cref="ReactivationTouchResult.Terminal"/>
    /// without adding a metric arm.
    /// </para>
    /// </remarks>
    internal enum ReactivationTerminal
    {
        /// <summary>The consumer is still eligible for reactivation.</summary>
        None,

        /// <summary>
        /// The leaf refused the drive with a <see cref="LeafProjectionStaleException"/>:
        /// its projection is latched stale (issue #3451) and it rethrows the same
        /// fault on every drive until an operator rebuilds it (issue #3454).
        /// Leaf-wide, so every pin of that leaf is terminal once one is.
        /// </summary>
        LatchedStale,
    }

    /// <summary>
    /// What a single reactivation touch established about the blocking leaf.
    /// </summary>
    /// <remarks>
    /// Internal rather than private so the exhaustive-arming fixture can
    /// enumerate its members by reflection (issue #2938). A gate that took the
    /// member list from anywhere other than the enum itself could not detect the
    /// case it exists for - a member added without an arm - because it would be
    /// checking a copy that the new member was also missing from. This is the
    /// ordinary test-visible level in this assembly, which already exposes its
    /// grains to the test project the same way.
    /// </remarks>
    [InstrumentedEnum(
        typeof(LatticeWalGcScheduler),
        "orleans.lattice.wal.gc.blocked_leaf_reactivations",
        LatticeMetrics.TagOutcome)]
    internal enum ReactivationOutcome
    {
        /// <summary>The leaf was resolved and touched without error.</summary>
        Completed,

        /// <summary>
        /// The consumer id did not resolve to a leaf, so nothing was touched.
        /// A permanent property of the id, so it still consumes budget.
        /// </summary>
        Unresolvable,

        /// <summary>
        /// The touch was attempted and threw. Evidence about the silo, not
        /// about the leaf, so it is refundable up to
        /// <see cref="MaxReactivationRefunds"/>.
        /// </summary>
        Faulted,

        /// <summary>
        /// The touch was issued and its probe call did not return before the
        /// cluster response timeout (issue #2768).
        /// </summary>
        /// <remarks>
        /// <para>
        /// Distinguished from <see cref="Faulted"/> because it says something
        /// materially different, and the difference is the one the sweep's own
        /// effectiveness is judged on. A fault means the call failed; a timeout
        /// means the call is very probably still running - and the expected
        /// cause is the blocking leaf's activation being stuck exactly as
        /// hypothesised, so it is the signature of the condition the sweep
        /// exists to clear rather than an anomaly.
        /// </para>
        /// <para>
        /// It is deliberately treated as refundable in the same way as
        /// <see cref="Faulted"/>: neither establishes that activation would fail
        /// to heal the leaf, which is the only thing abandonment is entitled to
        /// conclude. Only the reporting differs.
        /// </para>
        /// </remarks>
        Undelivered,

        /// <summary>
        /// The leaf resolved and was driven, and reported
        /// <see cref="LeafStarvationDriveOutcome.NotDriven"/> - it has no tree id
        /// bound, so its durable state has been cleared and the pin blocking the
        /// cursor floor is an orphan (issue #3101). The sweep retires the pin
        /// rather than retrying it.
        /// </summary>
        /// <remarks>
        /// <para>
        /// <b>Why this is terminal rather than refundable.</b> Registration is
        /// birth-gated: a leaf's consumer id is derived from its tree id, so
        /// <c>BPlusLeafGrain.ResolveConsumerIdBase</c> returns
        /// <see langword="null"/> until the tree id is persisted and no pin can
        /// exist before then. A registered pin whose leaf reports no tree id
        /// therefore proves the state was cleared <i>after</i> the pin was
        /// registered - a reclaimed or purged leaf - and not a leaf that has yet
        /// to be born. No number of retries can bind a tree id to a leaf that has
        /// been reclaimed, so retrying is futile by construction. That proof is
        /// also what makes retirement safe: the pin cannot be protecting WAL a
        /// live leaf still needs to replay.
        /// </para>
        /// <para>
        /// <b>Why it is not folded into <see cref="Unresolvable"/>.</b> The two
        /// are both permanent, but they say different things and only one is
        /// actionable. An unresolvable id never named a leaf; an orphaned pin
        /// named a real leaf that has since been reclaimed, which is a fault in
        /// whatever retired the leaf without retiring its pin. Folding them would
        /// hide a repairable source behind a parse failure.
        /// </para>
        /// </remarks>
        Orphaned,

        /// <summary>
        /// The leaf resolved and refused the drive with a
        /// <see cref="LeafProjectionStaleException"/>: its projection is latched
        /// stale (issue #3451) and activation cannot heal it (issue #3478).
        /// </summary>
        /// <remarks>
        /// <para>
        /// <b>Why this is terminal rather than refundable.</b> The latch is a
        /// persisted property of the leaf, cleared only by an operator rebuild
        /// (issue #3454), so every later drive rethrows the same exception.
        /// Counted as <see cref="Faulted"/> it was refunded, then charged, then
        /// abandoned and re-armed, and the leaf was re-driven for the life of the
        /// process. The consumer is marked
        /// <see cref="ReactivationTerminal.LatchedStale"/> instead and skipped
        /// for the rest of the episode.
        /// </para>
        /// <para>
        /// <b>Why the pin is not retired, unlike <see cref="Orphaned"/>.</b> A
        /// latched leaf is live and still needs every WAL entry above its
        /// checkpoint to be rebuilt, so the pin keeps holding the floor and the
        /// tree stays blocked. The scheduler reports the tree once per pass
        /// instead of re-driving it.
        /// </para>
        /// </remarks>
        LatchedStale,

        /// <summary>
        /// The touch reached the leaf's silo, which refused the drive admission
        /// to its WAL replay gate before anything was replayed (issue #3575): the
        /// <see cref="LeafStarvationDriveOutcome.AdmissionRefused"/> verdict
        /// (issue #3761), or a <see cref="LatticeSaturatedException"/> whose
        /// source is <see cref="LatticeSaturationSource.ReplayPermitAdmission"/>
        /// from an activation refused a place in the permit queue, or from a silo
        /// on an earlier build.
        /// </summary>
        /// <remarks>
        /// <para>
        /// <b>Why this is neither charged nor refunded.</b> Drives never queue
        /// for a replay permit (issue #3480), so a drive that finds the gate's GC
        /// share full is refused outright, and a dormant leaf whose activation
        /// finds the permit queue full is refused in the same way. Either way no
        /// work was done and nothing was learned about the leaf, which is the
        /// only thing the budget exists to judge. Charged, it spent the budget of
        /// consumers the sweep never managed to drive, and they were abandoned
        /// with advice about their snapshot capture. Refunded, it would still
        /// have run out, because the refund cap is sized for faults that recur.
        /// It is therefore excused outright and retried after
        /// <see cref="AdmissionRefusedRetryDelay"/> instead of the cooldown.
        /// </para>
        /// <para>
        /// <b>Why it is not <see cref="Faulted"/>.</b> Before this arm it was one,
        /// logged with a stack each time. On one deployment it was 89% of all
        /// touches, because the leaves' own coverage-lag timer drives were
        /// taking the share first; a timer drive can no longer take the slot
        /// this sweep needs.
        /// </para>
        /// </remarks>
        AdmissionRefused,

        /// <summary>
        /// The leaf was driven and the drive reported
        /// <see cref="LeafStarvationDriveOutcome.TimedOut"/>: it ran out of its
        /// budget, or gave up a slice read that storage did not answer within its
        /// per-read deadline (issue #6007).
        /// </summary>
        /// <remarks>
        /// <para>
        /// <b>Why this is uncharged.</b> A timed-out drive establishes that the
        /// replay could not finish in time, which is evidence about storage or the
        /// size of the gap, not that driving the leaf cannot heal it - the only
        /// thing abandonment is entitled to conclude. Folded into
        /// <see cref="Completed"/> it was charged, so a storage stall spent the
        /// budget of every consumer it caught and they were abandoned. The drive
        /// banks its absorbed prefix at every slice boundary, so each retry starts
        /// from a shorter gap.
        /// </para>
        /// <para>
        /// <b>Why it is bounded without being abandoned.</b> The consumer is
        /// retried after the same escalating delay as
        /// <see cref="AdmissionRefused"/>. A consumer whose pin does not move
        /// across <see cref="MaxStorageStallsWithoutProgress"/> consecutive
        /// stalls is reported <c>stalled_without_progress</c> and retried at
        /// <see cref="ReactivationRetryCooldown"/>, which bounds the cost of a
        /// leaf storage cannot serve while still never giving up its pin.
        /// </para>
        /// <para>
        /// Scheduler-local: the leaf still returns
        /// <see cref="LeafStarvationDriveOutcome.TimedOut"/>, a member that has
        /// shipped, so a sweep on an earlier build reads the same verdict.
        /// </para>
        /// </remarks>
        StorageStalled,
    }

    /// <summary>
    /// The single mapping from a terminal outcome to its metric arm.
    /// </summary>
    /// <remarks>
    /// <para>
    /// One choke point rather than a tag chosen at each recording site, so
    /// "every outcome is counted" is a property of one switch instead of a claim
    /// about scattered call sites that has to be re-audited after every change.
    /// The unmapped arm throws rather than falling back to a catch-all: an
    /// outcome nobody has classified must not be silently folded into a
    /// neighbouring bucket, because that produces a plausible wrong number in
    /// exactly the place a reader trusts one. Failing loudly is the same
    /// reasoning that governs metric field ordering in this repository.
    /// </para>
    /// <para>
    /// This function is also what the exhaustive-arming fixture drives: it calls
    /// it for every declared member, so a member added without a case here fails
    /// the suite rather than reaching production as an uncounted outcome.
    /// </para>
    /// </remarks>
    internal static KeyValuePair<string, object?> ReactivationOutcomeTag(ReactivationOutcome outcome) =>
        outcome switch
        {
            ReactivationOutcome.Completed => LatticeMetrics.BlockedLeafReactivationCompleted,
            ReactivationOutcome.Unresolvable => LatticeMetrics.BlockedLeafReactivationUnresolvable,
            ReactivationOutcome.Faulted => LatticeMetrics.BlockedLeafReactivationFaulted,
            ReactivationOutcome.Undelivered => LatticeMetrics.BlockedLeafReactivationUndelivered,
            ReactivationOutcome.Orphaned => LatticeMetrics.BlockedLeafReactivationOrphaned,
            ReactivationOutcome.LatchedStale => LatticeMetrics.BlockedLeafReactivationLatchedStale,
            ReactivationOutcome.AdmissionRefused => LatticeMetrics.BlockedLeafReactivationAdmissionRefused,
            ReactivationOutcome.StorageStalled => LatticeMetrics.BlockedLeafReactivationStorageStalled,
            _ => throw new ArgumentOutOfRangeException(
                nameof(outcome),
                outcome,
                "Every reactivation outcome must have a metric arm; an unmapped one would report as a structural zero indistinguishable from a measured one (issue #2938)."),
        };

    /// <summary>
    /// Whether an outcome is refunded against the attempt budget.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Extracted from the recording loop so that recording and refunding stop
    /// sharing one piece of control flow (issue #2938). They were one branch,
    /// which meant adding an arm for an uncounted outcome could not be done
    /// without editing the code that decides budgets.
    /// </para>
    /// <para>
    /// The split is by what the touch established. A fault or a timeout is
    /// evidence about the silo - the call failed, or has not answered yet -
    /// and neither shows that activation would fail to heal the leaf, which is
    /// the only thing abandonment is entitled to conclude. A completed touch is
    /// a real measurement that says the leaf did not heal, and an unresolvable
    /// id is a permanent property of the id that retrying cannot change; both
    /// are therefore charged.
    /// </para>
    /// <para>
    /// These classes are load-bearing beyond their behaviour. A refunded outcome
    /// costs <see cref="MaxReactivationAttempts"/> +
    /// <see cref="MaxReactivationRefunds"/> touches per abandonment and an
    /// unrefunded one costs <see cref="MaxReactivationAttempts"/>, and that
    /// ratio was used to diagnose two production trees at a time when three of
    /// the four outcomes had no counter. Moving an outcome between classes
    /// silently invalidates that reading, so the classes are pinned by
    /// <c>LatticeWalGcSchedulerCadenceTests.ReactivationRefundClass</c>.
    /// </para>
    /// <para>
    /// A third class sits outside that split: an outcome for which
    /// <see cref="IsUnchargedReactivationOutcome"/> holds is never charged at
    /// all, so it is not refundable either.
    /// </para>
    /// </remarks>
    internal static bool IsRefundableReactivationOutcome(ReactivationOutcome outcome) =>
        outcome is ReactivationOutcome.Faulted or ReactivationOutcome.Undelivered;

    /// <summary>
    /// Whether an outcome is excused from the attempt budget outright rather
    /// than charged or refunded (issue #3575).
    /// </summary>
    /// <remarks>
    /// Only <see cref="ReactivationOutcome.AdmissionRefused"/>. A refunded fault
    /// is still evidence the touch was tried against the leaf and failed, so it
    /// is capped, and a leaf that faults on every touch still reaches
    /// abandonment. A refused admission is evidence of nothing about the leaf,
    /// because the drive never started, so the attempt is taken back in full,
    /// with no cap, and the consumer is retried after
    /// <see cref="AdmissionRefusedRetryDelay"/> rather than after
    /// <see cref="ReactivationRetryCooldown"/>. The retry cannot run hot: the
    /// delay doubles with each consecutive refusal up to the cooldown, so a
    /// consumer refused on every touch settles at one touch per cooldown, the
    /// spacing a charged touch already has.
    /// </remarks>
    internal static bool IsUnchargedReactivationOutcome(ReactivationOutcome outcome) =>
        outcome is ReactivationOutcome.AdmissionRefused or ReactivationOutcome.StorageStalled;

    /// <summary>
    /// Whether a touch was refused admission before its drive started, so it is
    /// retried within the pass and counted outside <c>attempted</c> (issue
    /// #3761). Narrower than <see cref="IsUnchargedReactivationOutcome"/>: a
    /// <see cref="ReactivationOutcome.StorageStalled"/> touch ran its drive, so it
    /// is an attempt, and is never retried in the same pass (issue #6007).
    /// </summary>
    internal static bool IsAdmissionRefusedReactivationOutcome(ReactivationOutcome outcome) =>
        outcome is ReactivationOutcome.AdmissionRefused;

    /// <summary>
    /// How many consecutive timed-out touches that leave a consumer's durable pin
    /// offset unmoved are tolerated before it is reported
    /// <c>stalled_without_progress</c> and retried at the cooldown (issue #6007).
    /// </summary>
    internal const int MaxStorageStallsWithoutProgress = 5;

    /// <summary>
    /// The retry delay after a timed-out touch (issue #6007): the admission ladder
    /// while the consumer's pin is still moving, the cooldown once it has stalled
    /// without progress <see cref="MaxStorageStallsWithoutProgress"/> times.
    /// </summary>
    internal static TimeSpan StorageStalledRetryDelay(int consecutiveStalls, int stallsWithoutProgress, double jitter) =>
        stallsWithoutProgress >= MaxStorageStallsWithoutProgress
            ? ReactivationRetryCooldown
            : AdmissionRefusedRetryDelay(consecutiveStalls, jitter);

    /// <summary>
    /// The first delay before a consumer whose drive was refused admission is
    /// touched again (issue #3575), before jitter.
    /// </summary>
    /// <remarks>
    /// Short, because the refusal is raised before any work and so costs one
    /// admission test to retry, and because the per-silo GC share it was refused
    /// by frees a slot as soon as any drive holding one finishes.
    /// </remarks>
    internal static readonly TimeSpan AdmissionRefusedRetryBaseDelay = TimeSpan.FromMinutes(1);

    /// <summary>
    /// How long after its <paramref name="consecutiveRefusals"/>'th consecutive
    /// refused admission a consumer becomes eligible for another touch
    /// (issue #3575).
    /// </summary>
    /// <remarks>
    /// <see cref="AdmissionRefusedRetryBaseDelay"/> doubled per consecutive
    /// refusal and stretched by up to half again, never more than
    /// <see cref="ReactivationRetryCooldown"/>. The stretch is jitter: refusals
    /// are correlated by construction, since every touch refused at one moment
    /// was refused by the same full share, so identical delays would bring them
    /// back together. The ceiling keeps a consumer that is refused on every
    /// attempt at one touch per cooldown - the spacing of a charged touch, never
    /// closer - so a silo whose gate stays full is not touched more often than
    /// the sweep already touched it.
    /// </remarks>
    /// <param name="consecutiveRefusals">Consecutive refused admissions, at least one.</param>
    /// <param name="jitter">A sample in <c>[0, 1)</c> that picks the stretch.</param>
    internal static TimeSpan AdmissionRefusedRetryDelay(int consecutiveRefusals, double jitter)
    {
        var doublings = Math.Clamp(consecutiveRefusals - 1, 0, 16);
        var nominal = Math.Min(
            ReactivationRetryCooldown.Ticks,
            AdmissionRefusedRetryBaseDelay.Ticks * (1L << doublings));
        var stretched = nominal + (long)(nominal * 0.5 * Math.Clamp(jitter, 0.0, 1.0));
        return TimeSpan.FromTicks(Math.Min(ReactivationRetryCooldown.Ticks, stretched));
    }

    /// <summary>
    /// Every declared terminal outcome, cached once.
    /// </summary>
    /// <remarks>
    /// Cached because the priming path walks it once per tree and
    /// <see cref="Enum.GetValues{TEnum}"/> allocates a fresh array on each call.
    /// Derived from the enum rather than written out, so it cannot fall behind
    /// the type it describes - which is the failure this whole issue is about.
    /// </remarks>
    private static readonly ReactivationOutcome[] AllReactivationOutcomes =
        Enum.GetValues<ReactivationOutcome>();

    /// <summary>
    /// Every <see cref="WalGcEnumerationOutcome"/>, cached for the priming walk.
    /// </summary>
    /// <remarks>
    /// Derived from the enum rather than written out, so an arm added to the
    /// taxonomy is primed by construction. A hand-maintained list is a second
    /// declaration of the same population, and issue #2938 records what happens
    /// when the two drift: the new arm ships unprimed and its zero reads as
    /// absence forever.
    /// </remarks>
    private static readonly WalGcEnumerationOutcome[] AllEnumerationOutcomes =
        Enum.GetValues<WalGcEnumerationOutcome>();

    /// <summary>
    /// Every <see cref="WalGcSchedulerTermination"/>, cached for the priming
    /// walk. Derived from the enum for the reason
    /// <see cref="AllEnumerationOutcomes"/> gives.
    /// </summary>
    private static readonly WalGcSchedulerTermination[] AllSchedulerTerminations =
        Enum.GetValues<WalGcSchedulerTermination>();

    /// <summary>
    /// The <see cref="LatticeMetrics.TagOutcome"/> tag every measurement of
    /// <see cref="LatticeMetrics.WalGcSchedulerEnumerations"/> carries for
    /// <paramref name="outcome"/>.
    /// <para>
    /// Total over the enum with no discard arm, so a member added without an arm
    /// fails the arming gate instead of silently joining another member's series.
    /// </para>
    /// </summary>
    /// <param name="outcome">The enumeration outcome to name.</param>
    /// <returns>The tag for it.</returns>
    /// <exception cref="ArgumentOutOfRangeException">The outcome has no arm.</exception>
    internal static KeyValuePair<string, object?> EnumerationOutcomeTag(WalGcEnumerationOutcome outcome) => outcome switch
    {
        WalGcEnumerationOutcome.Succeeded => LatticeMetrics.WalGcEnumerationSucceeded,
        WalGcEnumerationOutcome.Faulted => LatticeMetrics.WalGcEnumerationFaulted,
        WalGcEnumerationOutcome.Cancelled => LatticeMetrics.WalGcEnumerationCancelled,
        WalGcEnumerationOutcome.Empty => LatticeMetrics.WalGcEnumerationEmpty,
        WalGcEnumerationOutcome.AllBlank => LatticeMetrics.WalGcEnumerationAllBlank,
        WalGcEnumerationOutcome.TimedOut => LatticeMetrics.WalGcEnumerationTimedOut,
        _ => throw new ArgumentOutOfRangeException(nameof(outcome), outcome, "Unmapped WAL GC enumeration outcome."),
    };

    /// <summary>
    /// The <see cref="LatticeMetrics.TagReason"/> tag every measurement of
    /// <see cref="LatticeMetrics.WalGcSchedulerTerminations"/> carries for
    /// <paramref name="reason"/>. Total over the enum, for the reason
    /// <see cref="EnumerationOutcomeTag"/> gives.
    /// </summary>
    /// <param name="reason">The termination reason to name.</param>
    /// <returns>The tag for it.</returns>
    /// <exception cref="ArgumentOutOfRangeException">The reason has no arm.</exception>
    internal static KeyValuePair<string, object?> TerminationTag(WalGcSchedulerTermination reason) => reason switch
    {
        WalGcSchedulerTermination.Disabled => LatticeMetrics.WalGcSchedulerStoppedDisabled,
        WalGcSchedulerTermination.Cancelled => LatticeMetrics.WalGcSchedulerStoppedCancelled,
        WalGcSchedulerTermination.Faulted => LatticeMetrics.WalGcSchedulerStoppedFaulted,
        _ => throw new ArgumentOutOfRangeException(nameof(reason), reason, "Unmapped WAL GC scheduler termination."),
    };

    /// <summary>
    /// How long one registry enumeration is allowed to take before the pass
    /// abandons it.
    /// <para>
    /// A <b>liveness</b> bound, not a performance one. The enumeration is a
    /// single grain call returning a list of tree ids; anything approaching this
    /// is already pathological, and the value of the bound is not that it is
    /// tight but that it is finite - an await with no bound at all is how one
    /// stalled call ends every tree's collection on the silo permanently, with no
    /// event anywhere to explain it.
    /// </para>
    /// </summary>
    private static readonly TimeSpan EnumerationBudget = TimeSpan.FromMinutes(1);

    /// <summary>
    /// How long one tree's collection is allowed to take before the pass
    /// abandons it and moves to the next tree.
    /// <para>
    /// A liveness bound, for the reason <see cref="EnumerationBudget"/> gives,
    /// and deliberately loose: a collection legitimately does storage work whose
    /// duration scales with the tree, and the observed cadence on the silo that
    /// motivated this was tens of seconds per <i>pass</i> across nineteen trees.
    /// A single tree exceeding this has left that range by two orders of
    /// magnitude.
    /// </para>
    /// <para>
    /// Expiring is not fatal to the pass: the tree records a failed pass, relaxes
    /// on its own timeline, and its siblings keep their schedules - which is the
    /// behaviour a tree that throws already gets. What changes is that a tree
    /// which <i>hangs</i> now gets it too.
    /// </para>
    /// </summary>
    private static readonly TimeSpan TreeCollectBudget = TimeSpan.FromMinutes(10);

    /// <summary>
    /// Bounds one await so that an operation which never returns cannot stall
    /// the scheduler loop permanently.
    /// <para>
    /// <b>The bound is per await, not per pass or per tree.</b> A tree whose
    /// collect makes two bounded awaits can therefore spend two budgets before
    /// the pass moves on. That is deliberate: each await is a separate place the
    /// loop can stop, and the property being bought is that none of them is
    /// unbounded, not that their sum is small.
    /// </para>
    /// <para>
    /// <b>The operation is abandoned, not cancelled.</b> It keeps its own
    /// cancellation token - the host's stopping token - so shutdown still
    /// propagates, but a hang is by definition an operation not responding to
    /// its token, so waiting on it to notice one would be waiting on the thing
    /// that is already wrong. An abandoned operation's later fault is observed
    /// here so it cannot resurface as an unobserved task exception attributed to
    /// nothing.
    /// </para>
    /// <para>
    /// <b>No timer is armed for an operation that is already complete.</b>
    /// <see cref="Task.WaitAsync(TimeSpan, TimeProvider, CancellationToken)"/>
    /// returns the task itself on that fast path. This is load-bearing rather
    /// than incidental: the cadence fixtures drive a virtual clock whose
    /// next-timer signal completes on <i>any</i> arming, so a budget timer armed
    /// unconditionally would release every test's synchronisation part-way
    /// through a pass and make the whole harness race.
    /// </para>
    /// </summary>
    /// <typeparam name="T">The operation's result.</typeparam>
    /// <param name="operation">The operation to bound.</param>
    /// <param name="budget">How long it is allowed to take.</param>
    /// <param name="stoppingToken">Abandons the wait early on shutdown.</param>
    /// <returns>The bounded operation.</returns>
    /// <exception cref="TimeoutException">The budget expired.</exception>
    /// <exception cref="OperationCanceledException">The silo is shutting down.</exception>
    private Task<T> Bounded<T>(Task<T> operation, TimeSpan budget, CancellationToken stoppingToken)
    {
        ObserveIfAbandoned(operation);
        return operation.WaitAsync(budget, _time, stoppingToken);
    }

    /// <inheritdoc cref="Bounded{T}(Task{T}, TimeSpan, CancellationToken)" />
    private Task Bounded(Task operation, TimeSpan budget, CancellationToken stoppingToken)
    {
        ObserveIfAbandoned(operation);
        return operation.WaitAsync(budget, _time, stoppingToken);
    }

    /// <summary>
    /// Observes the fault of an operation this scheduler may stop awaiting, so
    /// that abandoning one cannot surface later as an unobserved task exception
    /// with no context attached to it.
    /// </summary>
    /// <param name="operation">The operation that may be abandoned.</param>
    private static void ObserveIfAbandoned(Task operation)
    {
        if (operation.IsCompleted)
        {
            if (operation.IsFaulted)
            {
                _ = operation.Exception;
            }
            return;
        }

        _ = operation.ContinueWith(
            static faulted => _ = faulted.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    /// <summary>
    /// Attribution for a <see cref="TimeoutException"/> whose measured elapsed
    /// reached the budget, which is what this scheduler's own bound firing looks
    /// like. It is the weaker of the two directions - see
    /// <see cref="AttributeTimeout"/> - because an operation may also time out of
    /// its own accord at that same moment.
    /// </summary>
    internal const string TimeoutSourceThisBound = "this bound";

    /// <summary>
    /// Attribution for a <see cref="TimeoutException"/> that arrived before the
    /// budget could possibly have expired, and so came from the operation. This
    /// is the decisive direction: the shortfall proves it.
    /// </summary>
    internal const string TimeoutSourceInsideOperation = "inside the operation";

    /// <summary>
    /// Attribution for a <see cref="TimeoutException"/> raised after the bounded
    /// await had already returned, by code no budget covered.
    /// </summary>
    internal const string TimeoutSourceAfterBoundedAwait = "code after the bounded await";

    /// <summary>
    /// Attributes a <see cref="TimeoutException"/> caught around a bounded await
    /// either to this scheduler's budget or to the operation underneath it.
    /// <para>
    /// <b>Why an attribution is needed at all.</b> <see cref="Bounded{T}"/> is
    /// <see cref="Task.WaitAsync(TimeSpan, TimeProvider, CancellationToken)"/>,
    /// which raises <see cref="TimeoutException"/> when the budget expires - and
    /// which propagates a <see cref="TimeoutException"/> thrown by the operation
    /// itself unchanged. An Orleans response timeout is a
    /// <see cref="TimeoutException"/>, so both arrive at the same catch with the
    /// same type and nothing on them to tell them apart. A message naming only
    /// the declared budget therefore reads identically whether the operation ran
    /// for the full budget or for a fraction of it, and asserts a cause it has
    /// not established. That is not hypothetical: a diagnostic run read the
    /// constant off one of these lines, concluded the bound had fired, and had
    /// to withdraw the result once the true elapsed was reconstructed.
    /// </para>
    /// <para>
    /// <b>Why the measured elapsed settles it, in the direction that matters.</b>
    /// <c>WaitAsync</c> cannot raise its timeout before the budget has elapsed,
    /// so an elapsed shorter than the budget <i>proves</i> the exception came
    /// from inside the operation. The converse is weaker: at or beyond the
    /// budget the two are genuinely indistinguishable, because an operation may
    /// time out of its own accord at that same moment. The asymmetry is
    /// deliberate and is why the comparison is <c>&gt;=</c> rather than
    /// <c>&gt;</c> - under a virtual clock the bound fires at exactly the budget.
    /// The reading this exists to prevent is "our bound fired" when it did not,
    /// and that reading is now unreachable.
    /// </para>
    /// </summary>
    /// <param name="elapsed">Measured wall time across the bounded await.</param>
    /// <param name="budget">The budget that await was given.</param>
    /// <returns>The attribution to log.</returns>
    private static string AttributeTimeout(TimeSpan elapsed, TimeSpan budget) =>
        elapsed >= budget ? TimeoutSourceThisBound : TimeoutSourceInsideOperation;

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Tier-2 reachability priming, and deliberately the first statement of
        // the method: above the disabled-by-configuration return, above the
        // startup stagger, and above every await. Priming anywhere below one of
        // those would make "this silo has the instrument but never got that far"
        // byte-identical to "this build does not have the instrument", which is
        // the ambiguity the whole issue is about. The phase gauge needs no
        // priming of its own - an observable instrument publishes from its
        // declaration site - which is what makes its presence the build witness
        // for every counter here.
        PrimeSchedulerLiveness();
        WalGcSchedulerPhaseCensus.Enter(WalGcSchedulerPhase.Starting, tree: null, _time);

        var options = optionsMonitor.Get(Options.DefaultName);
        var interval = options.WalGcInterval;
        if (interval <= TimeSpan.Zero)
        {
            // Explicitly disabled: the WAL is trimmed only by an
            // explicit RunOnceAsync caller (an admin trigger or the
            // replication maintenance grain for replicated trees).
            logger.LogDebug(
                "WAL GC scheduler disabled (WalGcInterval <= 0).");
            Terminate(WalGcSchedulerTermination.Disabled, WalGcSchedulerPhase.Disabled);
            return;
        }

        // A non-positive floor disables the adaptive cadence, and a floor above
        // the ceiling is meaningless; both collapse the band to the configured
        // interval, which reproduces the historical fixed-interval tick exactly.
        var minInterval = options.WalGcMinInterval;
        if (minInterval <= TimeSpan.Zero || minInterval > interval)
        {
            minInterval = interval;
        }

        // Never make a host wait longer for its first pass than its own
        // configured ceiling.
        var startupWindow = options.WalGcStartupDelay;
        if (startupWindow > interval)
        {
            startupWindow = interval;
        }

        _quietWait = minInterval;
        _faultWait = minInterval;
        _consecutiveFaults = 0;
        ConfigureLoadShedding(options, minInterval);

        try
        {
            if (!await SafeDelayAsync(RandomStartupDelay(startupWindow), stoppingToken).ConfigureAwait(false))
            {
                Terminate(WalGcSchedulerTermination.Cancelled, WalGcSchedulerPhase.Stopped);
                return;
            }

            while (!stoppingToken.IsCancellationRequested)
            {
                var decision = await RunPassAsync(minInterval, interval, stoppingToken).ConfigureAwait(false);

                // Observed here rather than inside RunPassAsync, because this
                // site post-dominates every return from it - the cancelled
                // enumerate, the faulted enumerate, the mid-loop cancellations,
                // the no-collectable-tree relax, and the normal return. The
                // relaxing quiet wait is the only positive signature a loop that
                // is alive and failing every pass has, so it must be recorded on
                // exactly the passes that write nothing else.
                LatticeMetrics.WalGcSchedulerWait.Record(decision.Wait.TotalSeconds, LatticeTenantLabel.Platform);

                // The same post-dominating site, for the same reason, and
                // deliberately not folded into the observation above (issue
                // #3064). That one answers "how long is the scheduler about to
                // sleep"; these answer "which of the two silo-wide ladders
                // produced that, and how long has the registry been unreadable".
                // They are distinct questions because Wait and BackoffLevel
                // diverge on the scheduled path, where the sleep is the time
                // until the next tree falls due and the ladder is parked at the
                // floor - so publishing the wait in place of the level would
                // report a climbing backoff on a perfectly healthy silo.
                //
                // Recorded unconditionally, on every pass and every path,
                // including the very first and including a silo that owns no tree
                // at all. That siting is load-bearing and must not be moved onto
                // the fault path: primed only when a fault occurs, an absent
                // series would mean either "nothing has gone wrong" or "this
                // build is not deployed", and this epic confused exactly those
                // two more than once at real cost. Nor can it share
                // LatticeMetrics.WalGcInterval's site, which is per-tree and
                // therefore silent on precisely the zero-tree silo that most
                // needs a liveness witness. Recorded here, an absent series is a
                // statement about the deployment and never about the system's
                // health.
                LatticeMetrics.WalGcSchedulerBackoff.Record(
                    decision.BackoffLevel.TotalSeconds,
                    WalGcBackoffCauseTag(decision.Cause),
                    LatticeTenantLabel.Platform);
                LatticeMetrics.WalGcSchedulerConsecutiveFaults.Record(
                    _consecutiveFaults,
                    WalGcBackoffCauseTag(decision.Cause),
                    LatticeTenantLabel.Platform);

                WalGcSchedulerPhaseCensus.Enter(WalGcSchedulerPhase.Waiting, tree: null, _time);
                if (!await SafeDelayAsync(decision.Wait, stoppingToken).ConfigureAwait(false))
                {
                    Terminate(WalGcSchedulerTermination.Cancelled, WalGcSchedulerPhase.Stopped);
                    return;
                }
            }

            Terminate(WalGcSchedulerTermination.Cancelled, WalGcSchedulerPhase.Stopped);
        }
        catch (Exception)
        {
            // Recorded and rethrown, never swallowed. Swallowing would convert a
            // fault the host is configured to act on into precisely the silent,
            // permanent stop this issue exists to make visible.
            Terminate(WalGcSchedulerTermination.Faulted, WalGcSchedulerPhase.Stopped);
            throw;
        }
    }

    /// <summary>
    /// Records that the loop has ended, on both halves of the liveness set: the
    /// counter says why, and the phase census says the silo now has no sweep and
    /// for how long.
    /// </summary>
    /// <param name="reason">Why the loop stopped.</param>
    /// <param name="phase">The terminal phase to park the census in.</param>
    private void Terminate(WalGcSchedulerTermination reason, WalGcSchedulerPhase phase)
    {
        LatticeMetrics.WalGcSchedulerTerminations.Add(
            1,
            TerminationTag(reason),
            LatticeTenantLabel.Platform);
        WalGcSchedulerPhaseCensus.Enter(phase, tree: null, _time);
    }

    /// <summary>
    /// Zero-primes every silo-scoped liveness series this scheduler owns, so
    /// that a zero on any of them is a measurement rather than an unpublished
    /// series.
    /// <para>
    /// The taxonomies are primed by <b>walking their enums</b> rather than by
    /// listing their arms. A list is a second declaration of the same
    /// population, and issue #2938 is the record of what happens when one of the
    /// two moves: an arm added to the enum and not to the list ships unprimed,
    /// and its zero reads as absence forever after.
    /// </para>
    /// <para>
    /// <see cref="LatticeMetrics.WalGcSchedulerWait"/> and
    /// <see cref="LatticeMetrics.WalGcSchedulerPassDuration"/> are deliberately
    /// absent from this method. The empty state of a duration distribution is
    /// undefined rather than zero - a scheduler that has not waited has not
    /// waited zero seconds - so a primed observation would be a fabricated
    /// sample that drags every percentile toward it. Their liveness is anchored
    /// to <see cref="LatticeMetrics.WalGcSchedulerPassesStarted"/> instead, which
    /// is primed here, and the one-observation-per-started-pass relation is
    /// asserted by fixture for both.
    /// </para>
    /// </summary>
    private static void PrimeSchedulerLiveness()
    {
        LatticeMetrics.WalGcSchedulerPassesStarted.Add(0, LatticeTenantLabel.Platform);

        foreach (var outcome in AllEnumerationOutcomes)
        {
            LatticeMetrics.WalGcSchedulerEnumerations.Add(
                0,
                EnumerationOutcomeTag(outcome),
                LatticeTenantLabel.Platform);
        }

        foreach (var reason in AllSchedulerTerminations)
        {
            LatticeMetrics.WalGcSchedulerTerminations.Add(
                0,
                TerminationTag(reason),
                LatticeTenantLabel.Platform);
        }
    }

    /// <summary>
    /// Computes the randomized delay before the first GC pass: a uniform value
    /// in <c>[window / 2, window)</c>. The floor of half a window keeps the
    /// first pass out of the silo's activation storm, and the random component
    /// spreads the first pass across silos so a rolling restart does not align
    /// every silo's fan-out. A non-positive window means "no stagger": the first
    /// pass runs immediately.
    /// </summary>
    private static TimeSpan RandomStartupDelay(TimeSpan window)
    {
        if (window <= TimeSpan.Zero)
        {
            return TimeSpan.Zero;
        }

        var half = window / 2;
        return half + (half * Random.Shared.NextDouble());
    }

    private async Task<bool> SafeDelayAsync(TimeSpan delay, CancellationToken stoppingToken)
    {
        // Clamp before delegating: Task.Delay throws ArgumentOutOfRangeException
        // synchronously for a delay above MaxSchedulableDelay, and that throw
        // would escape ExecuteAsync and stop the host. An out-of-range cadence
        // knob must degrade the scheduler, never fault the silo.
        if (delay > MaxSchedulableDelay)
        {
            delay = MaxSchedulableDelay;
        }

        try
        {
            await Task.Delay(delay, _time, stoppingToken).ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException)
        {
            return false;
        }
    }

    /// <summary>
    /// One scheduling pass's decision: how long to sleep, and the scheduler-wide
    /// backoff state that produced it (issue #3064).
    /// </summary>
    /// <remarks>
    /// <para>
    /// A pass used to return a bare <see cref="TimeSpan"/>, which is why the
    /// scheduler's most important distinction - "I could not read the registry"
    /// versus "I read it and there is nothing to do" - was invisible both to the
    /// caller and to metering. Returning the cause alongside the wait makes that
    /// distinction impossible to drop: a new return path cannot compile without
    /// stating which arm it is.
    /// </para>
    /// <para>
    /// <paramref name="BackoffLevel"/> is the scheduler-wide backoff <i>in force</i>,
    /// which is not always <paramref name="Wait"/>: an ordinary scheduled pass
    /// sleeps until the next tree is due, but no backoff is in force, so it reports
    /// the floor. Publishing the sleep instead would make a silo with a long quiet
    /// cadence indistinguishable from one that had backed off, which is the
    /// ambiguity this whole change exists to remove.
    /// </para>
    /// </remarks>
    /// <param name="Wait">How long to sleep before the next pass.</param>
    /// <param name="Cause">Which silo-wide ladder, if any, produced this pass's backoff.</param>
    /// <param name="BackoffLevel">The scheduler-wide backoff currently in force.</param>
    private readonly record struct PassDecision(
        TimeSpan Wait,
        BackoffCause Cause,
        TimeSpan BackoffLevel);

    /// <summary>
    /// Runs one scheduling pass: collects every registered tree whose adaptive
    /// interval has elapsed, updates each collected tree's next due time from
    /// what its pass reclaimed, and returns how long to sleep before the next
    /// pass (the earliest due time across every registered tree).
    /// <para>
    /// Per-tree failures are swallowed and logged so one wedged tree never
    /// stalls the cadence for the rest - a throwing tree relaxes on its own
    /// timeline while its siblings keep their own schedules. The registry
    /// enumeration is likewise guarded so a transient registry fault is retried
    /// rather than killing the scheduler.
    /// </para>
    /// </summary>
    private async Task<PassDecision> RunPassAsync(TimeSpan minInterval, TimeSpan interval, CancellationToken stoppingToken)
    {
        // The heartbeat, and its placement is the whole point of it: above the
        // try, above the registry call, above anything that can fail. Every
        // other wal_gc series is written per tree after this enumeration
        // succeeds, so a pass that dies at the first await writes nothing else
        // at all - which is what makes a loop that is alive and failing
        // indistinguishable from a loop that has returned. This counter is the
        // one observable that separates them.
        LatticeMetrics.WalGcSchedulerPassesStarted.Add(1, LatticeTenantLabel.Platform);

        // Paired with the heartbeat above and recorded in a finally below, so
        // that exactly one observation exists per started pass however the pass
        // ends. That pairing is the anchor a fixture asserts, and it is what
        // keeps a duration histogram from going vacuous: "no new observations"
        // cannot be mistaken for "no passes" while a counter next to it is
        // independently visible and flat.
        //
        // Read off GetUtcNow rather than GetElapsedTime because a TimeProvider
        // is only obliged to virtualise the former, and a duration that silently
        // fell back to wall clock under a virtual clock would be untestable at
        // exactly the timescales worth testing.
        var startedAt = _time.GetUtcNow();

        try
        {
            return await RunPassCoreAsync(minInterval, interval, stoppingToken).ConfigureAwait(false);
        }
        finally
        {
            // A faulted or abandoned pass is the population whose duration
            // matters most: a pass that dies at a response timeout has a
            // duration which is itself the diagnosis, and the selected wait
            // cannot show it. Recording only on the success path would discard
            // precisely the interesting cases, so this sits in a finally.
            // The clamp is hoisted into a local deliberately. A relational '<'
            // inside the first argument of an emission call defeats the
            // repository's metric-emission scanner, whose argument splitter
            // treats '<' as a generic-argument open and so never finds the
            // comma: the tenant dimension it is checking for becomes invisible
            // and the site is reported as missing one. Math.Max says the same
            // thing with no angle bracket.
            var elapsed = _time.GetUtcNow() - startedAt;
            var seconds = Math.Max(0d, elapsed.TotalSeconds);
            LatticeMetrics.WalGcSchedulerPassDuration.Record(seconds, LatticeTenantLabel.Platform);
        }
    }

    /// <summary>
    /// The body of one pass. Split from <see cref="RunPassAsync"/> so that the
    /// heartbeat counter and the duration histogram bracket every exit from it,
    /// including the three that return early on a failed enumeration.
    /// </summary>
    /// <param name="minInterval">The adaptive floor.</param>
    /// <param name="interval">The adaptive ceiling.</param>
    /// <param name="stoppingToken">Cancelled when the silo is shutting down.</param>
    /// <returns>How long to sleep before the next pass, and why.</returns>
    private async Task<PassDecision> RunPassCoreAsync(
        TimeSpan minInterval,
        TimeSpan interval,
        CancellationToken stoppingToken)
    {
        // Reachability layer (issue #3075). Taken as the very first statement,
        // above every exit below, so that every terminating path out of this
        // method is accounted for against it. Advancing rather than priming is
        // load-bearing: Add(0) is idempotent on a counter, so a primed series
        // establishes only that the region was reached at least once and can
        // never say it was reached on this pass - which is the question a flat
        // wal.gc.interval or wal.gc.passes actually raises.
        RecordPassReach(LatticeMetrics.ReachPassEntered);

        WalGcSchedulerPhaseCensus.Enter(WalGcSchedulerPhase.Enumerating, tree: null, _time);

        IReadOnlyList<string> treeIds;

        // Measured rather than assumed, for the reason AttributeTimeout gives:
        // the catch below cannot tell this scheduler's bound from a timeout
        // thrown inside the operation, and only the elapsed separates them.
        var enumerationStartedAt = _time.GetUtcNow();

        try
        {
            var registry = grainFactory.GetLatticeRegistry();
            treeIds = await Bounded(registry.GetAllTreeIdsAsync(), EnumerationBudget, stoppingToken)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            RecordPassReach(LatticeMetrics.ReachRegistryCancelled);

            // An orderly silo shutdown. Recorded rather than returned silently:
            // before this arm existed, this was the quietest of the three exits
            // from this method, emitting neither a log line nor a metric, so a
            // shutdown mid-enumeration left no trace of any kind.
            //
            // Guarded on the stopping token rather than on the exception type
            // alone, so that a bound firing can never be absorbed as a shutdown.
            //
            // Reported as Scheduled rather than Faulted (issue #3064): the
            // registry told us nothing, but we did not ask it to - we withdrew
            // the question. Laddering a shutdown onto the fault path would make
            // every orderly restart contribute to the consecutive-fault streak
            // that is meant to mean "the registry cannot be read".
            RecordEnumeration(WalGcEnumerationOutcome.Cancelled);
            return new PassDecision(minInterval, BackoffCause.Scheduled, minInterval);
        }
        catch (TimeoutException)
        {
            // A budget-shaped failure, though not necessarily ours - see
            // AttributeTimeout. The arm stays apart from the faulted arm below
            // in the metric, for the original reason: a fault is a property of
            // the registry and a timeout is a property of a bound, and folding
            // the second into the first would let a decision of ours present as
            // a finding about the system. It no longer stays apart in the
            // backoff, which ladders identically - see the comment on that
            // ladder below for why the two views differ on purpose.
            //
            // The arm deliberately does not split by attribution. It is the
            // scheduler's account of "this pass enumerated nothing because an
            // await ran out of time", which holds either way, and splitting it
            // would silently change the meaning of a series that dashboards and
            // alerts already read. The log line below carries the
            // discrimination instead, which is where a reader who needs the
            // cause is already looking.
            RecordEnumeration(WalGcEnumerationOutcome.TimedOut);
            RecordPassReach(LatticeMetrics.ReachRegistryTimedOut);
            var elapsed = _time.GetUtcNow() - enumerationStartedAt;
            logger.LogWarning(
                "WAL GC scheduler abandoned the registry enumeration after {Elapsed} against a {Budget} budget, "
                + "attributed to {TimeoutSource} ({ConsecutiveFaults} consecutive); will retry on the next tick. An "
                + "elapsed short of the budget means the TimeoutException came from inside the operation - an Orleans "
                + "response timeout, 30s by default - and not from this bound; the two are indistinguishable by "
                + "exception type, so the measured elapsed is the only thing that separates them.",
                elapsed,
                EnumerationBudget,
                AttributeTimeout(elapsed, EnumerationBudget),
                _consecutiveFaults + 1);

            // Laddered on the fault path, not the quiet one (issue #3064). The
            // two arms stay distinct in WalGcSchedulerEnumerations, which is
            // where the registry-did-not-answer versus a-bound-expired
            // distinction belongs; for the purpose of choosing a backoff they
            // are the same event, because both mean the registry did not
            // answer. A backoff that relaxes on an absence of information is
            // the inversion that issue exists to remove, and a timed-out
            // enumeration is the exact shape the wedged-registry incident took.
            _consecutiveFaults++;
            var timedOutWait = Faulted(minInterval, interval);
            return new PassDecision(timedOutWait, BackoffCause.Faulted, timedOutWait);
        }
        catch (Exception ex)
        {
            // A transient fan-out failure (silo restart, registry not
            // yet ready during startup) must not kill the scheduler; the
            // next tick retries the whole pass.
            //
            // Raised from LogDebug to a warning: this is candidate (A) of issue
            // #3060, and at debug level the one line that names the cause was
            // absent from every deployed log stream, leaving a silo whose sweep
            // had stopped with no evidence anywhere at any level.
            //
            // Laddered separately from the quiet path and to a far lower ceiling
            // (issue #3064): this wait is how long the scheduler stays blind to
            // the fault clearing, and sharing the quiet ceiling made that up to a
            // full WalGcInterval - an hour at stock defaults - during which a
            // recovered silo looks identical to a dead one.
            RecordEnumeration(WalGcEnumerationOutcome.Faulted);
            _consecutiveFaults++;
            logger.LogWarning(
                ex,
                "WAL GC scheduler failed to enumerate trees ({ConsecutiveFaults} consecutive); will retry on the next tick.",
                _consecutiveFaults);
            RecordPassReach(LatticeMetrics.ReachRegistryFailed);
            var faultWait = Faulted(minInterval, interval);
            return new PassDecision(faultWait, BackoffCause.Faulted, faultWait);
        }

        RecordEnumeration(ClassifyEnumeration(treeIds));

        // The registry answered. That is the whole of what the faulted ladder
        // measures, so it resets here rather than further down: a success that
        // finds no trees is still proof the registry can be read, and gating the
        // reset on having found something would leave an empty silo laddered on
        // the fault path forever.
        _faultWait = minInterval;
        _consecutiveFaults = 0;

        var generation = ++_generation;
        var nowTicks = _time.GetUtcNow().UtcTicks;
        var earliestDueTicks = long.MaxValue;
        var tracked = 0;

        // Indexed rather than foreach: enumerating an IReadOnlyList<string>
        // through its interface boxes the underlying struct enumerator, and this
        // loop runs on every pass for every registered tree.
        for (var i = 0; i < treeIds.Count; i++)
        {
            var treeId = treeIds[i];
            if (stoppingToken.IsCancellationRequested)
            {
                RecordPassReach(LatticeMetrics.ReachLoopCancelled);
                return new PassDecision(minInterval, BackoffCause.Scheduled, minInterval);
            }
            if (string.IsNullOrEmpty(treeId))
            {
                continue;
            }

            // Recorded for every enumerated tree, due or not. Paired with
            // tree_collected below: the difference between the two is the set
            // skipped by the not-yet-due continue further down, which is the
            // healthy majority on any given pass rather than a fault.
            var seenTreeTag = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, treeId);
            LatticeMetrics.WalGcTreeReach.Add(
                1,
                seenTreeTag,
                LatticeMetrics.ReachTreeSeen,
                LatticeTenantLabel.ForTree(treeId));

            if (!_cadence.TryGetValue(treeId, out var cadence))
            {
                // First sighting: due immediately and seeded at the responsive
                // floor, so a freshly registered tree is collected on this pass
                // rather than waiting out an interval it was never scheduled in.
                // Generation 0 is the never-observed sentinel; a real generation
                // always starts at 1.
                cadence = new TreeCadence(minInterval.Ticks, nowTicks, 0);
            }

            // Counted per distinct entry, so a registry that reports an id twice
            // cannot inflate the count and suppress pruning.
            if (cadence.Generation != generation)
            {
                tracked++;
            }

            if (cadence.NextDueTicks > nowTicks)
            {
                _cadence[treeId] = cadence with { Generation = generation };
                if (cadence.NextDueTicks < earliestDueTicks)
                {
                    earliestDueTicks = cadence.NextDueTicks;
                }
                continue;
            }

            // Estate load shedding (epic #6907, item #6912). A due tree whose
            // census target sheds is deferred here, before anything of its pass
            // runs: it keeps its due time and is asked about again at its
            // re-check. Like a not-yet-due tree it is seen and not collected.
            if (!TryAdmitPass(treeId, ref cadence, nowTicks, out var shedding))
            {
                _cadence[treeId] = cadence with { Generation = generation };
                if (cadence.RecheckTicks < earliestDueTicks)
                {
                    earliestDueTicks = cadence.RecheckTicks;
                }
                continue;
            }

            TimeSpan next;
            try
            {
                next = await CollectTreeAsync(
                    treeId,
                    TimeSpan.FromTicks(cadence.IntervalTicks),
                    minInterval,
                    interval,
                    stoppingToken,
                    shedding).ConfigureAwait(false);
            }
            finally
            {
                CompletePass(treeId, shedding);
            }

            var dueTicks = SaturatingDueTicks(_time.GetUtcNow().UtcTicks, next.Ticks);
            _cadence[treeId] = new TreeCadence(next.Ticks, dueTicks, generation);
            if (dueTicks < earliestDueTicks)
            {
                earliestDueTicks = dueTicks;
            }
        }

        WalGcSchedulerPhaseCensus.Enter(WalGcSchedulerPhase.Pruning, tree: null, _time);
        PruneRetiredTrees(generation, tracked);

        if (earliestDueTicks == long.MaxValue)
        {
            // No collectable tree is registered yet. Relax on the same schedule
            // a quiet tree would, so an empty silo costs nothing while a silo
            // whose first tree is about to register still picks it up promptly.
            RecordPassReach(LatticeMetrics.ReachNoDueTree);
            var quietWait = Quiet(minInterval, interval);
            return new PassDecision(quietWait, BackoffCause.Empty, quietWait);
        }

        _quietWait = minInterval;
        var wait = earliestDueTicks - _time.GetUtcNow().UtcTicks;
        if (wait <= 0)
        {
            RecordPassReach(LatticeMetrics.ReachPassCompletedImmediate);
            return new PassDecision(TimeSpan.Zero, BackoffCause.Scheduled, minInterval);
        }

        RecordPassReach(LatticeMetrics.ReachPassCompletedScheduled);
        return new PassDecision(
            TimeSpan.FromTicks(wait > interval.Ticks ? interval.Ticks : wait),
            BackoffCause.Scheduled,
            minInterval);
    }

    /// <summary>
    /// Records one enumeration outcome on
    /// <see cref="LatticeMetrics.WalGcSchedulerEnumerations"/>.
    /// <para>
    /// A single emission site, so that the priming walk and the real recording
    /// cannot drift into carrying different tag sets - the failure that makes a
    /// primed series and a measured series fail to join.
    /// </para>
    /// </summary>
    /// <param name="outcome">What the enumeration produced.</param>
    private static void RecordEnumeration(WalGcEnumerationOutcome outcome) =>
        LatticeMetrics.WalGcSchedulerEnumerations.Add(
            1,
            EnumerationOutcomeTag(outcome),
            LatticeTenantLabel.Platform);

    /// <summary>
    /// Classifies a registry answer that did not throw.
    /// <para>
    /// The scheduler's quiet wait documents three conditions - an empty
    /// registry, a faulted registry, and a registry reporting only blank ids -
    /// that until now shared one silent path and one observable. This separates
    /// the two that are not faults, because a registry answering with ids that
    /// are all blank reports success, returns content, and collects nothing: on
    /// every other series it is indistinguishable from an idle silo, which is
    /// exactly why it needs an arm of its own.
    /// </para>
    /// </summary>
    /// <param name="treeIds">The ids the registry returned.</param>
    /// <returns>The arm to record.</returns>
    private static WalGcEnumerationOutcome ClassifyEnumeration(IReadOnlyList<string> treeIds)
    {
        if (treeIds.Count == 0)
        {
            return WalGcEnumerationOutcome.Empty;
        }

        // Indexed rather than foreach, for the reason the collection loop gives:
        // enumerating an IReadOnlyList<string> through its interface boxes the
        // underlying struct enumerator, and this runs on every pass.
        for (var i = 0; i < treeIds.Count; i++)
        {
            if (!string.IsNullOrEmpty(treeIds[i]))
            {
                return WalGcEnumerationOutcome.Succeeded;
            }
        }

        return WalGcEnumerationOutcome.AllBlank;
    }

    /// <summary>
    /// Which of the scheduler's two silo-wide backoff ladders produced a pass's
    /// backoff level, or that neither did.
    /// <para>
    /// The scheduler backs off for two reasons that were, until issue #3064,
    /// byte-identical downstream: the registry <b>could not be read</b>, and the
    /// registry <b>was read and holds nothing to collect</b>. One is the estate
    /// being unreadable; the other is the estate being idle. They shared a
    /// ladder and had no tag between them, so an operator reading a long backoff
    /// could not tell a wedged silo from an empty one - the single most
    /// important distinction this scheduler has.
    /// </para>
    /// <para>
    /// The split is on principle rather than tuning. <see cref="Empty"/> backs
    /// off on <b>true information</b>: it asked, it was answered, and the answer
    /// was "nothing". <see cref="Faulted"/> backs off on <b>an absence of
    /// information</b> - it learned nothing, and then used having-learned-nothing
    /// as grounds to look less often. Only the second is inverted, which is why
    /// only the second is bounded (see <see cref="FaultRetryCeiling"/>) while an
    /// idle silo is still free to relax all the way to its configured interval.
    /// </para>
    /// <para>
    /// <see cref="Scheduled"/> is the steady state, and it does double duty as
    /// the deployment witness: it is recorded on every healthy pass, so the
    /// presence of this tag's series proves the build shipped, and its
    /// disappearance is itself the transition signal.
    /// </para>
    /// <para>
    /// The <see cref="InstrumentedEnumAttribute"/> names
    /// <c>orleans.lattice.wal.gc.scheduler_backoff</c> only, because the
    /// attribute is single-use. These members arm the <c>cause</c> tag of
    /// <see cref="LatticeMetrics.WalGcSchedulerConsecutiveFaults"/> identically -
    /// the two are recorded side by side at one site from one
    /// <see cref="PassDecision"/>, so they cannot diverge - and the arming
    /// relation the attribute asserts is one-directional, so covering one
    /// instrument covers every member.
    /// </para>
    /// </summary>
    [InstrumentedEnum(
        typeof(LatticeWalGcScheduler),
        "orleans.lattice.wal.gc.scheduler_backoff",
        LatticeMetrics.TagWalGcBackoffCause)]
    private enum BackoffCause
    {
        /// <summary>
        /// The registry answered and at least one collectable tree is tracked,
        /// so the pass sleeps until the next one falls due. No silo-wide backoff
        /// is in force and the reported level is the floor.
        /// </summary>
        Scheduled = 0,

        /// <summary>
        /// The registry could not be read - it threw, or our own enumeration
        /// bound fired. The scheduler learned nothing about the estate, so this
        /// is the ladder that is bounded.
        /// </summary>
        Faulted = 1,

        /// <summary>
        /// The registry was read successfully and holds no collectable tree.
        /// A legitimate cheap-idle relax on true information.
        /// </summary>
        Empty = 2,
    }

    /// <summary>
    /// Maps a <see cref="BackoffCause"/> to its metric tag.
    /// <para>
    /// A single, uniquely-named mapping method is load-bearing rather than
    /// stylistic: the repository's dashboard tag-domain resolver derives a
    /// tag's value domain by descending into exactly one uniquely-named helper,
    /// and declines to descend into a method name declared more than once under
    /// <c>src/</c>. Passing a struct member or a local at the emission site
    /// leaves the domain underivable and the panel unverifiable.
    /// </para>
    /// </summary>
    /// <param name="cause">The ladder that produced the pass's backoff level.</param>
    /// <returns>The <see cref="LatticeMetrics.TagWalGcBackoffCause"/> tag.</returns>
    private static KeyValuePair<string, object?> WalGcBackoffCauseTag(BackoffCause cause) => cause switch
    {
        BackoffCause.Faulted => LatticeMetrics.WalGcBackoffFaulted,
        BackoffCause.Empty => LatticeMetrics.WalGcBackoffEmpty,
        _ => LatticeMetrics.WalGcBackoffScheduled,
    };

    /// <summary>
    /// Runs one GC pass for a single tree, publishes its metering, and returns
    /// the interval to wait before collecting that tree again: the floor when
    /// the pass reclaimed entries (backlog was present above the trim floor), a
    /// relaxed interval otherwise.
    /// </summary>
    private async Task<TimeSpan> CollectTreeAsync(
        string treeId,
        TimeSpan currentInterval,
        TimeSpan minInterval,
        TimeSpan interval,
        CancellationToken stoppingToken,
        PassShedding? shedding = null)
    {
        var treeTag = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, treeId);
        var tenantTag = LatticeTenantLabel.ForTree(treeId);

        // Reachability layer (issue #3075), above every exit of this method and
        // therefore above both wal.gc.passes and the wal.gc.interval record at
        // the tail. This is the arm that licenses reading a flat interval or
        // passes series as measured rather than as never-executed: without it,
        // a pass that returned early here and a pass that ran and found nothing
        // are the same absence. It must stay above PrimeRetentionSeries, whose
        // own latch makes it silent from the second collection onward.
        LatticeMetrics.WalGcTreeReach.Add(1, treeTag, LatticeMetrics.ReachTreeCollected, tenantTag);

        WalGcSchedulerPhaseCensus.Enter(WalGcSchedulerPhase.CollectingPriming, treeId, _time);

        // Zero-prime the WAL-retention series a reader has to interpret an
        // absence on. A Counter publishes no series until its first Add, so a
        // tree that has never shed a pin report, never held a snapshot pin, and
        // never reclaimed is silent on all three - a shape indistinguishable
        // from a dead subsystem or a broken instrument (issues #2694, #2774).
        // Priming here, once per tree, turns that silence into an exported
        // zero, which is a measurement. The WAL GC scheduler is the right
        // primer because it enumerates exactly the trees whose retention is
        // being collected, which is the population the question is asked about.
        // Adding zero cannot perturb any of the values.
        //
        // The call site is load-bearing and must stay the first statement of
        // the pass: above the snapshot reconcile, above the try, and above
        // every early return. That is what makes "no series at all for a tree"
        // mean precisely "the scheduler never evaluated this tree", rather than
        // leaving it ambiguous with "evaluated and returned early".
        PrimeRetentionSeries(treeId, treeTag, tenantTag);

        // Before anything below parses a consumer id or addresses a WAL
        // partition (issue #4238).
        await RefreshPinnedWalPartitionsAsync(treeId).ConfigureAwait(false);

        // Re-derive the tree's live snapshot-pin set from the cursor registry.
        // The gauge's membership is asserted at the two sites that mutate a
        // registry entry, but an assertion can be lost - an activation torn
        // between the unregister and the mark, a registry shared across silos,
        // a future consumer that releases a snapshot pin without going through
        // the cursor grain. Re-deriving here makes the series self-healing: the
        // registry is the authority on which pins actually hold the trim floor
        // down, and this is the pass that evaluates that floor. Best-effort, and
        // deliberately outside the try below: a metering read must not be able
        // to mark a GC pass failed.
        if (snapshotPins is not null)
        {
            WalGcSchedulerPhaseCensus.Enter(WalGcSchedulerPhase.CollectingReconciling, treeId, _time);
            try
            {
                await Bounded(snapshotPins.ReconcileAsync(treeId, stoppingToken), TreeCollectBudget, stoppingToken)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return currentInterval;
            }
            catch (Exception ex)
            {
                logger.LogDebug(
                    ex,
                    "Snapshot pin census reconcile failed for tree {Tree}; the gauge keeps its last derived value.",
                    treeId);
            }
        }

        TimeSpan next;

        // The bounded await's own start, and whether it returned. Both are kept
        // outside the try because this try also contains unbounded awaits - the
        // heal path among them. Attributing on elapsed alone here would let a
        // TimeoutException raised long after a slow-but-successful collect be
        // charged to a budget it never touched, so the completion is recorded
        // and the attribution consults it before it consults the clock.
        var collectStartedAt = _time.GetUtcNow();
        var collectReturned = false;

        try
        {
            WalGcSchedulerPhaseCensus.Enter(WalGcSchedulerPhase.CollectingGcRun, treeId, _time);
            var report = await Bounded(RunGcAsync(treeId, shedding, stoppingToken), TreeCollectBudget, stoppingToken)
                .ConfigureAwait(false);
            collectReturned = true;

            // EntriesTrimmed is the count the pass found eligible under the GC's
            // own predicate, so a positive value is a direct observation of
            // backlog above the trim floor. Reading it here neither widens nor
            // narrows that predicate.
            var reclaimed = report.EntriesTrimmed > 0;

            // A pass that reclaimed nothing did so for one of several distinct
            // reasons, and until now all but one were labelled "idle". The tree
            // may have been quiet - nothing above the trim floor, which is the
            // healthy steady state - or the cursor branch may have been disabled
            // outright by an unusable durable materialiser pin, in which case the
            // tree cannot reclaim at all and every byte it retains is permanently
            // unreleasable (issue #2702), or no consumer may have reported a
            // cursor at all, in which case the pass evaluated nothing and says
            // nothing about the tree's backlog (issue #2850).
            //
            // The floor state is what separates those, and it is the only thing
            // that can. Growth, absence of growth, byte count and growth stopping
            // are all unusable for telling the blocked case from the quiet one,
            // because a tree only grows while it is being written to and a
            // blocked tree is flat the rest of the time -
            // repo-context-vector-payload has zero lifetime trimming and measured
            // flat for 5.5 minutes of an 8-minute window, so every size-based
            // reading of it resolves to the benign arm. This predicate reads the
            // measured classification instead, and needs no size reading at all.
            var blocked = !reclaimed
                && report.CursorFloorState == WalGcCursorFloorState.BlockedByUnusablePin;

            // The third reason a pass reclaims nothing, and the one the floor
            // state cannot express (issue #3119). A tree over its configured
            // WalMaxRetainedBytes reports Available - it evaluated a usable
            // cursor floor - and trims nothing, which is byte for byte the
            // reading a quiet tree produces. The byte verdict is the only thing
            // that separates them, and it is already on the report, decided
            // against the post-trim footprint.
            //
            // This is a statement about the tree, not about the pass, so it is
            // deliberately not guarded on `!reclaimed`: both consumers below
            // already resolve `reclaimed` first, so such a guard would be
            // unreachable, and an unreachable guard is one no test can hold to
            // account. ClassifyPass owns the precedence and is tested for it.
            //
            // False whenever the policy is disabled or the provider supports no
            // byte accounting, so a deployment that configured no ceiling is
            // untouched by everything this flag drives.
            var overCeiling = report.BytePressureOverThreshold;

            // The backlog evidence that needs no configuration (issue #3213).
            // `overCeiling` above is the same statement measured through the
            // byte policy, and it is false outright on every deployment that set
            // no WalMaxRetainedBytes - which has no default - so on a stock silo
            // the three floor conditions were permanently false on a stranded
            // tree and it relaxed to the terminal interval for the life of the
            // process, with no corrective signal anywhere.
            //
            // This one is decided by the trim scan itself: it stops at the first
            // entry it may not trim, so a stop on anything but "exhausted the
            // log" or "the log was empty" means the shard still holds that entry
            // and everything above it. Guarded on `!reclaimed` because a pass
            // that trimmed something is already held at the floor by the first
            // disjunct and because a healthy scan legitimately stops on the
            // offset floor after reclaiming everything that floor entitles it
            // to - it is a stop reason of a working tree as well as a stranded
            // one, and only the pair (trimmed nothing, stopped on retention)
            // isolates the stranding.
            var stranded = !reclaimed && report.RetainedBacklog;

            // A pass that skipped every partition because their storage target
            // sheds (epic #6907, item #6912) had partitions; it was refused them,
            // so it is not labelled no_partitions.
            var skippedPartitions = shedding?.SkippedAnyPartition == true;
            var noPartitions = report.ShardsScanned == 0 && !skippedPartitions;

            RecordPass(
                1,
                ClassifyPass(reclaimed, overCeiling, stranded, report.CursorFloorState, noPartitions),
                treeTag,
                tenantTag);

            // Backlog metering. Byte accounting is a provider capability, so this
            // is an explicit two-branch decision rather than a silent skip; see
            // PublishBacklogBytes for the contract a consumer relies on.
            PublishBacklogBytes(report.RetainedBytesAfter, report.ByteCeiling, treeTag, tenantTag);

            // The configuration verdict, recorded beside the backlog metering
            // and deliberately NOT folded into the pass-outcome arm above
            // (issue #3242). Those arms partition invocations, and this
            // condition is not a pass outcome: it co-occurs with `reclaimed`,
            // `over_ceiling` and `stranded` alike, so an arm would have had to
            // take invocations away from whichever arm names them today - an
            // operator alerting on `stranded` would have watched it fall silent
            // at the moment the condition worsened. It would also have been
            // unreachable exactly where it matters most, because ClassifyPass
            // consults `overCeiling` and `stranded` only when the cursor floor
            // is Available, so a blocked tree would never have reached it.
            //
            // Recorded once per pass rather than once per breach episode so the
            // rate is readable against wal.gc.passes: a tree whose every pass
            // agrees is stating a standing property of its configuration, which
            // is what this condition is.
            if (report.CeilingUnsatisfiable)
            {
                LatticeMetrics.WalGcCeilingUnsatisfiable.Add(1, treeTag, tenantTag);
            }

            // The terminal-breach verdict (issue #3149): over the ceiling with a
            // usable floor, reclaiming nothing, for TerminalBreachPasses passes
            // running. Every existing arm reads that as a transient
            // (`over_ceiling` backs off and retries); this is what says the
            // retries have stopped helping. A blocked floor is excluded because
            // `blocked` already names that tree and its remedy.
            RecordTerminalBreach(
                treeId,
                overCeiling && !reclaimed && report.CursorFloorState == WalGcCursorFloorState.Available,
                treeTag,
                tenantTag);

            // Self-healing remedy for the blocked condition, not just a label
            // for it (issue #2710 Limitation 2). A blocked tree stays blocked
            // until the offending leaf activates and replays, and nothing on
            // the leaf can drive that: the floor skips every consumer present
            // in the live cursor registry before it evaluates the pin, so a
            // blocking consumer is by construction one whose leaf is NOT
            // activated. There is no activation for a leaf-local trigger to run
            // in, which is why the retention path has to be the one to act.
            // End (and drive) the blocked episode on the floor state, not on the
            // pass outcome. `blocked` above folds in `reclaimed`, and the TTL
            // branch of the trim predicate is independent of the cursor branch -
            // a tree whose floor is blocked still trims entries older than a
            // configured WalRetention. One such pass made `blocked` false, which
            // erased the attempt budget and the abandoned flag while the floor
            // was still blocked, and credited a heal to a tree that had never
            // unblocked (issue #2772). Reading the floor state directly says
            // what the block is doing rather than what the pass happened to
            // reclaim, so an incidental age-based trim neither resets the budget
            // nor suspends the remedy.
            //
            // `blocked` still drives the cadence floor, and the pass outcome
            // label is derived from the same floor state through
            // ClassifyPass; only the episode reads the state directly.
            var floorBlocked = report.CursorFloorState == WalGcCursorFloorState.BlockedByUnusablePin;

            // Every remedy below heals a floor by touching leaves - reactivating
            // them, driving their checkpoints, sweeping their pins. On a deleted
            // physical tree that is work for a tree nobody can read, and it is
            // what kept an undone resize's destination replaying and leaking WAL
            // for the whole soft-delete window (issue #3930). So a tree that is
            // about to reach one of them is asked first whether it is still live.
            // The probe is taken only on those passes, never on a healthy tree's.
            var retention = floorBlocked || overCeiling || stranded || _repairableFloorHolders.ContainsKey(treeId)
                ? await ProbePhysicalRetentionAsync(treeId, stoppingToken).ConfigureAwait(false)
                : PhysicalTreeRetention.Live;
            if (retention == PhysicalTreeRetention.Live)
            {
                _deletedTreeHolds.Remove(treeId);
            }

            if (retention != PhysicalTreeRetention.Live)
            {
                WalGcSchedulerPhaseCensus.Enter(WalGcSchedulerPhase.CollectingHealing, treeId, _time);
                await HoldDeletedTreeAsync(treeId, retention, floorBlocked, stoppingToken).ConfigureAwait(false);
            }
            else if (floorBlocked)
            {
                // Issue #4227. This arm never runs the floor-holder classifier,
                // so a tree blocked on every pass reached no admission verdict
                // and used to publish nothing on that instrument at all. Charged
                // once per pass here, above the consumer-naming guard, so the
                // pre-classifier exit is visible as itself rather than as an
                // absence a reader would take for an unregistered tree.
                RecordFloorHolderAdmission(LatticeMetrics.FloorHolderAdmissionUnreached, treeTag, tenantTag, 1);

                // Blocked but naming no consumer keeps the episode rather than
                // ending it. The GC always names the blocker it short-circuited
                // on, so this is unreachable from a real report; if it were
                // reached, a report still saying the floor is blocked is not
                // evidence that the block cleared.
                if (report.BlockingConsumerId is { Length: > 0 } blockingConsumerId)
                {
                    // Prefer the bounded set the floor now carries, and fall
                    // back to the single id when a report was built without one
                    // (issue #2768). The fallback is not dead code: the report
                    // is a public record whose BlockingConsumerIds is optional,
                    // so a caller-constructed report can still name exactly one.
                    var blockingConsumerIds = report.BlockingConsumerIds is { Count: > 0 } reported
                        ? reported
                        : [blockingConsumerId];

                    WalGcSchedulerPhaseCensus.Enter(WalGcSchedulerPhase.CollectingHealing, treeId, _time);

                    // A genuinely blocked tree names its own blockers, which is
                    // a strictly better answer than the sampled floor-holder
                    // set below, so the repairable cache cannot outlive the
                    // transition into this arm (issue #3164).
                    _repairableFloorHolders.Remove(treeId);

                    await ObserveAndHealBlockedTreeAsync(
                        treeId, blockingConsumerIds, treeTag, tenantTag, stoppingToken, shedding: shedding).ConfigureAwait(false);
                }
            }
            else
            {
                WalGcSchedulerPhaseCensus.Enter(WalGcSchedulerPhase.CollectingHealing, treeId, _time);

                // Credit the heal here, on the floor-state transition, and not
                // at the retirement below (issue #3175). Reaching this arm is
                // the whole of the claim the counter makes: the cursor floor is
                // usable, so every consumer the sweep touched during the episode
                // has in fact stopped blocking. Nothing else is needed to make
                // that sound, and requiring anything else makes it unreachable.
                //
                // It used to be credited only inside ClearBlockedObservation at
                // the foot of this arm, which runs only when the byte-ceiling
                // sampler holds no repairable floor holder for the tree. That is
                // a different axis entirely - it arrived with the dormant
                // floor-holder repair (issues #3154 / #3158) and was retrofitted
                // through this same observation map, silently taking the blocked
                // episode's lifecycle hostage. The two conditions were AND-ed,
                // and the second one fails exactly when a tree is over its byte
                // ceiling with repairable holders, which is the definition of a
                // tree with a WAL retention problem. So the instrument went
                // silent precisely on the population it exists to measure: on a
                // live estate one tree read healed=0 against a real episode
                // while its sibling, which drops under ceiling and empties the
                // holder set, credited heals normally with the same code. A
                // zero that is produced by construction is worse than no
                // instrument, because it was read as evidence of non-convergence
                // and sent an epic after a throughput defect it does not measure.
                //
                // The observation itself is deliberately NOT retired here. The
                // repairable-holder drive below uses its budgets as its rate
                // limiter, so dropping it at this point would let that drive
                // re-touch every pass with no cooldown. Crediting without
                // retiring keeps every rate-limiting guarantee intact, and
                // HealCredited keeps the retirement below idempotent so a
                // consumer is still credited at most once per episode - the
                // inflation CreditHealedConsumers documents as the reason the
                // credit was deferred to the end of the episode in the first
                // place cannot return through this door.
                if (_blockedConsumers.TryGetValue(treeId, out var clearedObservation))
                {
                    CreditHealedConsumers(clearedObservation, treeTag, tenantTag);
                }

                // Reach the orphan sweep from the breach as well as from the
                // block (issue #3154). Everything above is keyed to
                // BlockedByUnusablePin, which is a statement about why the
                // *consumer cursor* floor cannot move. A tree can equally be
                // stranded by the durable materialiser offset floor, which
                // ComputeMaterialiserOffsetFloorAsync takes as a minimum over
                // the leaves that REPORTED an offset rather than over the
                // leaves that OWE entries - so one stale pin holds the frontier
                // indefinitely while CursorFloorState stays Available and the
                // pass classifies over_ceiling. That tree names no blocking
                // consumer, so it took this branch and received no remedy at
                // all: the sweep and the per-consumer retirement were both
                // gated on the cause, and it does not have that cause.
                //
                // This is the third application of the lesson recorded below -
                // the predicate encodes a cause while a breach is a condition -
                // and it is the one that reaches the remedy rather than the
                // cadence. Without it the comment below is right for the wrong
                // reason: pass frequency was the only lever left only because
                // this one was unreachable, and a stale pin is not an operator's
                // ceiling being unreachable, it is a reclaimable backlog that
                // presents identically.
                //
                // Only the sweep is applicable, and it is applicable whole. The
                // rest of the heal path is driven by the floor's blocking
                // report - episode budgets, ClassifyBlockingPinsAsync, and the
                // reactivation machinery all iterate consumer ids this tree has
                // none of - whereas the sweep deliberately bypasses that report
                // and reads the pin store directly, so it needs nothing this
                // arm cannot supply. It is also already safe to call from a
                // second site: it no-ops without a leaf state provider, shares
                // the per-tree OrphanSweepInterval rate limiter with the blocked
                // arm so the two cannot double-sweep, and is fail-closed, so a
                // pin that might still be live is never retired and no trim is
                // ever authorised over an unreplayed prefix.
                //
                // classifyFloorHolders closes the second half of the same
                // reachability gap (issue #3158). The paragraph above is right
                // that ClassifyBlockingPinsAsync cannot be hoisted here - it
                // iterates a report this tree does not produce - but that was
                // read for years as "this tree cannot be classified", which does
                // not follow. The sweep enumerates the true pin population, and
                // ReadBlockingPinStateAsync depends on nothing from the report,
                // so the classification is derivable from what this arm already
                // holds. Without it blocking_pin_state was reachable only from
                // the blocked branch, leaving the byte-ceiling tree - the one
                // tree whose WAL demonstrably will not shrink - as the single
                // tree the diagnostic could not describe. It is bounded to
                // MaxFloorHolderClassificationsPerSweep reads and passed only
                // here, so the blocked arm's once-per-consumer-per-episode
                // classification is untouched.
                //
                // `stranded` is OR-ed in because the gate above it was the last
                // place the remedy was still keyed to configuration rather than
                // to evidence (issue #3229), and it is the root cause of #3094.
                // Two distinct harms, both measured on the deployed container:
                //
                //  - On a stock silo `overCeiling` is false for the life of the
                //    process, because it is decided by WalMaxRetainedBytes and
                //    that option HAS NO DEFAULT - the same fact the comment on
                //    `stranded` above states in terms. So the sweep never ran
                //    with classifyFloorHolders, _repairableFloorHolders was
                //    never populated, and the drive below never touched
                //    anything. Twelve of nineteen trees read
                //    blocked_leaf_reactivations_total{outcome="attempted"} = 0
                //    and floor_holder_classification{classified} = 0, one of
                //    them holding 453 MB. That zero is a reading rather than an
                //    absence because the same instrument, in the same process,
                //    reads non-zero on the one tree that did have a ceiling
                //    configured - so the series is being written and these trees
                //    are being counted at zero, not failing to report.
                //    Counted the other way round, by the disjunct rather than by
                //    the outcome, FIFTEEN of nineteen trees sit in the
                //    stranded > 0, over_ceiling = 0 cell. That is the population
                //    this gate newly admits, and it is most of the estate rather
                //    than an edge case.
                //
                //  - On a configured silo the else arm below deleted the
                //    candidate set the instant the tree fell under its ceiling,
                //    which is the instant the repair SUCCEEDED. That made the
                //    remedy a hysteresis oscillator that switches itself off as
                //    soon as it starts working: reclaim and ratio-triggered
                //    compaction advanced together while over ceiling and both
                //    froze for 25+ minutes at the sample the tree dropped under
                //    it, while the WAL regrew at 4.29 MB/min. So the drain phase
                //    is not evidence the tree is healthy - it is the cause of
                //    the remedy being withdrawn, and the peak it regrows to is
                //    higher than the one it started from.
                //
                // `stranded` is the right second disjunct rather than a new
                // signal invented here. It is #3213's configuration-free backlog
                // evidence, decided by the trim scan itself; it is already
                // trusted to name this population through ClassifyPass and to
                // hold its cadence through StrandedRelaxCeiling; and it was
                // simply never carried the one further step to the remedy. On
                // the tree above it reads 254 -> 368 and climbing across the
                // very window in which over_ceiling is frozen at 39, so the
                // disjunct being added here was already true, already measured,
                // and already being ignored on exactly the tree that needs it.
                //
                // Nothing downstream of this gate consults byte accounting, so a
                // stranded tree with no ByteCeiling reaches it intact:
                // SweepOrphanedMaterialiserPinsAsync reads the pin store and the
                // pin offsets, ClassifyFloorHolderPinsAsync reads durable leaf
                // state, and ObserveAndHealBlockedTreeAsync iterates consumer
                // ids. The report's byte fields are read at exactly two sites in
                // this file - `overCeiling` above and PublishBacklogBytes, which
                // is already explicitly two-branch about an absent sample.
                if (overCeiling || stranded)
                {
                    var swept = await SweepOrphanedMaterialiserPinsAsync(
                        treeId, treeTag, tenantTag, stoppingToken, classifyFloorHolders: true)
                        .ConfigureAwait(false);

                    // Three-valued by design (issue #3164). null means no
                    // classification ran on this pass - the sweep is rate
                    // limited to OrphanSweepInterval while a pressured tree
                    // passes at the cadence floor, so this is the common case -
                    // and it must leave the previous verdict standing. An empty
                    // list is a measured "nothing repairable holds this floor"
                    // and retires it.
                    if (swept is not null)
                    {
                        if (swept.Value.ConsumerIds.Count == 0)
                        {
                            _repairableFloorHolders.Remove(treeId);
                        }
                        else
                        {
                            _repairableFloorHolders[treeId] = swept.Value;
                        }
                    }
                }
                else if (!report.RetainedBacklog)
                {
                    // Neither breaching nor holding a backlog, which is the
                    // genuinely healthy case and nothing else: the trim scan
                    // ran, reclaimed what it was entitled to, and met no WAL it
                    // had to retain. The condition that licensed the sample is
                    // gone and will not be refreshed, so drop it rather than
                    // drive an ever-staler set.
                    //
                    // This arm is deliberately kept. The fix above is not "never
                    // forget candidates" - a tree that has stopped holding a
                    // backlog must still retire its sample, or the drive would
                    // spend touches on a healthy tree forever off a classification
                    // no sweep will ever replace.
                    //
                    // Keyed on RetainedBacklog rather than on `stranded`
                    // (issue #3609). `stranded` folds in `!reclaimed`, which is
                    // right for what it admits to the sweep above and wrong as a
                    // retirement predicate: trimming something does not imply
                    // retaining nothing behind a pinned floor. On a partitioned
                    // WAL one partition trims a little while another stays pinned
                    // by the very holders this sample names, so the pass reclaims
                    // AND retains. Retiring there also retired the blocked
                    // observation below, and with it every consumer's
                    // FirstObserved, so each re-sample restarted the
                    // ReactivationMinBlockAge clock. Progress caused the wipe:
                    // every lift let some partition trim, the episode ended, and
                    // the holders never aged into eligibility. A pass that
                    // reclaims while still retaining falls through this chain
                    // and keeps both the sample and the budgets; it does not
                    // refresh the sample, which remains the sweep's job.
                    _repairableFloorHolders.Remove(treeId);
                }

                // The gate this issue exists to widen. A floor that reports
                // Available but is pinned at the oldest entry by a dormant
                // repairable pin is indistinguishable, to WalGcCursorFloorState,
                // from a healthy floor - the enum has no member for it, and
                // adding one would change the cadence policy for every tree that
                // entered it. So the signal is carried here instead, beside the
                // state rather than inside it, and OR-ed into the same remedy.
                //
                // Why the remedy applies unchanged: TryRepairZeroCoverageAsync
                // already repairs exactly this state, and already works - it is
                // measured healing the floor-blocked sibling tree in the same
                // process. It has simply never been able to reach this
                // population, because it runs from the leaf's activation and
                // post-persist hooks and so only ever sees leaves that have a
                // LIVE activation, while a durable pin can only hold the floor
                // when ApplyDurableMaterialiserFloorAsync consults it - which it
                // does only for a consumer MISSING from the live registry, i.e.
                // a DORMANT leaf. The two populations are disjoint by
                // construction, so the remedy and its target could never meet.
                // Touching the leaf from here is what makes them meet.
                //
                // No bound is added at this site, deliberately. The set is a
                // subset of the classification sample, already capped where the
                // candidates are selected - by the sample width, and since issue
                // #3310 by an explicit offset-admission budget scaled from the
                // same pin population - and the touches it licenses are already
                // capped by the reactivation touch budget inside the remedy.
                // Every bound exists at exactly one point, and the issue #3310
                // one sits at the point it bounds. A further bound here would be
                // the redundant compensating guard this file argues against
                // elsewhere: it would mask a regression in any of the others
                // and leave them all untestable by perturbation.
                if (_repairableFloorHolders.TryGetValue(treeId, out var repairableHolders))
                {
                    _floorHolderRepairLogger.LogInformation(
                        "WAL GC is driving {Count} dormant floor-holding pins on tree {Tree} through the reactivation remedy. Its cursor floor reports usable, so no blocking report names these consumers. Two populations qualify. A sampled holder whose own pin frontier is at or below the blocking sentinel - which the floor skipped because its consumer is present in the live registry - is classified checkpointed_uncovered, and a proven durable checkpoint over an unusable pin is a coverage hole whose repair can only run inside an activation the dormant leaf does not have. A sampled holder whose frontier is usable is classified checkpointed_coverage_unknown and asserts no coverage hole; it is driven when its durable checkpoint offset sits on its partition's offset floor, and since issue #3310 also when it sits above that floor provided a holder AT the same partition's floor was admitted on the same sweep, because a scanned-through checkpoint advances only during replay and so freezes when the leaf deactivates, and that advance likewise needs an activation the dormant leaf does not have (issues #3168, #3178). A pin above a floor that WAS admitted becomes the floor once that partition level drains, so driving it is prefetch rather than the waste issue #3168 measured; a pin above a floor that was NOT admitted is still not driven, because that partition floor can never drain.",
                        repairableHolders.ConsumerIds.Count,
                        treeId);

                    await ObserveAndHealBlockedTreeAsync(
                        treeId,
                        repairableHolders.ConsumerIds,
                        treeTag,
                        tenantTag,
                        stoppingToken,
                        preClassified: true,
                        requireOffsetAdvance: repairableHolders.RequireOffsetAdvance,
                        floorUsable: true,
                        shedding: shedding)
                        .ConfigureAwait(false);
                }
                else
                {
                    ClearBlockedObservation(treeId, treeTag, tenantTag);
                }
            }

            // Hold a blocked tree at the floor instead of relaxing it. The same
            // boolean used to drive both the label and the backoff, so a starved
            // tree was backed off exactly like a quiet one and drifted toward the
            // ceiling - fewest passes precisely when it needed the most. The
            // backoff was therefore self-reinforcing: being unable to reclaim was
            // itself the evidence used to decide to look less often.
            //
            // This matters beyond presentation because a repair is only half the
            // story. Whatever unblocks the pin, the stranded bytes do not come
            // back until a GC pass runs and trims them, so this interval is the
            // time-to-reclaim even when it is not the time-to-unblock. At stock
            // defaults that is 30s here against up to 1h before, and against the
            // ~2h ceiling a tuned deployment can reach.
            //
            // The floor introduces no new load level: a reclaiming tree already
            // runs at minInterval indefinitely, so this is a cadence the system
            // sustains by construction. It is self-limiting - a healed tree stops
            // being blocked and either reclaims (floor, legitimately) or goes
            // idle (relaxes as before) - and genuinely quiet trees are untouched.
            // The residual is deliberate: a tree blocked and unable to heal polls
            // at the floor indefinitely. That is the alarm state, and its cost is
            // bounded by the floor while the damage it signals is not.
            //
            // The same reasoning reaches the byte ceiling through a third arm
            // (issue #3119), and it had to be applied a second time because the
            // predicate above encodes a *cause* while a breach is a *condition*.
            // A tree over its WalMaxRetainedBytes that reclaims nothing reports
            // Available, classifies as idle under the old rule, and relaxes - so
            // the byte-pressure policy was starved of passes on precisely the
            // trees it exists to bound. The ceiling was observable, breaching,
            // and inert.
            //
            // When the safe trim frontier is pinned, pass frequency is the only
            // lever the policy has left, because the GC must never trim past that
            // frontier to honour a ceiling. Relaxing removed the one remaining
            // lever at the one moment it mattered.
            //
            // This arm is deliberately independent of the floor state rather than
            // folded into `blocked`. A breaching tree whose consumers never
            // reported a cursor is NoCursorReported, not BlockedByUnusablePin,
            // and it relaxed for the same reason; conditioning the floor on a
            // cause would have fixed one of those and left the other.
            //
            // Cost. The byte probe is two samples per pass per partition when the
            // policy is armed, so holding a breaching tree at the floor raises
            // probe load on the tree that is already unhealthy. That is the
            // intended trade and it is bounded on both sides. It introduces no
            // new load level, exactly as the blocked arm does not: a reclaiming
            // tree already runs at minInterval indefinitely and pays the same two
            // samples, so this is a cadence the system sustains by construction,
            // and the probe is O(1) for the provider that supports physical
            // accounting. It is also self-limiting in the way that matters: a
            // tree that drops back under its ceiling stops being over-threshold
            // and relaxes as before, and the flag is false outright wherever no
            // ceiling is configured, which is every deployment that did not ask
            // for this enforcement. What is left is a tree that is over its
            // ceiling and cannot reclaim, polling at the floor for as long as
            // that holds - the same deliberate residual as above, and the cost of
            // an operator's ceiling being unreachable rather than of this rule.
            //
            // The fourth arm is a *ceiling on the ladder* rather than a fourth
            // way of reaching the floor (issue #3213), and the difference is the
            // whole design. A tree that trimmed nothing and left WAL behind is
            // stranded in exactly the sense the blocked arm names, but the cause
            // is not one the scheduler can act on and the population is not one
            // it can afford to poll: `stranded` fires on any retention stop,
            // which on a large estate is many more trees than `blocked` or
            // `over_ceiling` ever are. Pinning all of them to minInterval would
            // reintroduce the poll storm the adaptive cadence exists to prevent
            // (issue #1030) - so this arm keeps the geometric backoff and only
            // denies it its terminal interval.
            //
            // That is the property the defect needed. The backoff itself was
            // never wrong; what was wrong was that its *terminus* is
            // WalGcInterval, a value chosen for a tree with nothing to do, being
            // applied to a tree with a growing backlog. At stock defaults a
            // stranded tree went to one-hour sweeps; it now tops out an order of
            // magnitude below that, so time-to-reclaim after whatever unblocks it
            // is bounded by minutes rather than by the quiet-tree interval.
            //
            // The clamp bites immediately rather than on the next rung: Relax
            // returns its ceiling for any current interval at or above half of
            // it, so a tree that relaxed while quiet and then strands is pulled
            // straight down to the capped ceiling on the very first stranded
            // pass instead of waiting out the interval it had already earned.
            //
            // Genuinely quiet trees are untouched: a scan that exhausted the log
            // or found it empty sets no backlog, so the `empty` case keeps
            // relaxing to the configured ceiling exactly as before.
            //
            // A pass that skipped partitions because their storage target sheds
            // (epic #6907, item #6912) keeps its interval rather than relaxing:
            // it learned nothing about those partitions, and relaxing on an
            // absence of information is the inversion issue #3064 removed. Their
            // skipped work runs on the tree's next pass, as an overdue one once
            // the deferral reaches EstateLoadSheddingMaxDeferral.
            next = reclaimed || blocked || overCeiling
                ? minInterval
                : skippedPartitions
                    ? currentInterval
                    : Relax(
                        currentInterval,
                        minInterval,
                        stranded ? StrandedRelaxCeiling(minInterval, interval) : interval);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Host shutdown, not a tree fault: leave the cadence where it was
            // and do not record a failed pass.
            return currentInterval;
        }
        catch (TimeoutException)
        {
            // A budget-shaped failure, though not necessarily this bound - see
            // AttributeTimeout. Treated exactly as a throwing tree already is -
            // a failed pass, a relaxed cadence, and siblings untouched -
            // because the remedy is the same; what changes is that a tree which
            // hangs now gets that treatment instead of stalling the silo.
            //
            // Logged at warning rather than debug: unlike a throwing tree, this
            // one produced no exception of its own to explain it, so this line
            // is the only account of why the tree was abandoned.
            //
            // Three attributions are reachable here, not two, and the collect
            // having already returned is decisive on its own, so it is consulted
            // before the clock is.
            //
            // That third case is rare rather than routine, and worth naming
            // exactly so nobody reads it as the common path: the heal path
            // catches its own TimeoutException (see TryReactivateBlockedLeafAsync)
            // and so cannot normally reach this catch at all. What can is a
            // pin-state read during shutdown, whose catch filter excludes a
            // cancelled stopping token by design and therefore lets the
            // exception propagate after the collect has returned.
            //
            // The flag earns its keep whether or not that path is ever taken.
            // Without it, "elapsed at or beyond the budget means this bound
            // fired" would be sound only because of a catch a thousand lines
            // away that nothing marks as load-bearing - so removing that catch,
            // or adding one unbounded await here, would silently corrupt an
            // attribution far from the edit. The flag makes the inference
            // local, and therefore stable under edits elsewhere.
            RecordPass(1, LatticeMetrics.OutcomeFailed, treeTag, tenantTag);
            var elapsed = _time.GetUtcNow() - collectStartedAt;
            logger.LogWarning(
                "WAL GC pass for tree {Tree} was abandoned after {Elapsed} against a {Budget} budget, attributed to "
                + "{TimeoutSource}; will retry on the next tick. An elapsed short of the budget means the "
                + "TimeoutException came from inside the operation - an Orleans response timeout, 30s by default - "
                + "and not from this bound; an attribution naming the code after the bounded await means the collect "
                + "itself returned and the timeout came from the unbounded heal path that follows it.",
                treeId,
                elapsed,
                TreeCollectBudget,
                collectReturned
                    ? TimeoutSourceAfterBoundedAwait
                    : AttributeTimeout(elapsed, TreeCollectBudget));

            next = Relax(currentInterval, minInterval, interval);
        }
        catch (Exception ex)
        {
            RecordPass(1, LatticeMetrics.OutcomeFailed, treeTag, tenantTag);
            logger.LogDebug(
                ex,
                "WAL GC pass failed for tree {Tree}; will retry on the next tick.",
                    treeId);

            // A wedged tree relaxes on its own timeline rather than retrying at
            // the floor forever, and its siblings keep their own schedules.
            next = Relax(currentInterval, minInterval, interval);
        }

        LatticeMetrics.WalGcInterval.Record(next.TotalSeconds, treeTag, tenantTag);
        return next;
    }

    /// <summary>
    /// Publishes the post-pass retained-byte backlog for a tree, when the pass
    /// measured one, and otherwise publishes the positive "not measured" signal
    /// naming why.
    /// <para>
    /// Byte accounting is a capability of the configured
    /// <see cref="IWalStorageProvider"/>, and a pass samples it only when the
    /// byte-pressure policy (<see cref="LatticeOptions.WalMaxRetainedBytes"/>) or
    /// the durability hold (<see cref="LatticeOptions.WalDurabilityHoldCeilingBytes"/>,
    /// on by default) has a positive ceiling, so
    /// <see cref="LatticeWalGcReport.RetainedBytesAfter"/> is
    /// <see langword="null"/> when neither is set or the provider reports no
    /// byte size.
    /// </para>
    /// <para>
    /// That branch used to record nothing at all, leaving the absence knowable
    /// only by <i>inferring</i> it from <see cref="LatticeMetrics.WalGcBacklogBytes"/>
    /// having no series while <see cref="LatticeMetrics.WalGcPasses"/> did. An
    /// inference from silence is exactly the reasoning step that produced a
    /// wrong, retracted root-cause diagnosis on this repository (issue #2692),
    /// so the branch now states itself through
    /// <see cref="LatticeMetrics.WalGcBacklogBytesUnavailable"/>, tagged with the
    /// reason a reader would act on: <c>policy_disabled</c> when no
    /// byte-pressure ceiling is configured (<see cref="LatticeOptions.WalMaxRetainedBytes"/>)
    /// - which, because the default-on hold still samples, also covers a
    /// provider without byte accounting - or <c>provider_unsupported</c> when a
    /// byte-pressure ceiling <i>is</i> configured and the provider still
    /// reported no byte size (change provider).
    /// Reclaimed volume in that configuration remains observable in records
    /// through <see cref="LatticeMetrics.WalEntriesTrimmed"/> and the
    /// <see cref="LatticeMetrics.OutcomeReclaimed"/> pass outcome.
    /// </para>
    /// </summary>
    private static void PublishBacklogBytes(
        long? retainedBytesAfter,
        long? byteCeiling,
        in KeyValuePair<string, object?> treeTag,
        in KeyValuePair<string, object?> tenantTag)
    {
        if (retainedBytesAfter is not { } backlogBytes)
        {
            LatticeMetrics.WalGcBacklogBytesUnavailable.Add(
                1,
                treeTag,
                byteCeiling is null
                    ? LatticeMetrics.ReasonBytePolicyDisabled
                    : LatticeMetrics.ReasonByteProviderUnsupported,
                tenantTag);
            return;
        }

        LatticeMetrics.WalGcBacklogBytes.Record(backlogBytes, treeTag, tenantTag);
    }

    /// <summary>
    /// Advances or ends <paramref name="treeId"/>'s run of terminal-breach
    /// candidate passes, and advances
    /// <see cref="LatticeMetrics.WalGcTerminalBreach"/> by one once the run has
    /// reached <see cref="TerminalBreachPasses"/> (issue #3149).
    /// <para>
    /// Recorded once per breaching pass, not once per episode, so the rate is
    /// readable against <c>wal.gc.passes</c> exactly as
    /// <see cref="LatticeMetrics.WalGcCeilingUnsatisfiable"/> is. The run lives
    /// only in memory: a silo restart starts it again from zero, which delays
    /// the signal by at most one threshold's worth of passes and never
    /// fabricates it.
    /// </para>
    /// </summary>
    /// <param name="treeId">The tree the pass collected.</param>
    /// <param name="breaching">Whether this pass was over the ceiling, with an available floor, and reclaimed nothing.</param>
    /// <param name="treeTag">The pass's tree tag.</param>
    /// <param name="tenantTag">The pass's tenant tag.</param>
    private void RecordTerminalBreach(
        string treeId,
        bool breaching,
        in KeyValuePair<string, object?> treeTag,
        in KeyValuePair<string, object?> tenantTag)
    {
        if (!breaching)
        {
            _terminalBreachRuns.Remove(treeId);
            return;
        }

        _terminalBreachRuns.TryGetValue(treeId, out var run);
        if (run < TerminalBreachPasses)
        {
            run++;
            _terminalBreachRuns[treeId] = run;
        }

        if (run >= TerminalBreachPasses)
        {
            LatticeMetrics.WalGcTerminalBreach.Add(1, treeTag, tenantTag);
        }
    }

    /// <summary>
    /// Emits a one-time zero observation for each WAL-retention series that a
    /// reader must be able to distinguish "measured, never happened" from "not
    /// reporting" on, so the series exists before its first real event.
    /// Idempotent per tree: the primed set is consulted on every pass and the
    /// instruments are touched only on the first.
    /// </summary>
    private void PrimeRetentionSeries(
        string treeId,
        in KeyValuePair<string, object?> treeTag,
        in KeyValuePair<string, object?> tenantTag)
    {
        if (!_primedTrees.Add(treeId))
        {
            return;
        }

        LatticeMetrics.MaterialiserPinReportsShed.Add(0, treeTag, tenantTag);

        // The snapshot-pin series is an observable gauge derived from the
        // cursor registry (issue #2700), so it is primed by registering the
        // tree rather than by adding zero: the callback then emits an explicit
        // 0 for a tree holding no pin, instead of no series at all.
        snapshotPins?.Track(treeId);

        // Every outcome arm of the pass counter is primed, not just one (issue
        // #2774). Two distinct reasons converge on the same remedy.
        //
        // The blocked arm is primed so it survives a return to zero. A repair
        // that unblocks a tree makes the counter stop advancing, and an
        // unprimed counter that never fired on this silo exports nothing at
        // all - so "healthy, never blocked" and "not reporting" would be
        // identical at exactly the moment a reader needs to tell them apart,
        // which is when confirming a fix held.
        //
        // The remaining arms are primed so an absent arm cannot be read as a
        // verdict. The reclaimed arm is the acute case, because it backs an
        // acceptance criterion: unprimed, "reclamation never happened" and
        // "the instrument is unwired" are the same reading, so a system that
        // reclaimed perfectly is indistinguishable from one that never ran - a
        // success misread as a failure, which is the most expensive wrong
        // answer a predicate can give.
        //
        // There is a second, subtler property this replaces. The non-failed
        // arms are selected by a single classifier feeding one Add call, so
        // today the presence of any one of them proves the site executed
        // for this tree - which is why a scrape carrying only blocked and idle
        // was still readable as evidence. That inference is incidental to how
        // the expression happens to be written: splitting the classifier into
        // separate calls would destroy it silently, with no test failing.
        // Priming each arm makes the guarantee structural, so a reader no longer
        // has to know the shape of the emission to interpret an absence.
        //
        // Priming per tree also keeps a single re-stranded tree visible rather
        // than averaged away across the fleet.
        RecordPass(0, LatticeMetrics.OutcomeReclaimed, treeTag, tenantTag);
        RecordPass(0, LatticeMetrics.OutcomeIdle, treeTag, tenantTag);
        RecordPass(0, LatticeMetrics.OutcomeBlocked, treeTag, tenantTag);
        RecordPass(0, LatticeMetrics.OutcomeFailed, treeTag, tenantTag);

        // The two arms split out of the former catch-all are primed on exactly
        // the same terms (issue #2850). `no_consumer` needs it for the reason
        // above - unprimed, "no consumer has ever reported" would be
        // indistinguishable from "this silo is not reporting", which is the
        // ambiguity the arm was created to remove, so leaving it unprimed would
        // reproduce the defect one level down.
        //
        // `unclassified` needs it for a different reason, and needs it more.
        // No pass can reach that arm against today's enum, so it will never
        // emit on its own: unprimed it would have no series at all, and a
        // reader asking "did any pass land in a state this build cannot name?"
        // would get silence - the one answer that is equally consistent with
        // "no" and with "the classifier is not running here". Primed, the arm
        // reads a measured zero for as long as the partition stays total, which
        // is precisely the assertion it exists to make.
        RecordPass(0, LatticeMetrics.OutcomeNoConsumer, treeTag, tenantTag);
        RecordPass(0, LatticeMetrics.OutcomeNoPartitions, treeTag, tenantTag);
        RecordPass(0, LatticeMetrics.OutcomeUnclassified, treeTag, tenantTag);

        // The third arm split out of `idle` (issue #3119), primed on the same
        // terms and with one extra reason. A tree only reaches `over_ceiling`
        // while it is breaching, so on the healthy fleet the arm never fires -
        // and unprimed, "this tree has never breached its ceiling" and "no
        // ceiling is configured on this silo" and "the arm is not wired" would
        // be the same silence. The distinction matters because a breach that
        // clears makes the counter stop advancing, so an operator confirming a
        // remedy is reading for a series that stopped rather than one that was
        // never there.
        RecordPass(0, LatticeMetrics.OutcomeOverCeiling, treeTag, tenantTag);

        // The fourth arm split out of `idle` (issue #3213), and the one where an
        // unprimed series would be worst. `over_ceiling` at least implies a
        // configured ceiling, so a reader seeing no series can ask whether one is
        // set; `stranded` is reachable on every deployment, so silence there is
        // consistent with "no tree has ever been stranded", with "this silo is
        // not reporting", and with "the build predates the arm" at once - and the
        // first of those is the reading an operator most wants to be able to
        // trust, because it is the one the whole defect made unavailable.
        RecordPass(0, LatticeMetrics.OutcomeStranded, treeTag, tenantTag);

        // The ceiling-satisfiability verdict is primed here rather than at its
        // recording site, and for this instrument the priming carries more than
        // the usual argument (issue #3242). The condition is reported only for a
        // tree that has a ceiling configured AND whose provider accounts logical
        // bytes, so on the majority of deployments - which configure no ceiling -
        // it can never fire. Unprimed, "this tree's ceiling is satisfiable", "no
        // ceiling is configured here", "this provider cannot account bytes" and
        // "the build predates the instrument" would be one silence, and the first
        // of those is the reading an operator confirming a re-sized ceiling needs
        // to be able to trust. It is also the series that stops advancing when
        // the remedy lands, which is precisely the shape a Counter cannot express
        // without having been primed first.
        //
        // The tag set is the same (tree, tenant) pair the emission site in
        // CollectTreeAsync uses, deriving the tenant from the same tree id
        // through the same LatticeTenantLabel.ForTree. A prime whose tags differ
        // from the emitter's mints a second series the emitter can never join,
        // which leaves a permanent zero sitting beside the real value.
        LatticeMetrics.WalGcCeilingUnsatisfiable.Add(0, treeTag, tenantTag);

        // Zero-prime the terminal-breach counter (issue #3149) with the same
        // (tree, tenant) pair RecordTerminalBreach emits under, so a flat zero
        // is a measured "this tree is not stuck over its ceiling" rather than
        // the silence the condition used to sit behind.
        LatticeMetrics.WalGcTerminalBreach.Add(0, treeTag, tenantTag);

        // Zero-prime every blocked-leaf reactivation outcome (issue #2783).
        // Absence on this instrument has already been read as evidence twice on
        // this epic - once as "the sweep healed nothing" and once as "the sweep
        // never abandoned" - and neither reading was available, because a
        // Counter exports nothing at all until its first Add. An absent series
        // was equally consistent with the build not having landed.
        //
        // This is the reachability proof, and the site is what makes it one:
        // PrimeRetentionSeries is called at the top of CollectTreeAsync, above
        // every early return and before the collection itself, so a minted zero
        // says a GC pass ran and evaluated this tree. An absent series therefore
        // means the scheduler is not running here - a positive statement - and a
        // flat zero on 'abandoned' means measured-and-never-abandoned rather
        // than silence. 'rearmed' matters most of all: it is the series that
        // distinguishes a build carrying the re-arm from one that predates it,
        // which is precisely the question a reader will ask of a stranded tree.
        RecordBlockedLeafReactivation(LatticeMetrics.BlockedLeafReactivationAttempted, treeTag, tenantTag, 0);
        RecordBlockedLeafReactivation(LatticeMetrics.BlockedLeafReactivationHealed, treeTag, tenantTag, 0);
        RecordBlockedLeafReactivation(LatticeMetrics.BlockedLeafReactivationAbandoned, treeTag, tenantTag, 0);
        RecordBlockedLeafReactivation(LatticeMetrics.BlockedLeafReactivationRearmed, treeTag, tenantTag, 0);

        // Zero-prime the grain-side starvation-drive abandonment counter here,
        // beside 'attempted', rather than at the drive that records it (issue
        // #3065).
        //
        // This looks like the wrong file for it - the counter is emitted by
        // BPlusLeafGrain, not by the scheduler - and the reason it is here is
        // the whole value of the priming. Minted at the drive, the series would
        // exist only once a drive had been entered, so an absent series would be
        // equally consistent with "no drive has run on this silo" and with "this
        // build is not deployed". This epic has lost more time to that second
        // reading than to any other single cause: a zero-primed counter present
        // in source and absent from the running container made every downstream
        // reading uninterpretable, and there was no way to tell from the outside.
        //
        // Primed beside an instrument that is known to fire, absence becomes a
        // positive statement. 'attempted' > 0 with this series present and flat
        // reads as measured-and-never-abandoned; 'attempted' > 0 with this series
        // absent reads as this build not being deployed. The deployment proof is
        // free and it is the reason not to move this.
        //
        // Tagged with the raw registry tree id the scheduler is walking and
        // the tenant derived from that id. On an aliased tree the leaf records
        // this counter under its logical metric id, so this prime proves only
        // the scheduler-side raw-id series exists; it does not guarantee the
        // same series shape as a later leaf-side record.
        LatticeMetrics.WalReplayStarvationDriveAbandonments.Add(0, treeTag, tenantTag, LatticeMetrics.StarvationDriveAbandonedBudget);
        LatticeMetrics.WalReplayStarvationDriveAbandonments.Add(0, treeTag, tenantTag, LatticeMetrics.StarvationDriveAbandonedSliceReadDeadline);

        // The four above are lifecycle events and are named individually because
        // there is no enum to derive them from. The terminal outcomes are primed
        // by walking the enum instead of by listing them (issue #2938), which
        // makes the priming exhaustive by construction: a member added later is
        // primed without anyone remembering to, and if it has no arm the mapping
        // throws here on the first pass rather than reporting an uncounted
        // outcome as a measured zero. Listing them was how three of the four
        // came to be missing.
        foreach (var outcome in AllReactivationOutcomes)
        {
            RecordBlockedLeafReactivation(ReactivationOutcomeTag(outcome), treeTag, tenantTag, 0);
        }

        // Zero-prime the blocking-pin classifier at tree level (issue #3042).
        //
        // This instrument is tagged by partition, and a partition is only known
        // once a blocking consumer has been parsed - so the per-(tree,
        // partition) priming done at classification time cannot answer the
        // prior question a reader asks first: "is the classifier running here
        // at all?" On a tree that has never blocked there would be no series of
        // any shape, which is equally consistent with a silo that predates this
        // build. That is the exact ambiguity #3042 exists to remove, so leaving
        // it would reproduce the defect one level up from where it was fixed.
        //
        // The reserved PartitionNone value carries that reachability claim and
        // nothing else. It is minted here, at the top of CollectTreeAsync above
        // every early return, so a minted zero says a GC pass ran and evaluated
        // this tree; a real classification always carries its numeric
        // partition, so the two can never be confused in a query.
        PrimeBlockingPinStates(LatticeMetrics.PartitionNone, treeTag, tenantTag);

        // Zero-prime the floor-holder coverage denominator on the same footing
        // (issue #3158). This instrument exists precisely so that a zero on
        // blocking_pin_state can be told apart from a silence, so an absence
        // here would reintroduce one level up the ambiguity it was added to
        // remove: a reader could not distinguish "this silo does not classify
        // floor holders" from "it classified none this window". Minted at the
        // top of CollectTreeAsync above every early return, so the series exists
        // for a tree that never breaches its ceiling and never reaches the
        // sweep at all.
        RecordFloorHolderClassification(LatticeMetrics.FloorHolderClassified, treeTag, tenantTag, 0);
        RecordFloorHolderClassification(LatticeMetrics.FloorHolderUnclassified, treeTag, tenantTag, 0);

        // Issue #4227. The two floor-holder verdict instruments are primed on
        // the same footing, because both used to be minted only inside the
        // classifier - and a tree whose cursor floor reports blocked takes the
        // heal arm, which never runs it. Such a tree published no series on
        // either, byte-identical to a tree that was never registered: the
        // ambiguity issue #3258 was filed to end, one stage earlier. The
        // admission arms now exist for every evaluated tree, and 'unreached'
        // names the pre-classifier exit as itself. The offset split is per
        // partition, so it is primed at the reserved PartitionNone value
        // exactly as blocking_pin_state is above, carrying the reachability
        // claim and nothing else.
        PrimeFloorHolderAdmission(treeTag, tenantTag);
        PrimeNeverCheckpointedPinOffsets(LatticeMetrics.PartitionNone, treeTag, tenantTag);

        // Issue #2692 Half B. The drive verdicts are primed on the same footing
        // and for the same reason: 'drove_lifted' is the series a reader will
        // query to decide whether the sweep repairs anything, so its absence
        // must mean "the scheduler is not running here" and never "the build
        // predates the drive".
        //
        // Walked rather than listed, for the reason issue #2938 established one
        // commit earlier on the block above. This change originally named its
        // five arms individually, which is the same shape that left three of the
        // four terminal outcomes unprimed; adopting the walk here means a verdict
        // added to LeafStarvationDriveOutcome later is primed without anyone
        // remembering to, and one with no arm throws out of DriveOutcomeTag on
        // the first pass rather than reporting an uncounted verdict as a measured
        // zero. Priming the whole enum also keeps the set summable - 'attempted'
        // stays the cost series, and the verdicts partition what came of it.
        foreach (var outcome in AllStarvationDriveOutcomes)
        {
            RecordBlockedLeafReactivation(DriveOutcomeTag(outcome), treeTag, tenantTag, 0);
        }

        // Issue #4246. Every branch of the drive's orphan-pin removal decision,
        // primed on the same footing so a zero refusal is a measured one.
        for (var i = 0; i < DriveOrphanPinRetirementStatuses.Length; i++)
        {
            RecordDriveOrphanPinRetirement(DriveOrphanPinRetirementStatuses[i], treeTag, tenantTag, 0);
        }
    }

    /// <summary>
    /// The single site that writes <see cref="LatticeMetrics.WalGcPasses"/>.
    /// </summary>
    /// <remarks>
    /// Both the real pass emissions and the zero primes route through here, so
    /// a primed series and the emission it anticipates carry an identical tag
    /// set by construction rather than by inspection. Repeating the tag list at
    /// each call site makes a divergence expressible, and a prime whose tags
    /// differ from its emission is worse than no prime at all: it mints a
    /// second series that is permanently zero while the one a reader queries
    /// stays absent, so the absence the prime exists to remove survives behind
    /// a decoy that looks like the fix landed.
    /// </remarks>
    private static void RecordPass(
        long delta,
        in KeyValuePair<string, object?> outcome,
        in KeyValuePair<string, object?> treeTag,
        in KeyValuePair<string, object?> tenantTag)
        => LatticeMetrics.WalGcPasses.Add(delta, treeTag, outcome, tenantTag);

    /// <summary>
    /// Records one pass-level arm of the WAL GC reachability layer (issue
    /// #3075) under the reserved <see cref="LatticeMetrics.TreeNone"/> tree.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The sentinel is structurally required, not a convenience. Two of the
    /// exits this layer covers are the <c>catch</c> arms of the tree-registry
    /// enumeration itself: at those points obtaining the tree list is the
    /// operation that failed, so there is no tree id to label the measurement
    /// with and there never can be. The tenant is the reserved platform value
    /// for the same reason - a pass belongs to the silo, not to any tenant.
    /// </para>
    /// <para>
    /// Every arm advances by one. A zero-priming layer cannot answer the
    /// question this one exists for: <c>Add(0)</c> is idempotent on a counter's
    /// exported value, so primed-once and primed-continuously are
    /// byte-identical, and a primed series therefore proves only that the
    /// region was reached at least once - never that it was reached now.
    /// </para>
    /// </remarks>
    private static void RecordPassReach(in KeyValuePair<string, object?> stage)
        => LatticeMetrics.WalGcPassReach.Add(
            1,
            LatticeMetrics.TreeNoneTag,
            stage,
            LatticeTenantLabel.Platform);

    /// <summary>
    /// Maps the cursor-floor state of a pass that trimmed nothing onto the
    /// outcome arm that names <i>why</i> it trimmed nothing.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The classification this replaced was
    /// <c>blocked ? blocked : idle</c>, so <c>idle</c> was a catch-all that
    /// absorbed <see cref="WalGcCursorFloorState.NoCursorReported"/> - a pass
    /// that could not evaluate the cursor branch at all - alongside the
    /// genuinely quiet case. That made <c>blocked = 0</c> read as evidence of
    /// health when it was only evidence that one named predicate had not fired
    /// (issue #2850). Only <see cref="LatticeMetrics.OutcomeReclaimed"/> is an
    /// affirmative reading; every arm below means nothing was trimmed.
    /// </para>
    /// <para>
    /// The switch is total over the enum and its fallback is its own arm rather
    /// than <see cref="LatticeMetrics.OutcomeIdle"/>. That is the whole point: a
    /// floor state added later must land somewhere a reader can see it, not be
    /// absorbed by the arm that means "healthy and quiet". Reaching
    /// <see cref="LatticeMetrics.OutcomeUnclassified"/> is impossible against
    /// today's enum, so a permanent zero there is the expected reading.
    /// </para>
    /// <para>
    /// The byte-ceiling refinement is deliberately <i>not</i> a parameter here
    /// (issue #3119). This method is the cursor-floor enum's declared tag
    /// mapping, and <c>InstrumentedEnumArmingTests</c> resolves it by signature
    /// and asserts it is a total, injective function of the enum alone. A
    /// breach is an orthogonal axis rather than a floor state, so folding it in
    /// would make the mapping depend on something the enum does not carry, and
    /// would silently unresolve the gate that checks it. <see cref="ClassifyPass"/>
    /// composes the two instead.
    /// </para>
    /// </remarks>
    private static KeyValuePair<string, object?> ClassifyUnreclaimed(WalGcCursorFloorState floorState)
        => floorState switch
        {
            WalGcCursorFloorState.BlockedByUnusablePin => LatticeMetrics.OutcomeBlocked,
            WalGcCursorFloorState.NoCursorReported => LatticeMetrics.OutcomeNoConsumer,
            WalGcCursorFloorState.Available => LatticeMetrics.OutcomeIdle,
            _ => LatticeMetrics.OutcomeUnclassified,
        };

    /// <summary>
    /// The outcome arm for a completed pass: the affirmative arm, the
    /// byte-ceiling arm, or whichever arm names why nothing was trimmed.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <paramref name="noPartitions"/> precedes the non-reclaiming floor arms:
    /// an unresolved provider is not an empty WAL. The collector counts only
    /// partitions it actually visited, including compaction-only visits on its
    /// no-predicate return. This classification changes no scheduling policy.
    /// </para>
    /// <para>
    /// <paramref name="overCeiling"/> refines the
    /// <see cref="WalGcCursorFloorState.Available"/> arm only, and it is the
    /// third split out of <c>idle</c> (issue #3119). The floor state cannot
    /// distinguish those two cases: a lagging consumer that has breached the
    /// byte ceiling and a quiet tree with nothing to trim both report a usable
    /// floor and trim nothing, so the byte verdict is the only thing that
    /// separates them.
    /// </para>
    /// <para>
    /// It deliberately does not refine the other arms. <c>blocked</c> and
    /// <c>no_consumer</c> already name a cause and neither claims health, so
    /// folding a breach into them would trade a specific diagnosis for a
    /// general one; <c>unclassified</c> must keep naming a state this build
    /// cannot name, which a breach says nothing about. Only <c>idle</c> asserts
    /// the tree is fine, and only that assertion was false.
    /// </para>
    /// <para>
    /// <paramref name="stranded"/> refines the same arm and sits <i>below</i>
    /// <paramref name="overCeiling"/> (issue #3213). The ordering keeps the arms
    /// mutually exclusive, which the instrument's contract depends on - exactly
    /// one arm is recorded per invocation, so the arms partition invocations and
    /// their sum can never over-count. It also leaves the more specific diagnosis
    /// in place: a breaching tree is stranded too, and naming the operator's own
    /// ceiling says more than naming the generic condition. What reaches
    /// <c>stranded</c> is therefore a tree holding WAL it could not reclaim that
    /// no configured ceiling is complaining about - on a stock silo, which
    /// configures none, that is every such tree.
    /// </para>
    /// <para>
    /// Like <paramref name="overCeiling"/> it refines <c>idle</c> and nothing
    /// else, on the same reasoning: <c>blocked</c> and <c>no_consumer</c> already
    /// name a cause and neither claims health, so folding a backlog into them
    /// would trade a specific diagnosis for a general one. Only <c>idle</c>
    /// asserts the tree is fine, and only that assertion was false. The
    /// <i>cadence</i> rule is deliberately wider than this label and reads the
    /// report's backlog flag whatever the floor state, exactly as the byte-ceiling
    /// arm already does.
    /// </para>
    /// </remarks>
    private static KeyValuePair<string, object?> ClassifyPass(
        bool reclaimed,
        bool overCeiling,
        bool stranded,
        WalGcCursorFloorState floorState,
        bool noPartitions)
        => reclaimed
            ? LatticeMetrics.OutcomeReclaimed
            : noPartitions
                ? LatticeMetrics.OutcomeNoPartitions
                : floorState != WalGcCursorFloorState.Available
                    ? ClassifyUnreclaimed(floorState)
                    : overCeiling
                        ? LatticeMetrics.OutcomeOverCeiling
                        : stranded
                            ? LatticeMetrics.OutcomeStranded
                            : ClassifyUnreclaimed(floorState);

    /// <summary>
    /// The ceiling the adaptive ladder may relax to while a tree is still holding
    /// WAL it could not reclaim (issue #3213), clamped into the operator's own
    /// band.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Derived from <see cref="ReactivationMinBlockAge"/> for the same reason
    /// <see cref="FaultRetryCeiling"/> is, and the derivation is again the
    /// argument for the value: that constant is this scheduler's standing answer
    /// to "how long may a stuck condition sit before we act on it", and a tree
    /// whose scan keeps stopping on WAL it may not trim is that question asked of
    /// a tree. Sharing the constant means a later tuning of one is a tuning of
    /// both; pinning a third independent literal here would let them drift apart
    /// silently.
    /// </para>
    /// <para>
    /// Clamped <b>up</b> to <paramref name="minInterval"/> so it can never sit
    /// below the floor, and <b>down</b> to <paramref name="interval"/> so an
    /// operator who configured a band tighter than five minutes is not overridden
    /// upward. This can only ever shorten the ladder, never lengthen it, so it
    /// cannot make a stranded tree collect less often than the configuration
    /// already asked for.
    /// </para>
    /// </remarks>
    /// <param name="minInterval">The configured adaptive floor.</param>
    /// <param name="interval">The configured adaptive ceiling.</param>
    /// <returns>The stranded ladder's ceiling.</returns>
    private static TimeSpan StrandedRelaxCeiling(TimeSpan minInterval, TimeSpan interval)
        => FaultRetryCeiling(minInterval, interval);

    /// <summary>
    /// Adds <paramref name="addTicks"/> to <paramref name="nowTicks"/>,
    /// saturating at <see cref="long.MaxValue"/> so the next-due time can never
    /// overflow to a negative (past) tick count. <see cref="LatticeOptions.WalGcInterval"/>
    /// carries no upper bound and is not validated, so an operator-supplied
    /// interval near <see cref="TimeSpan.MaxValue"/> would otherwise wrap the
    /// sum negative: the tree would then compare due on every subsequent pass,
    /// <c>earliestDueTicks</c> would go negative, and the pass would return
    /// <see cref="TimeSpan.Zero"/> - driving the scheduler into a zero-wait busy
    /// loop, the exact opposite of the rare collection an extreme interval
    /// expresses. Saturating instead schedules the tree far in the future and
    /// lets the scheduler quiesce.
    /// </summary>
    private static long SaturatingDueTicks(long nowTicks, long addTicks)
        => addTicks > long.MaxValue - nowTicks ? long.MaxValue : nowTicks + addTicks;

    /// <summary>
    /// Doubles <paramref name="current"/> toward <paramref name="max"/>, never
    /// below <paramref name="min"/>. The ceiling test also guards the overflow:
    /// the doubling only runs when the result is provably below the ceiling.
    /// </summary>
    private static TimeSpan Relax(TimeSpan current, TimeSpan min, TimeSpan max)
    {
        var ticks = current.Ticks;
        if (ticks < min.Ticks)
        {
            ticks = min.Ticks;
        }

        return ticks >= max.Ticks / 2 ? max : TimeSpan.FromTicks(ticks * 2);
    }

    /// <summary>
    /// Returns the current no-collectable-tree wait and relaxes it for next
    /// time, so a silo with an empty registry retries promptly once and then
    /// backs off on the same geometric schedule a quiet tree does, instead of
    /// polling at the floor indefinitely.
    /// </summary>
    private TimeSpan Quiet(TimeSpan minInterval, TimeSpan interval)
    {
        var wait = _quietWait < minInterval ? minInterval : _quietWait;
        _quietWait = Relax(wait, minInterval, interval);
        return wait;
    }

    /// <summary>
    /// The ceiling the <b>faulted</b> ladder relaxes toward (issue #3064),
    /// clamped into the operator's own band.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Derived from <see cref="ReactivationMinBlockAge"/> rather than written as a
    /// literal, and the derivation is the argument for the value. That constant is
    /// already this scheduler's answer to "how long should we let a stuck condition
    /// sit before we act on it" - it is the age at which a blocked tree is
    /// considered genuinely stuck rather than briefly busy. A registry the
    /// scheduler cannot read is the same question about the whole silo, so it gets
    /// the same answer, and a later tuning of one is a tuning of both. Pinning a
    /// second independent literal here would let the two drift apart silently.
    /// </para>
    /// <para>
    /// Clamped <b>up</b> to <paramref name="minInterval"/> so it can never sit
    /// below the floor, and <b>down</b> to <paramref name="interval"/> so an
    /// operator who deliberately configured a tighter band than five minutes is
    /// not overridden upward by this constant. An operator asking for faster
    /// collection is not asking for slower fault recovery.
    /// </para>
    /// </remarks>
    /// <param name="minInterval">The configured adaptive floor.</param>
    /// <param name="interval">The configured adaptive ceiling.</param>
    /// <returns>The faulted ladder's ceiling.</returns>
    private static TimeSpan FaultRetryCeiling(TimeSpan minInterval, TimeSpan interval)
    {
        if (ReactivationMinBlockAge > interval)
        {
            return interval;
        }

        return ReactivationMinBlockAge < minInterval ? minInterval : ReactivationMinBlockAge;
    }

    /// <summary>
    /// Returns the current failed-enumeration wait and relaxes it for next time
    /// (issue #3064). Identical in shape to <see cref="Quiet"/> and deliberately
    /// so - only the ceiling differs, because only the ceiling is what was wrong.
    /// </summary>
    /// <remarks>
    /// The wait is clamped to the ceiling on the way <i>out</i> as well as on the
    /// way in, so a ladder inherited from a wider configuration (an operator
    /// narrowing <c>WalGcInterval</c> at runtime) cannot return a wait above the
    /// ceiling that configuration now implies.
    /// </remarks>
    private TimeSpan Faulted(TimeSpan minInterval, TimeSpan interval)
    {
        var ceiling = FaultRetryCeiling(minInterval, interval);
        var wait = _faultWait < minInterval ? minInterval : _faultWait;
        if (wait > ceiling)
        {
            wait = ceiling;
        }

        _faultWait = Relax(wait, minInterval, ceiling);
        return wait;
    }

    /// <summary>
    /// Drops cadence state for trees the registry no longer reports. Only walks
    /// the map when it holds more entries than this pass tracked, and removes in
    /// place - <see cref="Dictionary{TKey, TValue}"/> permits removal during
    /// enumeration - so the common no-churn case is a single integer comparison
    /// and the churn case allocates nothing.
    /// </summary>
    private void PruneRetiredTrees(int generation, int tracked)
    {
        if (_cadence.Count <= tracked)
        {
            return;
        }

        foreach (var entry in _cadence)
        {
            if (entry.Value.Generation != generation)
            {
                _cadence.Remove(entry.Key);
                _primedTrees.Remove(entry.Key);
                _terminalBreachRuns.Remove(entry.Key);
                _blockedConsumers.Remove(entry.Key);
                _deletedTreeHolds.Remove(entry.Key);
                _pinnedWalPartitions.TryRemove(entry.Key, out _);
                _walTargetDeferrals.Remove(entry.Key);
                snapshotPins?.Forget(entry.Key);
            }
        }
    }

    /// <summary>
    /// Observes a tree reported as blocked by one or more named consumers and,
    /// subject to a per-consumer minimum block age, retry cooldown and hard
    /// attempt budget, touches the owning leaves so they activate.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Why reactivation heals, and why the ordering matters.</b> The touch
    /// itself fixes nothing. Activation replays the WAL forward, which advances
    /// the leaf's checkpoint, which makes the already-shipped zero-coverage
    /// repair applicable, which captures a snapshot and stamps coverage - and
    /// only then does the pin resolve to a real offset instead of the blocking
    /// sentinel. Read the other way round it looks like a no-op, which is why
    /// the sequence is spelled out here.
    /// </para>
    /// <para>
    /// <b>Blast radius.</b> At most
    /// <see cref="MaxReactivationTouchesPerPass"/> leaves per tree per pass, and
    /// trees are swept sequentially, so that is also the whole silo's concurrent
    /// touch ceiling. Live leaves are excluded by construction, because a live
    /// consumer never reaches the exit that reports it. The remedy is
    /// self-extinguishing - a healed tree stops reporting blocked and this path
    /// stops running - so steady-state cost on a healthy tree is zero.
    /// </para>
    /// <para>
    /// <b>Leaves and consumer ids are not interchangeable here, which is why
    /// the budget is spent per leaf.</b> A consumer id is
    /// <c>{tree}_{grain}_{partition}</c>, so one leaf contributes one id per WAL
    /// partition. The remedy on the other end is per <i>leaf</i> and
    /// partition-agnostic - <c>DriveStarvedCheckpointAsync</c> resolves the
    /// partition count once and repairs every partition in a single call - so
    /// the second and subsequent ids of the same leaf ask for work the first
    /// has already started.
    /// </para>
    /// <para>
    /// <b>The arithmetic that follows, which is why this is worth stating.</b>
    /// <c>LatticeWalGc.MaxReportedBlockingConsumers</c> and
    /// <see cref="LatticeOptions.DefaultWalPartitions"/> are both 8, an exact
    /// collision, so a single blocked leaf fills the entire blocking report;
    /// <see cref="MaxFloorHolderClassificationsPerSweep"/> is 8 as well, and a
    /// leaf's partition pins carry a byte-identical frontier <i>and</i> the same
    /// durable offset, so a sample on either axis also resolved to one leaf.
    /// With <see cref="LatticeOptions.WalPartitions"/> at or above
    /// <see cref="MaxReactivationTouchesPerPass"/>, one blocked leaf therefore
    /// consumed the whole per-pass touch budget, and a pass that spent four
    /// touches made one leaf's worth of progress: the drive's per-activation
    /// latch rejected the other three as already-driving, each having already
    /// charged an attempt against
    /// <see cref="MaxReactivationAttempts"/> that is never refunded, because
    /// already-driving is reported as a completed touch and only faulted and
    /// undelivered touches are refundable. Three such passes exhaust a
    /// three-attempt budget on a leaf that was driven successfully every time,
    /// and the consumer is abandoned - which is terminal for crediting, not
    /// merely slow, because a credit is only ever issued to a consumer that was
    /// not abandoned. Measured on a live estate the ratio was exact: 52 touches,
    /// 13 episodes, 39 already-driving rejections (13 x 3) and 13 real outcomes
    /// (issues #3175, #3177). Widening the touch budget or the sweep's
    /// concurrency does not improve this and makes it worse, since the
    /// additional touches land on the same leaf.
    /// </para>
    /// <para>
    /// <b>That fix is now made (issue #3178).</b> The floor-holder sample ranks
    /// by ascending durable offset and deduplicates on the resolved leaf grain
    /// id, and the touch loop deduplicates again on that id <i>before</i> it
    /// stamps a budget - so a suppressed partition costs neither an attempt nor
    /// a cooldown, and the bound above is per leaf on both axes rather than per
    /// consumer id. The arithmetic is kept because it is the denominator that
    /// makes the pre-#3178 field measurements readable.
    /// </para>
    /// <para>
    /// <b>Why the bound is no longer one.</b> It used to be one, and that was
    /// structural rather than chosen: the floor named a single blocking
    /// consumer, so a pass could not discover a second blocker to act on even in
    /// principle. The consequence was not a slower heal but no heal at all on
    /// the population that needs one. Every limit here is written and reasoned
    /// about per blocking leaf, yet a report naming one consumer collapsed them
    /// into a per-tree rate limit of roughly one leaf per
    /// <see cref="ReactivationRetryCooldown"/>; against a tree carrying
    /// thousands of blocked leaves that is not slow convergence, it is none, and
    /// it was measured as 2 attempts and 0 heals across 46 blocked passes while
    /// the WAL grew unbounded (issue #2768). The per-leaf limits are unchanged.
    /// Only the number of leaves one pass may apply them to has moved.
    /// </para>
    /// <para>
    /// <b>Touches are concurrent, and that is load-bearing.</b> A touch is a
    /// grain call into an activation that is, by hypothesis, unable to complete,
    /// so it routinely runs to the cluster response timeout. Issued serially,
    /// one such leaf would consume the whole pass and starve the other blockers
    /// of the tree - the failing leaf would deny the sweep to the leaves that
    /// might still heal. Issued concurrently, a pass costs the same wall-clock
    /// as it did when it made a single touch. The one exception is arm 2's
    /// head (issue #3610): a pre-classified pass touches the holder nearest the
    /// floor first and alone, so the free replay permit goes to the floor rather
    /// than to whichever touch reaches the gate first, and only then launches the
    /// rest concurrently - at most one touch's worth of extra wall-clock.
    /// </para>
    /// <para>
    /// <b>It is not assumed to work.</b> See <see cref="MaxReactivationAttempts"/>:
    /// a leaf whose capture cannot complete is touched a bounded number of times
    /// and then reported as abandoned, rather than retried forever. It is also
    /// not the whole remedy for a blocked tree, and must not be relied on as
    /// one: a touch can only ask a leaf to activate, so a leaf whose activation
    /// is itself being cancelled before it can bank a snapshot is beyond what
    /// any amount of touching can reach.
    /// </para>
    /// </remarks>
    /// <param name="requireOffsetAdvance">
    /// The subset of <paramref name="blockingConsumerIds"/> whose drive is
    /// graded on its own durable pin offset advancing rather than on the leaf's
    /// verdict, because the leaf's verdict is leaf-wide and reports its pins
    /// usable rather than moved, while these consumers were admitted precisely
    /// for holding a usable pin on the offset floor (issue #3185). Null - the
    /// floor-blocked arm's caller - grades every drive on the leaf's verdict, as
    /// before.
    /// </param>
    /// <param name="blockingConsumerIds">The consumers preventing this tree from being trimmed.</param>
    /// <param name="preClassified">Whether the blocking consumers were already classified before this call.</param>
    /// <param name="floorUsable">
    /// Whether the caller is the floor-holder repair arm, which runs only while
    /// the tree's cursor floor reports usable (issue #3613). It selects that
    /// arm's log texts in place of the blocked arm's, which state a blocked
    /// floor and unbounded retention that a usable floor does not have.
    /// </param>
    /// <param name="stoppingToken">The scheduler shutdown token.</param>
    /// <param name="tenantTag">The tenant metric tag.</param>
    /// <param name="treeId">The tree whose blocking consumers are being processed.</param>
    /// <param name="treeTag">The tree metric tag.</param>
    private async Task ObserveAndHealBlockedTreeAsync(
        string treeId,
        IReadOnlyList<string> blockingConsumerIds,
        KeyValuePair<string, object?> treeTag,
        KeyValuePair<string, object?> tenantTag,
        CancellationToken stoppingToken,
        bool preClassified = false,
        IReadOnlySet<string>? requireOffsetAdvance = null,
        bool floorUsable = false,
        PassShedding? shedding = null)
    {
        var now = _time.GetUtcNow();

        if (!_blockedConsumers.TryGetValue(treeId, out var observation))
        {
            observation = new BlockedConsumerObservation(
                EpisodeStarted: now,
                LastAnyAttempt: null,
                AnyAbandoned: false,
                Escalated: false,
                Budgets: new Dictionary<string, ConsumerReactivationBudget>(StringComparer.Ordinal),
                FloorUsable: floorUsable);
            _blockedConsumers[treeId] = observation;
        }
        else if (observation.FloorUsable != floorUsable)
        {
            observation = observation with { FloorUsable = floorUsable };
            _blockedConsumers[treeId] = observation;
        }

        var budgets = observation.Budgets;
        string? warnConsumerId = null;

        // Admit this pass's reported blockers. A consumer seen for the first
        // time starts its own rate limiter here rather than inheriting one: a
        // newly revealed leaf must serve its own minimum block age, or a
        // draining tree would fire its remaining reactivations back to back.
        //
        // A consumer already known keeps every field it has. Carrying them is
        // the fix for issue #2772: this state used to be rebuilt whenever the
        // reported blocker changed, so the attempt count and the abandoned flag
        // were both destroyed by the sweep's own remedy - an activated leaf
        // reports a cursor and the floor then skips it - which made the give-up
        // branch unreachable rather than merely slow. Keyed per consumer, a
        // blocker that rotates out of the report and returns resumes its count.
        for (var i = 0; i < blockingConsumerIds.Count; i++)
        {
            var consumerId = blockingConsumerIds[i];
            if (budgets.TryGetValue(consumerId, out var known))
            {
                budgets[consumerId] = known with { LastObserved = now };
                continue;
            }

            budgets[consumerId] = new ConsumerReactivationBudget(
                FirstObserved: now,
                LastObserved: now);

            // Count every admission, but warn only on the first of the episode
            // (issue #2815). The warning used to fire here unconditionally, so
            // it was throttled per blocker identity - which is no throttle at
            // all on the population it matters for. A tree whose blockers churn
            // faster than ReactivationMinBlockAge admits a new consumer on every
            // pass, and a blocked tree is deliberately held at the cadence
            // floor, so the warning ran at the floor rate indefinitely: about
            // two a minute at stock defaults.
            //
            // That population is the same one the escalation below exists for -
            // no blocker holds still long enough to be touched, so no
            // attempt-derived budget can report it. It was therefore both
            // invisible to the give-up budget and the loudest thing in the log,
            // on exactly the rigs where the log stream is the only diagnosis
            // available.
            observation = observation with
            {
                DistinctBlockers = observation.DistinctBlockers + 1,
                FirstBlocker = observation.FirstBlocker ?? consumerId,
                LatestBlocker = consumerId,
            };

            if (!observation.WarnedBlocked)
            {
                observation = observation with { WarnedBlocked = true };
                warnConsumerId = consumerId;
            }
        }

        // The admission bookkeeping above is on the observation, not on the
        // budgets map, so it has to be written back. Budgets is a reference and
        // mutates in place; the observation is a record struct and does not.
        _blockedConsumers[treeId] = observation;

        // Classify each blocker's durable-pin state (issue #3042). Placed after
        // admission so every blocker has a budget to latch the result on, and
        // before the reactivation machinery below so the classification is
        // recorded even for a tree whose blockers all rotate faster than the
        // minimum block age and are therefore never touched - that population is
        // invisible to every attempt-derived signal, and it is the one a reader
        // most needs classified.
        //
        // Skipped when the caller has already classified these consumers
        // (issue #3164). The repairable arm derives its ids FROM a floor-holder
        // classification - being classified checkpointed_uncovered is the only
        // way onto that list - so re-reading them here would spend a second
        // durable read per consumer and record a second measurement on
        // blocking_pin_state under identical tags, doubling the very diagnostic
        // issue #3158 added to make this population visible. The flag defaults
        // to false, so the floor-blocked arm below is byte-for-byte unchanged:
        // its ids come from the floor's report, which carries no classification.
        if (!preClassified)
        {
            await ClassifyBlockingPinsAsync(treeId, blockingConsumerIds, budgets, treeTag, tenantTag, stoppingToken)
                .ConfigureAwait(false);
        }

        // Warned after the classification rather than at admission (issue
        // #5570), so the episode's one warning names the blocker's category -
        // the only place a host logging at warning level learns it. A consumer
        // the caller pre-classified, or whose read was cut short, is warned as
        // unclassified.
        if (warnConsumerId is not null)
        {
            if (floorUsable)
            {
                // Issue #3613: the repair arm runs only on a usable floor, so
                // the blocked arm's warning - a blocked floor and unbounded
                // retention - would be false here.
                await ReportFloorHolderRepairAsync(treeId, warnConsumerId).ConfigureAwait(false);
            }
            else
            {
                WarnFloorBlocked(
                    treeId,
                    warnConsumerId,
                    budgets.TryGetValue(warnConsumerId, out var warned) ? warned.PinState : null);
            }
        }

        // Drain orphaned pins in bulk before any reactivation machinery runs
        // (issue #3105). Placed here because the machinery below is the wrong
        // instrument for an orphan in every particular: it acts only on the
        // floor's capped blocking report, it waits out a minimum block age and
        // a retry cooldown sized for driving a live leaf, and it spends a
        // scarce attempt budget activating a grain that will replay nothing.
        // An orphan needs none of that - its publisher is gone and the remedy
        // is deleting a row - so it is retired here, off that budget entirely,
        // and only genuinely live leaves reach the code below.
        await SweepOrphanedMaterialiserPinsAsync(treeId, treeTag, tenantTag, stoppingToken)
            .ConfigureAwait(false);

        PruneBlockedConsumerBudgets(budgets, now);

        // The escalation for a block the sweep cannot get purchase on at all.
        // Every clause below this one is gated on an attempt having been made,
        // and an attempt is gated on a reported blocker holding still for the
        // minimum block age - so a tree whose blockers all rotate faster than
        // that is never touched, and no attempt-derived budget can ever report
        // it. Unlike the per-leaf give-up this does not stop the sweep: there is
        // no evidence here that any particular touch is futile, only that none
        // is happening, and the sweep remains the sole remedy. Suppressed once
        // some consumer on this tree has been abandoned, so the two alarms
        // cannot both fire for one condition. Suppressed likewise once some
        // consumer has gone terminal (issue #3478): a terminal consumer is not
        // attempted by design, so the elapsed time since the last attempt says
        // nothing about reachability, and the tree already has its own report.
        if (!observation.Escalated
            && !observation.AnyAbandoned
            && !observation.AnyTerminal
            && now - (observation.LastAnyAttempt ?? observation.EpisodeStarted) >= UnreachableBlockEscalation)
        {
            observation = observation with { Escalated = true };
            _blockedConsumers[treeId] = observation;

            if (floorUsable)
            {
                logger.LogWarning(
                    "WAL GC has not been able to attempt a floor-holder repair on tree {Tree} for {Elapsed}. Its cursor floor reports usable, so the tree still reclaims, but the dormant pins holding its partition offset floors keep changing before any one of them has been holding long enough to touch, so the per-leaf attempt budget cannot report this tree. Currently driven holder is {Consumer}, and the repair arm has admitted {DistinctBlockers} floor-holding consumers since the episode began.",
                    treeId,
                    now - (observation.LastAnyAttempt ?? observation.EpisodeStarted),
                    blockingConsumerIds[0],
                    observation.DistinctBlockers);
            }
            else
            {
                logger.LogWarning(
                    "WAL GC has not been able to attempt a reactivation on tree {Tree} for {Elapsed}, while its cursor floor stayed blocked and its WAL stayed retained; the consumers reported as blocking keep changing before any one of them has been blocking long enough to touch, so the per-leaf attempt budget cannot report this tree. Currently reported blocker is {Consumer}, and the floor has named {DistinctBlockers} blocking consumers since the episode began. Investigate why this tree has several leaves whose snapshot capture does not complete.",
                    treeId,
                    now - (observation.LastAnyAttempt ?? observation.EpisodeStarted),
                    blockingConsumerIds[0],
                    observation.DistinctBlockers);
            }
        }

        List<string>? touching = null;
        List<ConsumerReactivationBudget>? unstamped = null;

        // The leaves already being touched on this pass. A leaf publishes one
        // pin per WAL partition, and BPlusLeafGrain.FlushDurableMaterialiserFrontierAsync
        // reads its clock once for the whole batch, so all of a leaf's partition
        // pins carry a byte-identical frontier - structurally, not
        // probabilistically. Every ranking over pins therefore places them
        // adjacently, and a budget of N consumer ids on an N-partition tree buys
        // exactly ONE leaf (issue #3178, AC 4). Deduplicating here is what makes
        // MaxReactivationTouchesPerPass mean what its name says.
        //
        // Sited above the budget stamp on purpose. TryReactivateBlockedLeafAsync
        // already collapses concurrent touches of one leaf into a single drive
        // and reports the rest as already-driving, so the calls were never
        // duplicated - but the BUDGET and the COOLDOWN were, and those are the
        // scarce things. Skipping before the stamp means a duplicate costs
        // neither, and the attempted arm counts leaves rather than partitions.
        HashSet<GrainId>? touchingLeaves = null;

        // Scaled off MaxReactivationTouchesPerPass by the tree's floor-holding
        // pin population, and hard-capped at MaxReactivationTouchesCeiling
        // (issue #3279). A tree small enough to be served by the historical
        // constant gets exactly the historical constant.
        var touchBudget = ReactivationTouchBudget(treeId);

        for (var i = 0; i < blockingConsumerIds.Count; i++)
        {
            if (touching is { Count: var touched } && touched >= touchBudget)
            {
                break;
            }

            var consumerId = blockingConsumerIds[i];
            var budget = budgets[consumerId];

            // A terminal consumer is skipped before every other gate (issue
            // #3478). Ahead of the give-up branch because abandonment is a pause
            // that re-arms, and re-arming a consumer no drive can help is the
            // loop this state exists to end; ahead of the leaf dedupe because it
            // is not a touch and must not claim the leaf's slot. The pin is left
            // registered, so it keeps holding the cursor floor.
            //
            // For the latched-stale verdict this gate is backed by the leaf-wide
            // check below, which covers the driven pin as well as its siblings;
            // it is the per-pin gate a terminal kind with no leaf-wide scope
            // (a NoAdvance give-up, issue #3453) relies on alone.
            if (budget.Terminal != ReactivationTerminal.None)
            {
                continue;
            }

            // A sibling pin of a leaf already latched stale is terminal without
            // being driven. The latch is leaf-wide, so its drive would rethrow
            // the same fault - and it would get one, because the dedupe below
            // only collapses pins touched on the same pass, while a latched
            // leaf's other partition pins come due on later ones.
            if (observation.LatchedStaleLeaves is { } latchedLeaves
                && TryResolveLeafGrainId(treeId, consumerId, out var latchedLeafGrainId)
                && latchedLeaves.Contains(latchedLeafGrainId))
            {
                budgets[consumerId] = budget with { Terminal = ReactivationTerminal.LatchedStale };
                continue;
            }

            if (budget.Attempts >= MaxReactivationAttempts)
            {
                if (!budget.Abandoned)
                {
                    // The budget is spent and the leaf is still blocking, so the
                    // block is not one activation away from clearing. Say so
                    // once, loudly, and stop paying for touches that do not
                    // work.
                    //
                    // This pauses the sweep for this consumer; it no longer
                    // stops it for the life of the process (issue #2783). The
                    // stamp below is what lets it resume: see TryRearm.
                    budget = budget with
                    {
                        Abandoned = true,
                        AbandonedAt = now,
                    };
                    budgets[consumerId] = budget;
                    observation = observation with { AnyAbandoned = true };
                    _blockedConsumers[treeId] = observation;
                    RecordBlockedLeafReactivation(
                        LatticeMetrics.BlockedLeafReactivationAbandoned, treeTag, tenantTag);

                    if (floorUsable)
                    {
                        await ReportFloorHolderRepairAbandonedAsync(
                            treeId, consumerId, budget, stoppingToken).ConfigureAwait(false);
                    }
                    else if (await TryReadTrimmedThroughPartitionAsync(treeId, consumerId, stoppingToken)
                        .ConfigureAwait(false) is { } trimmedThrough)
                    {
                        // Issue #6877: a capture that completes cannot help a leaf
                        // with nothing left to replay, so name the partition rather
                        // than sending the operator after the capture path.
                        logger.LogWarning(
                            "WAL GC gave up reactivating consumer {Consumer} on tree {Tree} after {Attempts} attempts; it is still blocking the cursor floor, so the block is not clearable by activation alone and the WAL stays retained. Its WAL partition {Partition} is trimmed through (head {Head}, no entries retained), so the leaf has nothing left to replay there and its snapshot capture is not what is missing: a leaf that never checkpointed a trimmed-through partition keeps the (Zero, -1) block pin until its replay seeds that partition's checkpoint at the trim floor, which needs the partition's WAL shard to report a trusted trim watermark (issue #6877). The sweep will try again after {Backoff}.",
                            consumerId,
                            treeId,
                            budget.Attempts,
                            trimmedThrough.Partition,
                            trimmedThrough.Head,
                            RearmBackoff(budget.Cycles));
                    }
                    else
                    {
                        logger.LogWarning(
                            "WAL GC gave up reactivating consumer {Consumer} on tree {Tree} after {Attempts} attempts; it is still blocking the cursor floor, so the block is not clearable by activation alone and the WAL stays retained. The sweep will try again after {Backoff}. Investigate why the leaf's snapshot capture does not complete.",
                            consumerId,
                            treeId,
                            budget.Attempts,
                            RearmBackoff(budget.Cycles));
                    }

                    continue;
                }

                if (TryRearm(budget, now) is not { } rearmed)
                {
                    // Still inside the backoff for this consumer.
                    continue;
                }

                budget = rearmed;
                budgets[consumerId] = budget;
                RecordBlockedLeafReactivation(
                    LatticeMetrics.BlockedLeafReactivationRearmed, treeTag, tenantTag);

                if (floorUsable)
                {
                    logger.LogInformation(
                        "WAL GC restored the floor-holder repair budget for consumer {Consumer} on tree {Tree} after a backoff (cycle {Cycle}); the tree's cursor floor reports usable, but this dormant pin still holds its partition's offset floor, and the conditions that make a touch futile are transient, so the sweep tries again rather than staying stopped.",
                        consumerId,
                        treeId,
                        budget.Cycles);
                }
                else
                {
                    logger.LogInformation(
                        "WAL GC restored the reactivation budget for consumer {Consumer} on tree {Tree} after a backoff (cycle {Cycle}); its cursor floor is still blocked, and the conditions that make a touch futile are transient, so the sweep tries again rather than staying stopped.",
                        consumerId,
                        treeId,
                        budget.Cycles);
                }

                // Fall through: the restored budget is spendable on this very
                // pass, subject to the same block-age and cooldown gates as any
                // other attempt. The first touch of a new cycle is never made to
                // serve a further cooldown on top of the backoff it has already
                // waited out, but nothing here clears the cooldown stamp to
                // achieve that - the re-arm only rebuilds the budget. It falls
                // out of the constants instead: ReactivationRearmMinBackoff (the
                // shortest backoff any re-arm can serve) is >=
                // ReactivationRetryCooldown, and AbandonedAt is stamped no
                // earlier than the last attempt, so
                // now - LastAttempt >= now - AbandonedAt >= backoff >= cooldown
                // holds by transitivity and the cooldown gate below always
                // passes. Lowering ReactivationRearmMinBackoff under
                // ReactivationRetryCooldown would break that chain and silently
                // delay the first touch of each new cycle, so keep the two in
                // that order.
            }

            if (now - budget.FirstObserved < ReactivationMinBlockAge)
            {
                continue;
            }

            // A consumer whose latest touch was refused admission waits out its
            // own short, escalating delay instead of the cooldown (issue #3575):
            // that touch never reached the drive, so the cooldown's premise - a
            // touch that ran and did not heal will not heal if repeated at once -
            // does not apply to it.
            if (budget.AdmissionRetryAt is { } admissionRetryAt)
            {
                if (now < admissionRetryAt)
                {
                    continue;
                }
            }
            else if (budget.LastAttempt is { } lastAttempt
                && now - lastAttempt < ReactivationRetryCooldown)
            {
                continue;
            }

            // One touch per leaf per pass. A consumer id that will not resolve
            // to a leaf is left alone rather than collapsed: it has no leaf
            // identity to be a duplicate of, and TryReactivateBlockedLeafAsync
            // is the place that decides what to do with an unresolvable id.
            if (TryResolveLeafGrainId(treeId, consumerId, out var touchLeafGrainId)
                && !(touchingLeaves ??= []).Add(touchLeafGrainId))
            {
                continue;
            }

            // Stamp the attempt BEFORE making it. A call that throws, times out
            // or is cancelled must still consume the budget and the cooldown, or
            // a leaf that fails fast would be retried every pass - turning a
            // rate-limited heal into the stampede this path is bounded to avoid.
            //
            // The 'attempted' arm is NOT recorded here any more (issue #3761): a
            // touch the replay gate refuses admission tested nothing, so it is
            // counted on 'admission_refused' alone once its outcome is known,
            // and 'attempted' counts only the touches that reached the drive.
            // The pre-stamp budget is kept so a consumer the pass never gets to
            // start is handed back exactly as it was.
            (unstamped ??= new List<ConsumerReactivationBudget>(MaxReactivationTouchesPerPass)).Add(budget);
            budgets[consumerId] = budget with
            {
                Attempts = budget.Attempts + 1,
                LastAttempt = now,
                AdmissionRetryAt = null,
            };

            (touching ??= new List<string>(MaxReactivationTouchesPerPass)).Add(consumerId);
        }

        if (touching is null)
        {
            ReportLatchedStaleLeaves(treeId, observation);
            return;
        }

        // Estate load shedding (epic #6907, item #6912). The pass's drives are
        // one item of deferrable work over every storage target they touch: the
        // census target that holds the leaves' state and the WAL targets their
        // replays read. While one of them sheds the drives wait, handed back
        // uncharged exactly as touches the pass never started are, until the
        // deferral is overdue; a target whose trickle token this pass already
        // holds covers them. While any of their targets sheds, the drives that
        // do run go one at a time.
        var shareCap = int.MaxValue;
        EstateAdmission driveAdmission = default;
        if (shedding is not null)
        {
            driveAdmission = shedding.AdmitDrives(observation.DriveDeferredSince);
            if (!driveAdmission.MayRun)
            {
                for (var i = 0; i < touching.Count; i++)
                {
                    budgets[touching[i]] = unstamped![i];
                }

                observation = observation with { DriveDeferredSince = driveAdmission.DeferredSince };
                _blockedConsumers[treeId] = observation;
                ReportLatchedStaleLeaves(treeId, observation);
                return;
            }

            if (shedding.AnyTargetShedding())
            {
                shareCap = 1;
            }
        }

        observation = observation with { LastAnyAttempt = now, DriveDeferredSince = null };
        _blockedConsumers[treeId] = observation;

        // Issue #3761: the touches run no wider than the replay gate's GC
        // share. The gate admits a sweep drive with a non-queueing acquire, so
        // launching the whole pass at once had every touch past the share
        // refused on arrival - 88% of them on the live estate - and nothing
        // retried a refusal inside the pass. The runner holds at most the share
        // in flight, starts the next as each finishes, and re-drives a refused
        // touch once a sibling has freed a slot, so the at-floor cohort keeps
        // being worked for as long as the pass has budget. A share of 0 means
        // this silo's gate is not yet sized, and the pass is not narrowed.
        //
        // Issue #3610: the floor holder is still touched first and alone. The
        // classifier hands arm 2 its holders nearest the floor first, but a
        // concurrent launch let whichever touch reached the replay gate first
        // take the free permit, which on the live estate was always a leaf
        // above the floor. The runner starts lower indices first, retries
        // included, so that ranking also decides who takes a freed slot.
        var share = BPlusTree.Grains.BPlusLeafGrain.SweepStarvationShare;
        var pass = new ReactivationPass(
            this,
            treeId,
            touching,
            treeTag,
            tenantTag,
            requireOffsetAdvance,
            _time.GetTimestamp(),
            stoppingToken);

        // The drive admission is held until every touch the runner started has
        // settled, so an overdue one keeps its trickle token for exactly as long
        // as its drives run, and is returned however the run ends.
        var width = share > 0 ? share : touching.Count;
        using (driveAdmission)
        {
            await ShareBoundedTouchRunner.RunAsync(
                touching.Count,
                Math.Min(width, shareCap),
                preClassified,
                pass,
                static (p, i) => p.TouchAsync(i),
                static p => p.MayLaunch())
                .ConfigureAwait(false);
        }

        var outcomes = pass.Results;

        // Refund a faulted or undelivered touch, within a cap. Charging the
        // budget before the call is right for the cooldown - it is what stops a
        // fast-failing leaf being retried every pass - but it is wrong for the
        // give-up decision. Neither outcome establishes that activation would
        // fail to heal the leaf, which is the only thing abandonment is entitled
        // to conclude: a fault proves the silo was too busy to find out, and a
        // timeout proves only that the sweep stopped waiting for an answer. Both
        // are produced by exactly the transient pressure the re-arm exists to
        // outlast. Without the refund a burst of them spends the whole budget
        // without ever testing the leaf even once, so abandonment would be a
        // verdict on the burst rather than on the leaf.
        //
        // The cap is what keeps that safe. Unlimited refunds would let a leaf
        // that faults on every touch be retried once per cooldown for the life
        // of the process, never reaching abandonment and so never entering the
        // escalating backoff - trading a permanent stall for a permanent retry,
        // which is the failure mode this whole change exists to remove.
        for (var i = 0; i < outcomes.Length; i++)
        {
            if (outcomes[i] is not { } result)
            {
                // Selected but never started: the pass ran out of launch budget
                // first (ReactivationPassLaunchBudget). Nothing was tried, so
                // the consumer is handed back exactly as it was selected.
                budgets[touching[i]] = unstamped![i];
                continue;
            }

            // A refused try was counted on 'admission_refused' by the pass as
            // it happened, once per refusal. Everything else reached the drive,
            // so it is counted on 'attempted' and on exactly one outcome arm
            // (issues #2938, #3761): recording is unconditional and does not
            // share a branch with the refund decision below, and the arms other
            // than 'admission_refused' partition 'attempted'.
            if (!IsAdmissionRefusedReactivationOutcome(result.Outcome))
            {
                RecordBlockedLeafReactivation(
                    LatticeMetrics.BlockedLeafReactivationAttempted, treeTag, tenantTag);
                RecordBlockedLeafReactivation(
                    ReactivationOutcomeTag(result.Outcome), treeTag, tenantTag);
            }

            var current = budgets[touching[i]];

            // Carry the drive's own verdict on the offset axis into the budget,
            // where the heal credit reads it (issue #3185). Only ever written
            // for a consumer the caller graded on that axis, so the
            // floor-blocked arm's budgets are untouched. This deliberately
            // records the LATEST touch rather than latching: a drive that does
            // advance the floor holder's pin clears the debt and re-admits the
            // tree to the heal credit, which is what makes the arm a measurement
            // rather than a one-way trapdoor.
            if (requireOffsetAdvance is not null)
            {
                current = current with { OffsetAdvanceOwed = result.OffsetAdvanceOwed };
            }

            if (result.Outcome == ReactivationOutcome.StorageStalled)
            {
                // Taken back in full (issue #6007): the drive ran and timed out,
                // which says storage or the gap was slow, not that driving cannot
                // heal the leaf. Retried on the admission ladder while the pin
                // keeps moving; a pin that has not moved across
                // MaxStorageStallsWithoutProgress stalls is reported and retried
                // at the cooldown, and never abandoned.
                var stalls = current.StorageStalls + 1;
                var progressed = result.StallPinOffset is { } after
                    && current.StallPinOffset is { } before
                    && after > before;
                var withoutProgress = progressed ? 0 : current.StallsWithoutProgress + 1;
                current = current with
                {
                    Attempts = current.Attempts - 1,
                    AdmissionRefusals = 0,
                    StorageStalls = stalls,
                    StallsWithoutProgress = withoutProgress,
                    StallPinOffset = result.StallPinOffset ?? current.StallPinOffset,
                    AdmissionRetryAt = now + StorageStalledRetryDelay(stalls, withoutProgress, Random.Shared.NextDouble()),
                };

                if (withoutProgress == MaxStorageStallsWithoutProgress)
                {
                    logger.LogWarning(
                        "WAL GC floor holder {Consumer} on tree {Tree} is stalled_without_progress: its last {Stalls} drives timed out and its durable pin offset ({PinOffset}) has not moved across {WithoutProgress} of them. Storage is not serving this leaf's replay in time. The consumer is not abandoned; it keeps its pin and is retried every {Cooldown}. Investigate the WAL storage provider's latency for this tree (issue #6007).",
                        touching[i],
                        treeId,
                        stalls,
                        current.StallPinOffset,
                        withoutProgress,
                        ReactivationRetryCooldown);
                }
            }
            else if (IsUnchargedReactivationOutcome(result.Outcome))
            {
                // Taken back in full and outside the refund cap (issue #3575):
                // the drive was refused admission before it started - on every
                // try this pass made - so the touch tested nothing about the
                // leaf. The consumer is due again after a short delay that
                // escalates while refusals continue, rather than after the
                // cooldown a touch that ran has to serve.
                var refusals = current.AdmissionRefusals + 1;
                current = current with
                {
                    Attempts = current.Attempts - 1,
                    AdmissionRefusals = refusals,
                    AdmissionRetryAt = now + AdmissionRefusedRetryDelay(refusals, Random.Shared.NextDouble()),
                };
            }
            else
            {
                current = current with
                {
                    AdmissionRefusals = 0,
                    StorageStalls = 0,
                    StallsWithoutProgress = 0,
                    StallPinOffset = null,
                };

                if (IsRefundableReactivationOutcome(result.Outcome)
                    && current.Refunds < MaxReactivationRefunds)
                {
                    current = current with
                    {
                        Attempts = current.Attempts - 1,
                        Refunds = current.Refunds + 1,
                    };
                }
            }

            // Latch a terminal verdict on the budget, where the touch loop reads
            // it before every other gate (issue #3478). The attempt is left
            // charged, which also keeps the entry out of pruning for the rest of
            // the episode - a pruned terminal consumer would be re-admitted
            // fresh and driven again.
            if (result.Terminal != ReactivationTerminal.None)
            {
                current = current with { Terminal = result.Terminal };
                observation = MarkTerminal(observation, result);
            }

            budgets[touching[i]] = current;
        }

        _blockedConsumers[treeId] = observation;
        ReportLatchedStaleLeaves(treeId, observation);
    }

    /// <summary>
    /// The state of one tree's reactivation pass as
    /// <see cref="ShareBoundedTouchRunner"/> drives it (issue #3761).
    /// </summary>
    /// <remarks>
    /// Holds each touch's latest result, and counts every refused try on the
    /// <c>admission_refused</c> arm as it happens, because a touch retried in
    /// the pass may be refused more than once and only its final result
    /// reaches the budget.
    /// </remarks>
    private sealed class ReactivationPass(
        LatticeWalGcScheduler scheduler,
        string treeId,
        List<string> touching,
        KeyValuePair<string, object?> treeTag,
        KeyValuePair<string, object?> tenantTag,
        IReadOnlySet<string>? requireOffsetAdvance,
        long startedAt,
        CancellationToken stoppingToken)
    {
        /// <summary>
        /// Each touch's latest result, or <see langword="null"/> for a touch the
        /// pass never started.
        /// </summary>
        public ReactivationTouchResult?[] Results { get; } = new ReactivationTouchResult?[touching.Count];

        /// <summary>
        /// Drives touch <paramref name="index"/> once, and reports whether it
        /// was refused admission.
        /// </summary>
        public async Task<bool> TouchAsync(int index)
        {
            var consumerId = touching[index];
            var result = await scheduler.TryReactivateBlockedLeafAsync(
                treeId,
                consumerId,
                treeTag,
                tenantTag,
                requireOffsetAdvance?.Contains(consumerId) == true,
                stoppingToken)
                .ConfigureAwait(false);

            Results[index] = result;

            if (IsAdmissionRefusedReactivationOutcome(result.Outcome))
            {
                RecordBlockedLeafReactivation(
                    ReactivationOutcomeTag(result.Outcome), treeTag, tenantTag);
                return true;
            }

            return false;
        }

        /// <summary>
        /// Whether another touch may be started: the host is not stopping and
        /// the pass is inside <see cref="ReactivationPassLaunchBudget"/>.
        /// </summary>
        public bool MayLaunch() =>
            !stoppingToken.IsCancellationRequested
            && scheduler._time.GetElapsedTime(startedAt) < ReactivationPassLaunchBudget;
    }

    /// <summary>
    /// Records a touch's terminal verdict on the tree's blocked observation
    /// (issue #3478).
    /// </summary>
    /// <remarks>
    /// Kept as the one place a verdict reaches the observation, so a later
    /// terminal kind (issue #3453) adds its tree-level bookkeeping here rather
    /// than at the call site. A latched-stale verdict is leaf-wide, so its leaf
    /// is remembered and the leaf's sibling pins are made terminal undriven.
    /// </remarks>
    private static BlockedConsumerObservation MarkTerminal(
        BlockedConsumerObservation observation,
        ReactivationTouchResult result)
    {
        if (result.Terminal == ReactivationTerminal.LatchedStale)
        {
            var leaves = observation.LatchedStaleLeaves ?? [];
            leaves.Add(result.Leaf);
            return observation with { AnyTerminal = true, LatchedStaleLeaves = leaves };
        }

        return observation with { AnyTerminal = true };
    }

    /// <summary>
    /// Reports, once per pass, a tree that stays blocked by leaves the sweep has
    /// stopped driving because they are latched stale (issue #3478).
    /// </summary>
    /// <remarks>
    /// <para>
    /// The replacement for the per-drive warning that used to fire on every
    /// cooldown. The sweep no longer acts on these leaves, so without this line
    /// a tree whose WAL is retained behind them would go quiet in the log while
    /// its bytes kept growing - the remedy stopping must not read as the problem
    /// stopping.
    /// </para>
    /// <para>
    /// A warning rather than an information line because it describes a tree
    /// whose WAL is retained and cannot be released without an operator; it is
    /// once per pass because a blocked tree is held at the cadence floor, which
    /// bounds it at that rate and no more.
    /// </para>
    /// </remarks>
    private void ReportLatchedStaleLeaves(string treeId, BlockedConsumerObservation observation)
    {
        if (observation.LatchedStaleLeaves is not { Count: > 0 } latched)
        {
            return;
        }

        logger.LogWarning(
            "WAL GC tree {Tree} is blocked by {LatchedStaleLeaves} latched stale leaves; activation cannot heal them, so the reactivation sweep no longer drives them. Their pins stay in the cursor floor so no WAL they need is trimmed, and the WAL stays retained until each leaf is rebuilt by an operator (issues #3478, #3454).",
            treeId,
            latched.Count);
    }

    /// <summary>
    /// Drops budgets for consumers the floor has stopped reporting, so an
    /// episode whose blockers rotate for a long time cannot grow the map
    /// without bound.
    /// </summary>
    /// <remarks>
    /// Only ever drops an entry with no live attempt state - never touched,
    /// never abandoned, never re-armed - so it cannot destroy the evidence that
    /// a heal is not working, which is the defect issue #2772 fixed. A consumer
    /// the sweep has acted on is retained for the life of the episode, and the
    /// whole map is dropped when the episode ends.
    /// </remarks>
    private static void PruneBlockedConsumerBudgets(
        Dictionary<string, ConsumerReactivationBudget> budgets,
        DateTimeOffset now)
    {
        if (budgets.Count <= LatticeWalGc.MaxReportedBlockingConsumers)
        {
            return;
        }

        foreach (var entry in budgets)
        {
            var budget = entry.Value;
            if (budget.Attempts == 0
                && budget.Cycles == 0
                && !budget.Abandoned
                && budget.LastAttempt is null
                && now - budget.LastObserved >= BlockedConsumerRetention)
            {
                budgets.Remove(entry.Key);
            }
        }
    }

    /// <summary>
    /// Warns, once per blocked episode, that a tree's cursor floor is blocked.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Throttled per episode and not per blocker identity (issue #2815). The
    /// per-identity form was no throttle at all for the population that needs
    /// one: a blocked tree is deliberately held at the cadence floor, so a tree
    /// whose reported blocker changes every pass emitted this at the floor rate
    /// indefinitely - roughly two a minute at stock defaults, for as long as the
    /// silo ran.
    /// </para>
    /// <para>
    /// <b>What the throttle gives up, and where it is paid back.</b> The
    /// warning's diagnostic value is that it names <i>which</i> consumer, so one
    /// line per episode loses the identity sequence. The sequence is not
    /// dropped, it is summarised: the episode carries a distinct-blocker count
    /// and the first and most recent identities, which
    /// <see cref="ReportBlockerChurn"/> reports when the episode ends and the
    /// unreachable-block escalation reports when it fires. A count with both
    /// ends of the sequence answers the three questions the sequence was being
    /// read for - is it churning, how wide, and which leaf do I open - whereas a
    /// bounded sample of the first few identities answers only the first and
    /// re-creates this same unbounded log in miniature as the bound is raised.
    /// </para>
    /// <para>
    /// <b>The category is in the message (issue #5570).</b> The blocked pin's
    /// state is classified first and named here with what clears it, because a
    /// host logging at warning level sees nothing else: the per-pin
    /// classification line is information-level and the state is otherwise only
    /// a metric. The common case on a freshly written estate is
    /// <see cref="WalGcBlockingPinState.NeverCheckpointed"/>, which is not a
    /// defect: live writes do not advance a leaf's checkpoint, so its block
    /// clears after its first WAL replay rather than never.
    /// </para>
    /// </remarks>
    private void WarnFloorBlocked(string treeId, string blockingConsumerId, WalGcBlockingPinState? pinState) =>
        logger.LogWarning(
            "WAL GC for tree {Tree} cannot reclaim: durable materialiser pin {Consumer} carries no usable offset, so the cursor floor is blocked and the WAL is retained until it clears. The pin's state is {PinState}: {PinStateRemedy} The consumer id embeds the owning leaf's grain id. Other leaves on this tree may also be blocked; a pass reports a bounded number of them, so an unreported leaf is not evidence of an unblocked one. This fires once for the whole blocked episode rather than once per reported blocker, so it naming one consumer is not evidence that only one was blocking; the distinct-blocker count and both ends of the sequence are reported when the episode escalates or ends.",
            treeId,
            blockingConsumerId,
            DescribeBlockingPinState(pinState),
            DescribeBlockingPinRemedy(pinState));

    /// <summary>
    /// Reports, once per repair episode, that the dormant floor-holder repair
    /// arm is driving a consumer on a tree whose cursor floor is usable
    /// (issue #3613).
    /// </summary>
    /// <remarks>
    /// The repair arm's counterpart to <see cref="WarnFloorBlocked"/>. That
    /// warning asserts a blocked floor and unbounded retention, both false on
    /// this arm, so this names what is true instead: the floor is usable but a
    /// dormant pin holds its partition's offset floor at a known offset. Reads
    /// the pin offset once per episode, best-effort; an unreadable offset or
    /// partition is reported as unknown rather than guessed.
    /// </remarks>
    private async Task ReportFloorHolderRepairAsync(string treeId, string consumerId)
    {
        var offset = await TryReadDurablePinOffsetAsync(treeId, consumerId).ConfigureAwait(false);
        var partition = TryResolveLeafGrainId(treeId, consumerId, out _, out var resolved)
            ? resolved.ToString(System.Globalization.CultureInfo.InvariantCulture)
            : "unknown";

        logger.LogInformation(
            "WAL GC is repairing dormant floor holders on tree {Tree}; the floor is usable but pinned by consumer {Consumer} at offset {Offset} on partition {Partition}, so WAL below that offset is retained until the holder's leaf advances its pin. This is reported once per repair episode; the number of holders driven is reported when the episode ends.",
            treeId,
            consumerId,
            offset is { } value ? value.ToString(System.Globalization.CultureInfo.InvariantCulture) : "unknown",
            partition);
    }

    /// <summary>
    /// Reads whether the WAL partition <paramref name="consumerId"/> pins is
    /// trimmed through - assigned at least one offset, retaining none - for the
    /// give-up warning of issue #6877, or <see langword="null"/> when it is not,
    /// when the id names no partition, or when the read faults.
    /// </summary>
    /// <remarks>
    /// Runs only when a budget is exhausted, so the two shard reads are off every
    /// hot path.
    /// </remarks>
    private async Task<(int Partition, long Head)?> TryReadTrimmedThroughPartitionAsync(
        string treeId, string consumerId, CancellationToken stoppingToken)
    {
        var factory = grainFactory;
        if (factory is null || !TryResolveLeafGrainId(treeId, consumerId, out _, out var partition))
        {
            return null;
        }

        try
        {
            var shard = factory.GetGrain<BPlusTree.Grains.IWalShardGrain>($"{treeId}/{partition}");
            if (await shard.GetLowestRetainedSequenceAsync(stoppingToken).ConfigureAwait(false) >= 0)
            {
                return null;
            }

            var head = await shard.GetNextSequenceAsync(stoppingToken).ConfigureAwait(false);
            return head > 0 ? (partition, head) : null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !stoppingToken.IsCancellationRequested)
        {
            logger.LogDebug(
                ex,
                "WAL GC could not read the retained range of the partition consumer {Consumer} pins on tree {Tree}; its give-up warning does not classify the partition.",
                consumerId,
                treeId);
            return null;
        }
    }

    /// <summary>
    /// Reports that the repair arm stopped driving a floor holder after its
    /// attempt budget, naming whether the holder's partition still retains any
    /// entries (issue #3613).
    /// </summary>
    /// <remarks>
    /// Runs only when a budget is exhausted, so the one retained-sequence read
    /// is off every hot path. An unreadable partition is reported as unknown.
    /// </remarks>
    private async Task ReportFloorHolderRepairAbandonedAsync(
        string treeId, string consumerId, ConsumerReactivationBudget budget, CancellationToken stoppingToken)
    {
        var retains = "unknown";
        var factory = grainFactory;
        if (factory is not null && TryResolveLeafGrainId(treeId, consumerId, out _, out var partition))
        {
            try
            {
                var lowest = await factory.GetGrain<BPlusTree.Grains.IWalShardGrain>($"{treeId}/{partition}")
                    .GetLowestRetainedSequenceAsync(stoppingToken)
                    .ConfigureAwait(false);
                retains = lowest >= 0 ? "retains entries" : "retains no entries";
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !stoppingToken.IsCancellationRequested)
            {
                logger.LogDebug(
                    ex,
                    "WAL GC could not read the retained range of the partition consumer {Consumer} pins on tree {Tree}; it is reported as unknown.",
                    consumerId,
                    treeId);
            }
        }

        logger.LogWarning(
            "WAL GC floor-holder repair of consumer {Consumer} on tree {Tree} did not advance after {Attempts} attempts. The tree's cursor floor reports usable, so this is not unbounded retention; the holder's partition {PartitionRetention}. The sweep will try again after {Backoff}.",
            consumerId,
            treeId,
            budget.Attempts,
            retains,
            RearmBackoff(budget.Cycles));
    }

    /// <summary>
    /// The metric-tag spelling of a blocked pin's state - the
    /// <see cref="BlockingPinStateTag"/> arm's value - or <c>unclassified</c>
    /// when this path did not classify it (issue #5570).
    /// </summary>
    internal static string DescribeBlockingPinState(WalGcBlockingPinState? pinState) =>
        pinState is { } state ? (string)BlockingPinStateTag(state).Value! : "unclassified";

    /// <summary>
    /// What clears a blocked pin in each state, for the blocked warning
    /// (issue #5570).
    /// </summary>
    internal static string DescribeBlockingPinRemedy(WalGcBlockingPinState? pinState) => pinState switch
    {
        WalGcBlockingPinState.NeverCheckpointed =>
            "the leaf holds rows but has never durably checkpointed this partition. Live writes do not advance a checkpoint, so the block clears after the leaf's first WAL replay - its coverage-lag timer's starvation drive, this sweep's reactivation, or its next activation - persists one and a snapshot covers it.",
        WalGcBlockingPinState.CheckpointedUncovered =>
            "the leaf has durably checkpointed this partition but no durable snapshot covers it yet, so the block clears when a snapshot capture lands.",
        WalGcBlockingPinState.CheckpointedCoverageUnknown =>
            "the leaf has durably checkpointed this partition and its coverage is not known here.",
        WalGcBlockingPinState.NoDurableState =>
            "the leaf has no durable state, so the pin is an orphan candidate for the orphan-pin sweep.",
        WalGcBlockingPinState.Orphaned =>
            "the leaf no longer exists, so the orphan-pin sweep retires the pin.",
        WalGcBlockingPinState.Unreadable =>
            "the leaf's durable state could not be read, so nothing is concluded from it.",
        _ => "it was not classified on this path.",
    };

    /// <summary>
    /// Reports the blocker churn an ending episode saw, which is where the
    /// identity sequence that <see cref="WarnFloorBlocked"/> no longer streams
    /// is paid back (issue #2815).
    /// </summary>
    /// <remarks>
    /// Silent on a single-blocker episode, because the warning already named
    /// that consumer and there is nothing the summary would add. Logged at
    /// information rather than warning: an episode that ends is a tree that
    /// recovered, and the condition it describes has already been alarmed on.
    /// </remarks>
    private void ReportBlockerChurn(string treeId, in BlockedConsumerObservation observation)
    {
        if (observation.DistinctBlockers <= 1)
        {
            return;
        }

        if (observation.FloorUsable)
        {
            // Issue #3613: the repair arm's episode is on a usable floor, so
            // "is no longer blocked" would describe a block that never existed.
            logger.LogInformation(
                "WAL GC floor-holder repair episode ended on tree {Tree} after {Elapsed}. The repair arm drove {DistinctBlockers} dormant floor-holding consumers during the episode, first {FirstConsumer} and most recently {Consumer}; the tree's cursor floor was usable throughout. The count is of admissions, so a consumer that rotated out for over an hour and returned is counted twice - read it as how widely the holders churned, never as a leaf inventory.",
                treeId,
                _time.GetUtcNow() - observation.EpisodeStarted,
                observation.DistinctBlockers,
                observation.FirstBlocker,
                observation.LatestBlocker);

            return;
        }

        logger.LogInformation(
            "WAL GC tree {Tree} is no longer blocked after {Elapsed}. Its cursor floor named {DistinctBlockers} blocking consumers during the episode, first {FirstConsumer} and most recently {Consumer}; the per-blocker warning is emitted once per episode, so this is where that rotation is reported rather than in the log stream throughout it. The count is of admissions, so a consumer that rotated out for over an hour and returned is counted twice - read it as how widely the blockers churned, never as a leaf inventory.",
            treeId,
            _time.GetUtcNow() - observation.EpisodeStarted,
            observation.DistinctBlockers,
            observation.FirstBlocker,
            observation.LatestBlocker);
    }

    /// <summary>
    /// Ends a tree's blocked episode, crediting a heal for every consumer the
    /// sweep touched during it.
    /// </summary>
    private void ClearBlockedObservation(
        string treeId,
        in KeyValuePair<string, object?> treeTag,
        in KeyValuePair<string, object?> tenantTag)
    {
        if (_blockedConsumers.Remove(treeId, out var observation))
        {
            ReportBlockerChurn(treeId, observation);
            CreditHealedConsumers(observation, treeTag, tenantTag);
        }
    }

    /// <summary>
    /// Records that the consumers this sweep reactivated have stopped blocking.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This is evidence that the sweep is achieving something, not proof that it
    /// caused the heal - an ordinary read or write could have touched the leaf
    /// first. Attributing precisely is not possible from here, and the useful
    /// question this answers is the coarse one: are reactivated leaves clearing
    /// at all, or is the sweep running without effect? A consumer that was never
    /// swept is not credited, so the ratio against <c>attempted</c> stays
    /// meaningful.
    /// </para>
    /// <para>
    /// <b>Why this waits for the floor to clear.</b> It used to credit the
    /// outgoing consumer each time the reported blocker changed, which read as
    /// "that one stopped blocking". It does not mean that: the floor skips
    /// consumers present in the live registry, so a leaf the sweep has just
    /// touched drops off the head of the queue precisely because it activated,
    /// and it returns when it deactivates still blocked. Crediting there counted
    /// one leaf many times and counted leaves that never healed at all. Deferred
    /// to the moment the cursor floor reports usable the claim is sound, because
    /// the floor is no longer blocked by anything, so every consumer swept
    /// during the episode has in fact stopped blocking. The ratio this feeds is
    /// documented as the measure of whether the sweep works, so an inflated
    /// numerator is worse than a missing one.
    /// </para>
    /// <para>
    /// <b>That moment is the floor clearing, not the observation retiring.</b>
    /// Those were the same event until the dormant floor-holder repair began
    /// retaining the observation past the clear as its own rate limiter, at
    /// which point crediting at the retirement made the counter unreachable for
    /// any tree over its byte ceiling - the population it exists to measure
    /// (issue #3175). The credit now fires on the floor-state transition and
    /// <see cref="ConsumerReactivationBudget.HealCredited"/> carries the
    /// idempotence the shared event used to provide, so a consumer is still
    /// credited at most once per episode however many times this runs.
    /// </para>
    /// <para>
    /// <b>A consumer that owes an offset advance is not credited.</b> The heal
    /// this counts is "the leaf stopped blocking", inferred from the floor
    /// becoming usable. For a consumer admitted on the offset axis that
    /// inference does not hold: it was admitted <i>because</i> its pin was
    /// usable and on the floor, so the floor reporting usable is the condition
    /// it was admitted under rather than evidence it left. Its drive answers the
    /// question directly by reading the pin either side, and while that answer
    /// is "it did not move" the credit is withheld (issue #3185) - which returns
    /// it to the ordinary eligible pool under the unchanged cooldown, never to
    /// an immediate retry.
    /// </para>
    /// <para>
    /// <b>Nor is a terminal consumer.</b> The sweep stopped driving it (issue
    /// #3478), so a floor that later clears was cleared by something else - an
    /// operator rebuild of a latched leaf - and crediting it would inflate the
    /// ratio.
    /// </para>
    /// </remarks>
    private void CreditHealedConsumers(
        BlockedConsumerObservation observation,
        in KeyValuePair<string, object?> treeTag,
        in KeyValuePair<string, object?> tenantTag)
    {
        List<string>? credited = null;

        foreach (var (consumerId, budget) in observation.Budgets)
        {
            if (budget.Attempts > 0 && !budget.Abandoned && !budget.HealCredited
                && !budget.OffsetAdvanceOwed
                && budget.Terminal == ReactivationTerminal.None)
            {
                // A heal here is recorded only. It no longer shortens any other
                // consumer's re-arm backoff (issue #3605): a capture completing
                // on one leaf says nothing about why another consumer's touches
                // were futile.
                //
                // A consumer re-armed after abandonment is creditable here
                // again, because the re-arm clears Abandoned: its budget is
                // live, and if it stops blocking it healed in exactly the sense
                // this counter means.
                RecordBlockedLeafReactivation(
                    LatticeMetrics.BlockedLeafReactivationHealed, treeTag, tenantTag);
                (credited ??= []).Add(consumerId);
            }
        }

        if (credited is null)
        {
            return;
        }

        // Written back after the walk rather than during it, because the budget
        // is a record struct and the enumerator would be invalidated by an
        // in-place assignment. The dictionary instance is the one the
        // observation in _blockedConsumers holds, so this marks the live state.
        foreach (var consumerId in credited)
        {
            observation.Budgets[consumerId] =
                observation.Budgets[consumerId] with { HealCredited = true };
        }
    }

    /// <summary>
    /// Restores an abandoned consumer's attempt budget once its backoff has
    /// elapsed, or returns <see langword="null"/> while it has not.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The budget is <b>restored, not widened</b>: a new cycle buys the same
    /// <see cref="MaxReactivationAttempts"/> touches at the same cooldown as
    /// the first, so the sweep's cost per cycle is unchanged and only the gap
    /// between cycles grows.
    /// </para>
    /// <para>
    /// The wait is elapsed time with the escalating backoff of
    /// <see cref="RearmBackoff"/> (issue #2783): a bare timer, the weakest
    /// acceptable signal, but strictly better than never retrying. A heal on
    /// some other leaf used to collapse it to
    /// <see cref="ReactivationRearmMinBackoff"/>; it no longer does (issue
    /// #3605), because that evidence is about the other leaf, and on a busy
    /// estate it arrived every cycle, so the escalation never took effect and a
    /// consumer whose touches can never succeed re-armed every 15 minutes.
    /// </para>
    /// <para>
    /// <see cref="ConsumerReactivationBudget.Refunds"/> resets with the cycle,
    /// so each cycle gets its own refund allowance. A restored budget is
    /// spendable on the caller's very next gate rather than after a further
    /// cooldown, which holds because
    /// <see cref="ReactivationRearmMinBackoff"/> is not shorter than
    /// <see cref="ReactivationRetryCooldown"/> - not because anything clears the
    /// cooldown stamp, which lives on the observation and is untouched here.
    /// </para>
    /// </remarks>
    private ConsumerReactivationBudget? TryRearm(ConsumerReactivationBudget budget, DateTimeOffset now)
    {
        if (budget.AbandonedAt is not { } abandonedAt)
        {
            return null;
        }

        if (now - abandonedAt < RearmBackoff(budget.Cycles))
        {
            return null;
        }

        return budget with
        {
            Attempts = 0,
            Abandoned = false,
            AbandonedAt = null,
            Refunds = 0,
            Cycles = budget.Cycles + 1,
        };
    }

    /// <summary>
    /// The backoff a consumer serves before its <paramref name="cycles"/>'th
    /// re-arm: <see cref="ReactivationRearmBaseBackoff"/> doubling per cycle
    /// and saturating at <see cref="ReactivationRearmMaxBackoff"/>, never
    /// shorter than <see cref="ReactivationRearmMinBackoff"/>.
    /// </summary>
    private static TimeSpan RearmBackoff(int cycles)
    {
        var ticks = ReactivationRearmBaseBackoff.Ticks;
        var ceiling = ReactivationRearmMaxBackoff.Ticks;

        for (var i = 0; i < cycles && ticks < ceiling; i++)
        {
            ticks *= 2;
        }

        ticks = Math.Max(ticks, ReactivationRearmMinBackoff.Ticks);
        return ticks >= ceiling ? ReactivationRearmMaxBackoff : TimeSpan.FromTicks(ticks);
    }

    /// <summary>
    /// The single site that writes
    /// <see cref="LatticeMetrics.WalGcBlockedLeafReactivations"/>.
    /// </summary>
    /// <remarks>
    /// Both the real emissions and the zero primes route through here, so a
    /// primed series and the emission it anticipates carry an identical tag set
    /// by construction rather than by inspection. A prime whose tags differ
    /// from its emission is worse than no prime at all: it mints a second
    /// series that is permanently zero while the one a reader queries stays
    /// absent, so the absence the prime exists to remove survives behind a
    /// series that looks like it answers the question.
    /// </remarks>
    private static void RecordBlockedLeafReactivation(
        KeyValuePair<string, object?> outcome,
        in KeyValuePair<string, object?> treeTag,
        in KeyValuePair<string, object?> tenantTag,
        long delta = 1) =>
        LatticeMetrics.WalGcBlockedLeafReactivations.Add(delta, treeTag, outcome, tenantTag);

    /// <summary>
    /// Every member of <see cref="WalGcBlockingPinState"/>, walked when priming
    /// <see cref="LatticeMetrics.WalGcBlockingPinStates"/> so the priming is
    /// exhaustive by construction rather than by anyone remembering to extend a
    /// list. A member added later is primed without a code change here, and if
    /// it has no arm the mapping throws on the first pass instead of reporting
    /// an uncounted state as a measured zero (the failure mode issue #2938
    /// found three times over on the sibling instrument).
    /// </summary>
    private static readonly WalGcBlockingPinState[] AllBlockingPinStates =
        Enum.GetValues<WalGcBlockingPinState>();

    /// <summary>
    /// Maps a classified blocking-pin state onto the
    /// <see cref="LatticeMetrics.WalGcBlockingPinStates"/> arm that names it.
    /// </summary>
    /// <remarks>
    /// Throws on an unmapped member rather than falling back to a catch-all.
    /// A catch-all would let a newly added state be counted under an existing
    /// arm, which on this instrument is worse than not counting it at all: every
    /// arm here is read as evidence about whether a block is repairable, and a
    /// misfiled state is a wrong answer rather than a missing one.
    /// </remarks>
    internal static KeyValuePair<string, object?> BlockingPinStateTag(WalGcBlockingPinState state) =>
        state switch
        {
            WalGcBlockingPinState.CheckpointedUncovered => LatticeMetrics.BlockingPinCheckpointedUncovered,
            WalGcBlockingPinState.NeverCheckpointed => LatticeMetrics.BlockingPinNeverCheckpointed,
            WalGcBlockingPinState.NoDurableState => LatticeMetrics.BlockingPinNoDurableState,
            WalGcBlockingPinState.Unreadable => LatticeMetrics.BlockingPinUnreadable,
            WalGcBlockingPinState.Orphaned => LatticeMetrics.BlockingPinOrphaned,
            WalGcBlockingPinState.CheckpointedCoverageUnknown =>
                LatticeMetrics.BlockingPinCheckpointedCoverageUnknown,
            _ => throw new ArgumentOutOfRangeException(
                nameof(state),
                state,
                "No " + LatticeMetrics.WalGcBlockingPinStatesName + " arm is armed for this blocking-pin state. "
                    + "Add one rather than letting the state be counted under another arm: every arm on this "
                    + "instrument is read as evidence about whether a block is repairable, so a misfiled state "
                    + "is a wrong answer rather than a missing one."),
        };

    /// <summary>
    /// Records one classified blocking consumer against
    /// <see cref="LatticeMetrics.WalGcBlockingPinStates"/>.
    /// </summary>
    private static void RecordBlockingPinState(
        WalGcBlockingPinState state,
        string partition,
        in KeyValuePair<string, object?> treeTag,
        in KeyValuePair<string, object?> tenantTag,
        long delta = 1) =>
        LatticeMetrics.WalGcBlockingPinStates.Add(
            delta,
            treeTag,
            new KeyValuePair<string, object?>(LatticeMetrics.TagPartition, partition),
            BlockingPinStateTag(state),
            tenantTag);

    /// <summary>
    /// Zero-primes every <see cref="LatticeMetrics.WalGcBlockingPinStates"/>
    /// arm for one <c>(tree, partition)</c>.
    /// </summary>
    private static void PrimeBlockingPinStates(
        string partition,
        in KeyValuePair<string, object?> treeTag,
        in KeyValuePair<string, object?> tenantTag)
    {
        for (var i = 0; i < AllBlockingPinStates.Length; i++)
        {
            RecordBlockingPinState(AllBlockingPinStates[i], partition, treeTag, tenantTag, 0);
        }
    }

    /// <summary>
    /// Records one floor-holder candidate classified
    /// <see cref="WalGcBlockingPinState.CheckpointedCoverageUnknown"/> against
    /// <see cref="LatticeMetrics.WalGcCoverageUnknownPinOffset"/>, under the arm
    /// naming whether it carried a usable durable offset (issue #3199).
    /// </summary>
    /// <remarks>
    /// <para>
    /// <paramref name="offsetUsable"/> is the same <c>offset &lt; 0</c> test the
    /// sweep already applied when it routed this candidate into one of the two
    /// sample lists. Nothing is re-derived and no storage is read; the bit was
    /// computed and then discarded, and this records it.
    /// </para>
    /// </remarks>
    private static void RecordCoverageUnknownPinOffset(
        bool offsetUsable,
        string partition,
        in KeyValuePair<string, object?> treeTag,
        in KeyValuePair<string, object?> tenantTag,
        long delta = 1) =>
        LatticeMetrics.WalGcCoverageUnknownPinOffset.Add(
            delta,
            treeTag,
            new KeyValuePair<string, object?>(LatticeMetrics.TagPartition, partition),
            offsetUsable
                ? LatticeMetrics.CoverageUnknownOffsetUsable
                : LatticeMetrics.CoverageUnknownOffsetAbsent,
            tenantTag);

    /// <summary>
    /// Zero-primes both
    /// <see cref="LatticeMetrics.WalGcCoverageUnknownPinOffset"/> arms for one
    /// <c>(tree, partition)</c>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Called on every floor-holder classification, not only the ones that
    /// resolve to <see cref="WalGcBlockingPinState.CheckpointedCoverageUnknown"/>.
    /// The instrument exists to answer whether the <c>offset_absent</c> slice is
    /// empty (issue #3199), and an unprimed zero cannot distinguish "no
    /// candidate lacked an offset" from "nothing was ever classified here" - the
    /// precise ambiguity that let issue #3158 hide on the one tree its
    /// classifier existed to diagnose.
    /// </para>
    /// </remarks>
    private static void PrimeCoverageUnknownPinOffsets(
        string partition,
        in KeyValuePair<string, object?> treeTag,
        in KeyValuePair<string, object?> tenantTag)
    {
        RecordCoverageUnknownPinOffset(true, partition, treeTag, tenantTag, 0);
        RecordCoverageUnknownPinOffset(false, partition, treeTag, tenantTag, 0);
    }

    /// <summary>
    /// Records one floor-holder candidate classified
    /// <see cref="WalGcBlockingPinState.NeverCheckpointed"/> against
    /// <see cref="LatticeMetrics.WalGcNeverCheckpointedPinOffset"/>, under the
    /// arm naming whether it carried a usable durable offset (issue #4198).
    /// </summary>
    /// <remarks>
    /// <para>
    /// <paramref name="offsetUsable"/> is the same <c>offset &lt; 0</c> test the
    /// sweep already applied when it routed this candidate into one of the two
    /// sample lists. Nothing is re-derived and no storage is read; the bit was
    /// computed and then discarded, and this records it. Exactly the shape of
    /// <see cref="RecordCoverageUnknownPinOffset"/>, deliberately, because the
    /// two instruments answer the same question about neighbouring states and a
    /// reader should need no second idiom.
    /// </para>
    /// </remarks>
    private static void RecordNeverCheckpointedPinOffset(
        bool offsetUsable,
        string partition,
        in KeyValuePair<string, object?> treeTag,
        in KeyValuePair<string, object?> tenantTag,
        long delta = 1) =>
        LatticeMetrics.WalGcNeverCheckpointedPinOffset.Add(
            delta,
            treeTag,
            new KeyValuePair<string, object?>(LatticeMetrics.TagPartition, partition),
            offsetUsable
                ? LatticeMetrics.NeverCheckpointedOffsetUsable
                : LatticeMetrics.NeverCheckpointedOffsetAbsent,
            tenantTag);

    /// <summary>
    /// Zero-primes both
    /// <see cref="LatticeMetrics.WalGcNeverCheckpointedPinOffset"/> arms for one
    /// <c>(tree, partition)</c>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Called on every floor-holder classification, not only the ones that
    /// resolve to <see cref="WalGcBlockingPinState.NeverCheckpointed"/>. The
    /// instrument exists to answer whether the <c>offset_usable</c> slice is
    /// empty (issue #4198) - that slice being the permanent-wedge shape - and an
    /// unprimed zero cannot distinguish "no candidate carried an offset" from
    /// "nothing was ever classified here". The polarity differs from
    /// <see cref="PrimeCoverageUnknownPinOffsets"/>, whose question is about its
    /// <c>offset_absent</c> slice, but the requirement is identical and so is
    /// the remedy.
    /// </para>
    /// <para>
    /// Also called once per evaluated tree at
    /// <see cref="LatticeMetrics.PartitionNone"/> (issue #4227), so a tree whose
    /// passes never reach the floor-holder classifier still publishes a measured
    /// zero rather than no series at all.
    /// </para>
    /// </remarks>
    private static void PrimeNeverCheckpointedPinOffsets(
        string partition,
        in KeyValuePair<string, object?> treeTag,
        in KeyValuePair<string, object?> tenantTag)
    {
        RecordNeverCheckpointedPinOffset(true, partition, treeTag, tenantTag, 0);
        RecordNeverCheckpointedPinOffset(false, partition, treeTag, tenantTag, 0);
    }

    /// <summary>
    /// Maps a leaf's starvation-drive verdict onto the
    /// <see cref="LatticeMetrics.WalGcBlockedLeafReactivations"/> outcome arm
    /// that names it (issue #2692 Half B).
    /// </summary>
    /// <remarks>
    /// <para>
    /// The unmapped verdict throws rather than falling back to a catch-all,
    /// matching <see cref="ReactivationOutcomeTag"/> and for the reason issue
    /// #2938 established: a verdict nobody has classified must not be folded
    /// into a neighbouring bucket, because that produces a plausible wrong
    /// number in exactly the place a reader trusts one.
    /// </para>
    /// <para>
    /// This replaced a <c>_ =&gt; drove_not_driven</c> fallback, whose stated
    /// justification was that an unrecognised verdict must not read as a repair.
    /// That is true and insufficient. A catch-all also makes the omission
    /// undetectable: a member added without a case here would be absorbed
    /// silently, the mapping would stay total, and no reflection gate could
    /// distinguish a classified verdict from an unclassified one. Throwing
    /// converts a silent miscount into a first-pass failure, which is the only
    /// form in which the omission is observable at all.
    /// </para>
    /// <para>
    /// Internal rather than private so
    /// <c>LatticeWalGcSchedulerCadenceTests.StarvationDriveOutcomeArming</c> can
    /// drive it for every declared member.
    /// </para>
    /// </remarks>
    internal static KeyValuePair<string, object?> DriveOutcomeTag(LeafStarvationDriveOutcome outcome)
        => outcome switch
        {
            LeafStarvationDriveOutcome.NotDriven => LatticeMetrics.BlockedLeafReactivationDroveNotDriven,
            LeafStarvationDriveOutcome.Lifted => LatticeMetrics.BlockedLeafReactivationDroveLifted,
            LeafStarvationDriveOutcome.NoAdvance => LatticeMetrics.BlockedLeafReactivationDroveNoAdvance,
            LeafStarvationDriveOutcome.MemoryRefused => LatticeMetrics.BlockedLeafReactivationDroveMemoryRefused,
            LeafStarvationDriveOutcome.AlreadyDriving => LatticeMetrics.BlockedLeafReactivationDroveAlreadyDriving,
            LeafStarvationDriveOutcome.TimedOut => LatticeMetrics.BlockedLeafReactivationDroveTimedOut,
            LeafStarvationDriveOutcome.AdmissionRefused => LatticeMetrics.BlockedLeafReactivationDroveAdmissionRefused,
            _ => throw new ArgumentOutOfRangeException(
                nameof(outcome),
                outcome,
                "Every starvation-drive verdict must have a metric arm; an unmapped one would report as a structural zero indistinguishable from a measured one (issue #2692)."),
        };

    /// <summary>
    /// Every declared starvation-drive verdict, cached once.
    /// </summary>
    /// <remarks>
    /// Cached because the priming path walks it once per tree and
    /// <see cref="Enum.GetValues{TEnum}"/> allocates a fresh array on each call.
    /// Derived from the enum rather than written out, so it cannot fall behind
    /// the type it describes.
    /// </remarks>
    private static readonly LeafStarvationDriveOutcome[] AllStarvationDriveOutcomes =
        Enum.GetValues<LeafStarvationDriveOutcome>();

    /// <summary>
    /// Resolves a blocking consumer id back to its owning leaf and drives its
    /// WAL replay forward, so the leaf advances its persisted checkpoint and
    /// stamps snapshot coverage even when it is already active.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Best-effort by design. A failure here retains WAL, which is the safe
    /// direction - the block simply persists, exactly as it did before this
    /// path existed - so a fault is logged and the pass continues rather than
    /// failing the collection of every other tree.
    /// </para>
    /// <para>
    /// <b>Why this is no longer a read-only touch (issue #2692 Half B).</b> It
    /// used to call <c>GetTreeIdAsync</c>, on the reasoning that "the work is
    /// done by activation, not by the call". That reasoning is sound for a
    /// <i>dormant</i> leaf and is precisely the defect for a live one: the
    /// per-partition checkpoint advance is reached from one call site in the
    /// whole solution, inside <c>OnActivateAsync</c>, so for an already-active
    /// leaf it is not merely unlikely to run, it is unreachable. The touch
    /// returned promptly, replayed nothing, and was recorded as
    /// <see cref="ReactivationOutcome.Completed"/> - a value nothing inspected.
    /// The sweep was therefore not failing loudly, it was succeeding vacuously,
    /// and the leaf was re-selected on every cooldown forever.
    /// </para>
    /// </remarks>
    /// <param name="requireOffsetAdvance">
    /// When true, grade this drive on <paramref name="blockingConsumerId"/>'s
    /// own durable pin offset advancing rather than on the leaf's verdict
    /// (issue #3185).
    /// </param>
    /// <param name="blockingConsumerId">The consumer preventing trimming and selected for reactivation.</param>
    /// <param name="stoppingToken">The scheduler shutdown token.</param>
    /// <param name="tenantTag">The tenant metric tag.</param>
    /// <param name="treeId">The tree whose blocking consumers are being processed.</param>
    /// <param name="treeTag">The tree metric tag.</param>
    private async Task<ReactivationTouchResult> TryReactivateBlockedLeafAsync(
        string treeId,
        string blockingConsumerId,
        KeyValuePair<string, object?> treeTag,
        KeyValuePair<string, object?> tenantTag,
        bool requireOffsetAdvance,
        CancellationToken stoppingToken)
    {
        var factory = grainFactory;
        if (factory is null || !TryResolveLeafGrainId(treeId, blockingConsumerId, out var leafGrainId))
        {
            // Not refundable. An id that does not resolve is a permanent
            // property of the id, so it would resolve to nothing again on every
            // retry - refunding it would produce an unbounded attempted counter
            // with no touches behind it.
            return new ReactivationTouchResult(ReactivationOutcome.Unresolvable, OffsetAdvanceOwed: false);
        }

        try
        {
            // Read the pin the admission was granted against, before the drive
            // moves anything (issue #3185). Deliberately this consumer's own
            // durable offset and not the leaf's: the consumer id carries the
            // partition, and it is one partition's pin that holds the floor,
            // whereas every input to the leaf's own verdict is leaf-wide.
            var preOffset = requireOffsetAdvance
                ? await TryReadDurablePinOffsetAsync(treeId, blockingConsumerId).ConfigureAwait(false)
                : null;

            // Drive the leaf's replay rather than merely touching it. A
            // read-only call is enough ONLY for a dormant leaf; a resident one
            // answers it immediately and replays nothing, which is the whole of
            // issue #2692 Half B. The drive is [AlwaysInterleave] and takes a
            // permit from the same per-silo replay gate an activation replay
            // takes one from, so it neither blocks the leaf's foreground traffic
            // nor escapes the concurrency bound.
            var leaf = factory.GetGrain<IBPlusLeafGrain>(leafGrainId);

            // Issue #3599: the permit-free first tier. A floor holder whose pin
            // froze below its persisted checkpoint is owed only the drive's
            // TAIL - flush, capture, publish - not its replay, and the replay is
            // the part that takes a permit from the per-silo gate. So bank first,
            // grade it on the same #3185 offset axis, and escalate to the drive
            // only when this consumer's pin did not move. A bank that faults is
            // not a verdict on the leaf: it falls through to the drive exactly
            // as a bank that moved nothing does. Gated on a readable pre-offset
            // because without one no lift can be proven, and an unprovable lift
            // must not suppress the drive (fail closed, as the grading below).
            //
            // Issue #3649: a lift is graded against the partition head, not
            // against zero. A dormant leaf can only bank up to its persisted
            // checkpoint, which may be thousands of entries behind the head, so
            // a lift of a few entries still leaves it holding the floor. Such a
            // lift escalates to the drive on this same pass, and the drive is
            // then graded from the banked offset, so the bank's own lift is
            // never credited to the drive (issue #3185).
            if (preOffset is { } bankBefore)
            {
                var bank = await TryBankDurablePinAsync(leaf, treeId, blockingConsumerId, bankBefore, stoppingToken)
                    .ConfigureAwait(false);
                if (bank.ReachedHead)
                {
                    RecordBlockedLeafReactivation(
                        DriveOutcomeTag(LeafStarvationDriveOutcome.Lifted), treeTag, tenantTag);
                    return new ReactivationTouchResult(ReactivationOutcome.Completed, OffsetAdvanceOwed: false);
                }

                if (bank.PostOffset is { } bankedOffset && bankedOffset > bankBefore)
                {
                    preOffset = bankedOffset;
                }
            }

            var drive = await leaf.DriveStarvedCheckpointAsync().ConfigureAwait(false);

            // The leaf's silo had no immediate replay capacity for the drive
            // (issue #3761). Reported as a verdict rather than raised, which is
            // the same refusal the saturation catch below classifies for a silo
            // on an earlier build: back-pressure, not a fault, never charged
            // against the consumer's budget, and not graded on the offset axis
            // because nothing was replayed.
            if (drive == LeafStarvationDriveOutcome.AdmissionRefused)
            {
                RecordBlockedLeafReactivation(DriveOutcomeTag(drive), treeTag, tenantTag);
                logger.LogDebug(
                    "WAL GC could not drive leaf {Leaf} on tree {Tree} for blocking pin {Consumer}: the drive was refused admission to the WAL replay gate before anything was replayed (the GC share had no immediate capacity). The touch is not charged against the consumer's attempt budget, and the consumer is retried after a short delay.",
                    leafGrainId,
                    treeId,
                    blockingConsumerId);

                return new ReactivationTouchResult(ReactivationOutcome.AdmissionRefused, requireOffsetAdvance);
            }

            // Grade the drive on the axis its admission was granted on (issue
            // #3185). The leaf's own verdict is not wrong, it is answering a
            // different question: Lifted means the leaf's pins are USABLE, and
            // all three of its inputs are leaf-wide - any partition's advance,
            // every partition's coverage, the leaf's empty-WAL releases. A
            // consumer admitted by the #3178 clause was admitted precisely for
            // holding a usable pin, on one partition, sitting on the floor, so
            // that verdict can be honestly true of the leaf while this pin has
            // not moved a byte. The published pin is min(checkpoint, covered),
            // so even a genuine advance of this partition's checkpoint does not
            // entail that the quantity the floor is computed from moved.
            //
            // This grades the drive; it does not explain it. A pin that does not
            // advance under a drive reporting leaf-wide success may have nothing
            // left to replay, may not be reached before the leaf tears down, or
            // may advance without persisting - and telling those apart is what
            // this arm makes possible rather than what it asserts. Read
            // no_advance as "driving did not move this floor holder", and a
            // consumer that reaches abandoned on this arm as one driving is
            // provably unable to help.
            //
            // Fail-closed on an unreadable offset either side: not being able to
            // prove the pin moved is treated as it not having moved, because the
            // cost of the wrong answer is asymmetric. A false 'did not advance'
            // costs a retry under an unchanged cooldown; a false 'advanced' is
            // the bug being fixed, and it is permanent.
            //
            // Cost: two extra pin reads per graded drive, and they are the
            // measurement - there is no cheaper source for a durable pin offset
            // than the grain that owns it. Bounded on both axes: at most
            // MaxReactivationTouchesPerPass drives per pass, and each consumer
            // is re-driven no sooner than ReactivationRetryCooldown. Against a
            // drive that replays the WAL forward and stamps snapshot coverage,
            // two key reads do not register.
            var recorded = drive;
            var offsetAdvanceOwed = false;
            if (requireOffsetAdvance)
            {
                var postOffset = await TryReadDurablePinOffsetAsync(treeId, blockingConsumerId)
                    .ConfigureAwait(false);
                var advanced = preOffset is { } before && postOffset is { } after && after > before;
                offsetAdvanceOwed = !advanced;

                // Only ever downgrades the success arm. NotDriven, TimedOut,
                // MemoryRefused and AlreadyDriving each report something the
                // leaf knows and this read does not, and folding them into
                // no_advance would destroy exactly the distinctions the arms
                // exist to draw - NotDriven in particular gates orphan
                // retirement below.
                if (!advanced && drive == LeafStarvationDriveOutcome.Lifted)
                {
                    recorded = LeafStarvationDriveOutcome.NoAdvance;
                }

                _floorHolderRepairLogger.LogInformation(
                    "WAL GC drove leaf {Leaf} on tree {Tree} for floor-holding pin {Consumer} and graded it on the offset axis: the leaf reported {Drive}, and this consumer's own durable pin offset went from {PinOffsetBefore} to {PinOffsetAfter}, recorded as {Recorded}. The leaf's verdict is leaf-wide and reports its pins usable rather than moved, so only this pin advancing is evidence its partition offset floor can move. A drive that does not advance it withholds the heal credit and stays eligible under the unchanged retry cooldown until its budget is spent and it is reported abandoned (issue #3185).",
                    leafGrainId,
                    treeId,
                    blockingConsumerId,
                    drive,
                    preOffset,
                    postOffset,
                    recorded);
            }

            // Record what the drive actually achieved, per leaf. 'attempted' is
            // the cost series and says only that a call was issued; these five
            // arms partition what came of it. Without them a sweep that repairs
            // nothing is indistinguishable from one that repairs every leaf it
            // reaches while the tree stays blocked for an unrelated reason.
            RecordBlockedLeafReactivation(DriveOutcomeTag(recorded), treeTag, tenantTag);

            if (!requireOffsetAdvance)
            {
                logger.LogInformation(
                    "WAL GC drove leaf {Leaf} on tree {Tree} to clear a blocking durable materialiser pin ({Consumer}); the drive replays the WAL forward and stamps snapshot coverage, and reported {Drive}. Only 'Lifted' means the leaf's pins are now usable - on this arm the pin was at the blocking sentinel, so becoming usable is the objective.",
                    leafGrainId,
                    treeId,
                    blockingConsumerId,
                    drive);
            }

            // NotDriven means the leaf has no tree id bound, which proves its
            // durable state was cleared after the pin was registered - a
            // reclaimed or purged leaf whose pin was left behind (issue #3101).
            // Registration is birth-gated on a persisted tree id, so this cannot
            // be a leaf that is merely not born yet, and retrying can never bind
            // a tree id to a leaf that has been reclaimed. Retire the orphan
            // instead of spending the budget on it forever; that same proof is
            // what makes retirement safe, because the pin cannot be protecting
            // WAL a live leaf still needs.
            if (drive == LeafStarvationDriveOutcome.NotDriven)
            {
                await RetireOrphanedPinAsync(treeId, blockingConsumerId, treeTag, tenantTag).ConfigureAwait(false);
                return new ReactivationTouchResult(ReactivationOutcome.Orphaned, offsetAdvanceOwed);
            }

            // A timed-out drive is not charged (issue #6007). Its pin offset is
            // read so consecutive stalls can tell a slow drive that is still
            // moving the pin from one that is not; an unreadable offset counts as
            // no progress. The read is bounded by StallPinReadBudget rather than
            // left to the response timeout, so the storage stall that timed the
            // drive out cannot also hold the touch for a second full timeout.
            if (drive == LeafStarvationDriveOutcome.TimedOut)
            {
                long? stallPinOffset;
                try
                {
                    stallPinOffset = await Bounded(
                            TryReadDurablePinOffsetAsync(treeId, blockingConsumerId),
                            StallPinReadBudget,
                            stoppingToken)
                        .ConfigureAwait(false);
                }
                catch (TimeoutException)
                {
                    stallPinOffset = null;
                }

                return new ReactivationTouchResult(
                    ReactivationOutcome.StorageStalled, offsetAdvanceOwed, StallPinOffset: stallPinOffset);
            }

            return new ReactivationTouchResult(ReactivationOutcome.Completed, offsetAdvanceOwed);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            throw;
        }
        catch (TimeoutException ex) when (ex is not ILatticeDomainFault)
        {
            // The probe did not return in time. Reported separately from a
            // fault because it means the opposite thing about the leaf: the
            // activation request was delivered and is very probably still in
            // flight - a caller-side timeout does not cancel the callee - so
            // this is the signature of the stuck activation the sweep exists to
            // clear, not a sign the touch was misdirected.
            //
            // Stated plainly because a reader will otherwise conclude the sweep
            // failed here: this arm advancing while 'healed' stays flat is
            // evidence that reactivation-by-grain-call cannot reach the leaves
            // that need it, which is a finding about the REMEDY and not about
            // the tree. That distinction is unavailable while a timeout is
            // folded into 'attempted'. A typed domain timeout is a callee
            // verdict, not evidence of a still-running activation; the fault
            // arm below preserves its diagnosis and the same bounded cooldown.
            logger.LogWarning(
                ex,
                "WAL GC could not confirm reactivation of leaf {Leaf} on tree {Tree} to clear blocking pin {Consumer} within the cluster response timeout; the activation request was delivered and may still be running, so this is not evidence the touch was wasted. The tree stays blocked and the attempt is retried after the cooldown.",
                leafGrainId,
                treeId,
                blockingConsumerId);

            return new ReactivationTouchResult(ReactivationOutcome.Undelivered, requireOffsetAdvance);
        }
        catch (LeafProjectionStaleException ex)
        {
            // The leaf's projection is latched stale (issue #3451): the leaf is
            // live and reached, and it refuses the drive with a persisted
            // verdict that only an operator rebuild clears (issue #3454). This
            // is the one fault that is evidence about the LEAF rather than the
            // silo, so it must not reach the refundable Faulted arm below -
            // there it was refunded, charged, abandoned and re-armed, and the
            // same leaf was re-driven on every cooldown for the life of the
            // process (issue #3478). Terminal instead; logged at information
            // because the tree-level warning is emitted once per pass by
            // ReportLatchedStaleLeaves, and a per-drive warning is exactly the
            // noise this fixes.
            logger.LogInformation(
                ex,
                "WAL GC found leaf {Leaf} on tree {Tree} latched stale while driving it to clear blocking pin {Consumer}; activation cannot heal it, so the sweep stops driving this leaf. Its pins are kept, so they still hold the cursor floor and no WAL it needs is trimmed; an operator rebuild of the leaf is required (issue #3454).",
                leafGrainId,
                treeId,
                blockingConsumerId);

            return new ReactivationTouchResult(
                ReactivationOutcome.LatchedStale,
                requireOffsetAdvance,
                ReactivationTerminal.LatchedStale,
                leafGrainId);
        }
        catch (Exception ex) when (BPlusTree.Grains.ShardActivationRetry.IsRetryableSaturation(ex))
        {
            // The leaf's silo refused the drive admission to its WAL replay
            // gate before replaying anything (issue #3575): the gate's
            // non-queueing GC share was full, or the leaf's activation was
            // refused a place in the permit queue. That is back-pressure, not a
            // fault, and it says nothing about the leaf, so it must not reach
            // the Faulted arm below. There it was logged with a stack on every
            // refusal, spent the budget, and ended in a give-up that blamed the
            // leaf's snapshot capture, which never ran. Logged without the
            // exception, at Debug, because it is expected under load and is
            // counted on its own arm.
            logger.LogDebug(
                "WAL GC could not drive leaf {Leaf} on tree {Tree} for blocking pin {Consumer}: the drive was refused admission to the WAL replay gate before anything was replayed ({Refusal}). The touch is not charged against the consumer's attempt budget, and the consumer is retried after a short delay.",
                leafGrainId,
                treeId,
                blockingConsumerId,
                DescribeSaturation(ex));

            return new ReactivationTouchResult(ReactivationOutcome.AdmissionRefused, requireOffsetAdvance);
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                ex,
                "WAL GC could not reactivate leaf {Leaf} on tree {Tree} to clear blocking pin {Consumer}; the tree stays blocked and the attempt is retried after the cooldown.",
                leafGrainId,
                treeId,
                blockingConsumerId);

            return new ReactivationTouchResult(ReactivationOutcome.Faulted, requireOffsetAdvance);
        }
    }

    /// <summary>
    /// One reactivation touch's outcome, together with whether it left the
    /// consumer owing an offset advance (issue #3185).
    /// </summary>
    /// <param name="Outcome">What became of the touch, on the axis the counters partition.</param>
    /// <param name="OffsetAdvanceOwed">
    /// Whether the touch was graded on the offset axis and failed to move the
    /// consumer's own durable pin offset. Always false for a caller that did not
    /// ask for that grading, and true on a faulted, undelivered or
    /// admission-refused touch that did
    /// - the advance was not observed, and not observing it is treated as it not
    /// having happened.
    /// </param>
    /// <param name="Terminal">
    /// Whether the touch established that no further drive of this consumer can
    /// help, and why (issue #3478). Carried separately from
    /// <paramref name="Outcome"/> so that a terminal verdict reached on an
    /// ordinary outcome - a completed drive graded no-advance, say (issue #3453)
    /// - needs no metric arm of its own.
    /// </param>
    /// <param name="Leaf">
    /// The leaf the touch resolved to, when <paramref name="Terminal"/> is
    /// leaf-wide; otherwise the default id. Lets the sweep make the leaf's other
    /// pins terminal without driving them.
    /// </param>
    /// <param name="StallPinOffset">
    /// For <see cref="ReactivationOutcome.StorageStalled"/>, the consumer's durable
    /// pin offset read after the drive timed out, or <see langword="null"/> when
    /// it could not be read (issue #6007).
    /// </param>
    private readonly record struct ReactivationTouchResult(
        ReactivationOutcome Outcome,
        bool OffsetAdvanceOwed,
        ReactivationTerminal Terminal = ReactivationTerminal.None,
        GrainId Leaf = default,
        long? StallPinOffset = null);

    /// <summary>
    /// The message of the outermost <see cref="LatticeSaturatedException"/> in
    /// <paramref name="refusal"/>'s inner chain, which is the one that says what
    /// was refused, or the exception's own message when the chain has none.
    /// </summary>
    /// <param name="refusal">The exception a refused touch failed with.</param>
    private static string DescribeSaturation(Exception refusal)
    {
        for (var e = refusal; e is not null; e = e.InnerException!)
        {
            if (e is LatticeSaturatedException saturated)
            {
                return saturated.Message;
            }
        }

        return refusal.Message;
    }

    /// <summary>
    /// The permit-free first tier of a floor-holder touch (issue #3599): asks
    /// the leaf to bank its durable pin with
    /// <see cref="IBPlusLeafGrain.BankDurablePinAsync"/>, then reports
    /// <paramref name="consumerId"/>'s durable pin offset afterwards and whether
    /// the bank carried it to the head of its WAL partition (issue #3649).
    /// </summary>
    /// <remarks>
    /// <para>
    /// Graded on the same axis, by the same read, as the drive it precedes
    /// (issue #3185), so a bank credited here is indistinguishable in effect from
    /// a drive credited there. It is counted on the same
    /// <c>drove_lifted</c> arm for that reason, and adds no metric instrument.
    /// </para>
    /// <para>
    /// <b>A lift is graded against the head, not against zero (issue #3649).</b>
    /// The bank can raise the pin only to
    /// <c>min(persisted checkpoint, durable coverage)</c>, and a dormant leaf's
    /// persisted checkpoint is where it stood when it went idle. Measured on a
    /// live estate, every bank lift on the retaining tree was 50 entries or
    /// fewer, up to a checkpoint about 2,400 entries behind the head, so the
    /// consumer still held the floor after the lift while the pass had spent its
    /// visit on it. "The pin moved" is therefore not the success criterion; "the
    /// pin reached the head" is, within
    /// <see cref="BankLiftHeadLagTolerance"/>. A lift that falls short escalates
    /// to the drive in the same pass, which is the only thing that replays the
    /// leaf forward.
    /// </para>
    /// <para>
    /// Fail-closed in every direction that matters. A fault from the call, an
    /// unreadable offset afterwards, or an unreadable head reports
    /// <see cref="BankResult.ReachedHead"/> false, which escalates to the drive
    /// - the pre-#3599 behaviour - rather than suppressing it on an unproven
    /// release. The head is read only after a lift, so a bank that moved nothing
    /// costs no extra call.
    /// </para>
    /// </remarks>
    /// <param name="leaf">The floor-holding leaf.</param>
    /// <param name="treeId">The tree the pin belongs to.</param>
    /// <param name="consumerId">The floor-holding consumer.</param>
    /// <param name="preOffset">The consumer's durable pin offset read before the bank.</param>
    /// <param name="stoppingToken">The service's stopping token; a cancellation it caused is rethrown.</param>
    private async Task<BankResult> TryBankDurablePinAsync(
        IBPlusLeafGrain leaf, string treeId, string consumerId, long preOffset, CancellationToken stoppingToken)
    {
        try
        {
            await leaf.BankDurablePinAsync().ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !stoppingToken.IsCancellationRequested)
        {
            logger.LogDebug(
                ex,
                "WAL GC could not bank the durable pin of floor-holding consumer {Consumer} on tree {Tree} without a replay; escalating to a starvation drive (issue #3599).",
                consumerId,
                treeId);

            return default;
        }

        var postOffset = await TryReadDurablePinOffsetAsync(treeId, consumerId).ConfigureAwait(false);
        if (postOffset is not { } after || after <= preOffset)
        {
            logger.LogDebug(
                "WAL GC banked the durable pin of floor-holding consumer {Consumer} on tree {Tree} without a replay permit: its offset went from {PinOffsetBefore} to {PinOffsetAfter}. The pin did not move, so the sweep escalates to a starvation drive (issue #3599).",
                consumerId,
                treeId,
                preOffset,
                postOffset);

            return new BankResult(ReachedHead: false, postOffset);
        }

        var head = await TryReadPartitionHeadAsync(treeId, consumerId, stoppingToken).ConfigureAwait(false);
        var reachedHead = head is { } next && IsWithinHeadLagTolerance(after, next);
        logger.LogInformation(
            "WAL GC banked the durable pin of floor-holding consumer {Consumer} on tree {Tree} without a replay permit: its offset went from {PinOffsetBefore} to {PinOffsetAfter}, against a partition head of {PartitionHead}. {Verdict} (issues #3599, #3649).",
            consumerId,
            treeId,
            preOffset,
            postOffset,
            head,
            reachedHead
                ? "The pin reached the head, so no starvation drive is spent on it."
                : "The pin moved but is still behind the head, so the consumer still holds the floor and the sweep escalates to a starvation drive in the same pass.");

        return new BankResult(reachedHead, postOffset);
    }

    /// <summary>
    /// How far below the exclusive head of its WAL partition a banked pin may
    /// sit and still be graded as having released the floor (issue #3649).
    /// </summary>
    /// <remarks>
    /// <para>
    /// A pin is an inclusive offset, so a leaf that has read its whole partition
    /// sits at <c>head - 1</c>; this is measured from there. It is a tolerance
    /// rather than zero because the head is read after the pin, so appends that
    /// land between the two reads would otherwise grade a converged leaf as
    /// lagging on a written-to tree and spend a permit driving it. It is far
    /// below the lag the defect was measured at - about 2,400 entries behind the
    /// head after a lift of 50 or fewer - so it cannot re-admit that shape.
    /// Erring small is the safe direction: a lift graded as short costs one
    /// drive, where a lift graded as releasing strands the floor holder for at
    /// least another pass.
    /// </para>
    /// <para>
    /// Internal so the gate can seed a head exactly at the boundary.
    /// </para>
    /// </remarks>
    internal const long BankLiftHeadLagTolerance = 64;

    /// <summary>
    /// Whether a banked pin at <paramref name="pinOffset"/> is within
    /// <see cref="BankLiftHeadLagTolerance"/> of the exclusive partition head
    /// <paramref name="head"/> (issue #3649).
    /// </summary>
    /// <param name="pinOffset">The consumer's inclusive durable pin offset after the bank.</param>
    /// <param name="head">The next sequence the partition will assign, i.e. its exclusive head.</param>
    internal static bool IsWithinHeadLagTolerance(long pinOffset, long head)
        => head - 1 - pinOffset <= BankLiftHeadLagTolerance;

    /// <summary>
    /// The outcome of the permit-free bank tier (issues #3599, #3649).
    /// </summary>
    /// <param name="ReachedHead">
    /// Whether the bank lifted the consumer's pin to within
    /// <see cref="BankLiftHeadLagTolerance"/> of its partition head, so no drive
    /// is owed. False on every unproven case.
    /// </param>
    /// <param name="PostOffset">
    /// The consumer's durable pin offset read after the bank, or null when the
    /// bank faulted or the offset was unreadable. The drive that follows a short
    /// lift is graded from this offset, not the pre-bank one, so the bank's own
    /// lift is never credited to the drive (issue #3185).
    /// </param>
    private readonly record struct BankResult(bool ReachedHead, long? PostOffset);

    /// <summary>
    /// Reads the exclusive head of the WAL partition <paramref name="consumerId"/>
    /// is pinned on - the next sequence it will assign - or null when it cannot
    /// be read (issue #3649).
    /// </summary>
    /// <remarks>
    /// Best-effort and fail-closed, as <see cref="TryReadDurablePinOffsetAsync"/>:
    /// null is read as "the release was not proved", which escalates to the
    /// drive. The partition comes from the consumer id's suffix, read against
    /// the tree's registry-pinned partition count (issue #4238), and is 0 on a
    /// single-partition tree, whose consumer ids carry none.
    /// </remarks>
    private async Task<long?> TryReadPartitionHeadAsync(
        string treeId, string consumerId, CancellationToken stoppingToken)
    {
        var factory = grainFactory;
        if (factory is null || !TryResolveLeafGrainId(treeId, consumerId, out _, out var partition))
        {
            return null;
        }

        try
        {
            return await factory.GetGrain<BPlusTree.Grains.IWalShardGrain>($"{treeId}/{partition}")
                .GetNextSequenceAsync(stoppingToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !stoppingToken.IsCancellationRequested)
        {
            logger.LogDebug(
                ex,
                "WAL GC could not read the head of WAL partition {Partition} on tree {Tree} while grading the bank of consumer {Consumer}; the bank is graded as not having reached the head and the sweep escalates to a starvation drive (issue #3649).",
                partition,
                treeId,
                consumerId);

            return null;
        }
    }

    /// <summary>
    /// Reads one materialiser consumer's durable pin offset, on the same axis
    /// its partition offset floor is computed from.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Reads the consumer's authoritative shard key only. That is not an
    /// approximation of the floor's own read: <c>ReadDurablePinOffsetsAsync</c>
    /// resolves a consumer's offset as the value at its authoritative key
    /// whenever one is published there, falling back to the minimum across the
    /// other keys only when it is not - and a consumer that reached this path
    /// was classified from a pin read at that key, so it is published there by
    /// construction.
    /// </para>
    /// <para>
    /// Best-effort and fail-closed. Any fault, a missing grain factory, or an
    /// absent entry returns null, which the caller reads as "the advance was not
    /// proved" and therefore as not having happened. That direction is the safe
    /// one: it costs a retry under the unchanged cooldown, where the opposite
    /// error is the permanent false success this exists to remove.
    /// </para>
    /// </remarks>
    private async Task<long?> TryReadDurablePinOffsetAsync(string treeId, string consumerId)
    {
        var factory = grainFactory;
        if (factory is null)
        {
            return null;
        }

        try
        {
            var shardCount = BPlusTree.Grains.WalMaterialiserPinRouting.ResolveShardCount(optionsMonitor);
            var key = BPlusTree.Grains.WalMaterialiserPinRouting.ShardKey(treeId, consumerId, shardCount);
            var offsets = await factory.GetGrain<BPlusTree.Grains.IWalMaterialiserPinGrain>(key)
                .GetPinOffsetsAsync()
                .ConfigureAwait(false);

            return offsets is not null && offsets.TryGetValue(consumerId, out var offset) ? offset : null;
        }
        catch (Exception ex)
        {
            logger.LogDebug(
                ex,
                "WAL GC could not read the durable pin offset for consumer {Consumer} on tree {Tree} while grading a reactivation drive; the drive is graded as not having advanced it.",
                    consumerId,
                    treeId);

            return null;
        }
    }

    /// <summary>
    /// Parses a materialiser consumer id back into the grain id of the leaf
    /// that published it.
    /// </summary>
    /// <remarks>
    /// Fail-closed: anything that does not match the exact expected shape
    /// resolves nothing and no leaf is touched. Reactivating the wrong grain
    /// would be worse than leaving the tree blocked, so an unrecognised id is
    /// treated as unresolvable rather than guessed at.
    /// </remarks>
    private bool TryResolveLeafGrainId(string treeId, string consumerId, out GrainId leafGrainId) =>
        TryResolveLeafGrainId(treeId, consumerId, out leafGrainId, out _);

    /// <summary>
    /// Asks a tree's deletion grain whether its physical copy is still live
    /// (issue #3930). Fails open to <see cref="PhysicalTreeRetention.Live"/> - a
    /// probe that faults or overruns <see cref="RetentionProbeBudget"/> leaves the
    /// pass applying its ordinary remedies, which is exactly what it did before
    /// the probe existed - so the probe can only ever withhold a remedy on
    /// positive evidence that the tree is deleted.
    /// </summary>
    private async Task<PhysicalTreeRetention> ProbePhysicalRetentionAsync(string treeId, CancellationToken stoppingToken)
    {
        try
        {
            return await Bounded(
                    grainFactory.GetGrain<ITreeDeletionGrain>(treeId).GetPhysicalRetentionAsync(),
                    RetentionProbeBudget,
                    stoppingToken)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger.LogDebug(
                ex,
                "WAL GC could not read the deletion state of tree {Tree}; treating it as live for this pass.",
                treeId);
            return PhysicalTreeRetention.Live;
        }
    }

    /// <summary>
    /// Asks a deleted tree's deletion grain to discard it if it is a resize's
    /// retired copy no resize can recover (issue #3930). Fails closed: a fault or
    /// an overrun of <see cref="RetentionProbeBudget"/> discards nothing and
    /// leaves the copy held.
    /// </summary>
    private async Task<bool> TryDiscardAbandonedCopyAsync(string treeId, CancellationToken stoppingToken)
    {
        try
        {
            return await Bounded(
                    grainFactory.GetGrain<ITreeDeletionGrain>(treeId).DiscardIfAbandonedDerivedCopyAsync(),
                    RetentionProbeBudget,
                    stoppingToken)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                ex,
                "WAL GC could not ask deleted tree {Tree} whether it is an abandoned resize copy; its WAL stays held and the next pass asks again.",
                treeId);
            return false;
        }
    }

    /// <summary>
    /// Asks a deleted tree's deletion grain whether a resize retired it - an
    /// expected hold its scheduled purge releases - so only any other deleted
    /// tree's blocked floor is reported at error level. Fails toward the error
    /// report: a fault or an overrun of <see cref="RetentionProbeBudget"/> answers
    /// <see langword="false"/>.
    /// </summary>
    private async Task<bool> IsRetiredByResizeAsync(string treeId, CancellationToken stoppingToken)
    {
        try
        {
            return await Bounded(
                    grainFactory.GetGrain<ITreeDeletionGrain>(treeId).IsRetiredByResizeAsync(),
                    RetentionProbeBudget,
                    stoppingToken)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger.LogDebug(
                ex,
                "WAL GC could not ask deleted tree {Tree} whether a resize retired it; reporting its hold as terminal.",
                treeId);
            return false;
        }
    }

    /// <summary>
    /// Handles a tree whose retention floor is stuck on a deleted physical copy
    /// instead of applying the leaf-touching remedies (issue #3930).
    /// </summary>
    /// <remarks>
    /// <para>
    /// Nothing that reactivates or drives a leaf is applied: a deleted copy's
    /// shards reject every read and write, so a replay would rebuild state no
    /// caller can reach, and on an undone resize's destination it was the
    /// replays themselves that kept the WAL growing. Any episode state the tree
    /// accrued while it was live is dropped without crediting a heal, because
    /// the floor did not heal.
    /// </para>
    /// <para>
    /// A <see cref="PhysicalTreeRetention.Discarded"/> copy can never be
    /// recovered, so every materialiser pin held against it is retired here too,
    /// which is what lets the floor advance. That is the self-heal for a pin a
    /// still-resident leaf re-published after the discard released the rest.
    /// </para>
    /// <para>
    /// A <see cref="PhysicalTreeRetention.Deleted"/> copy is still recoverable,
    /// so its pins must keep protecting the log its leaves would replay - unless
    /// it is a resize's retired copy that no resize can recover any longer, which
    /// is what an undone resize's destination looks like when a build predating
    /// the discard deleted it. The deletion grain is asked to discard such a copy,
    /// which is how an estate already holding one heals without an operator; the
    /// operator could not reach it anyway, because a derived copy's id is not a
    /// tree the admin grants name. A copy a resize retired that the coordinator
    /// still names is held for the undo window and released by its scheduled
    /// purge, so its hold is reported once per episode at information level.
    /// Any other deleted tree's floor is terminally
    /// blocked until it is recovered or purged, and that is reported once per
    /// episode at error level, distinctly from a floor that is merely behind: no
    /// activation can lift it, so a warning that reads as transient would be the
    /// wrong signal.
    /// </para>
    /// </remarks>
    private async Task HoldDeletedTreeAsync(
        string treeId, PhysicalTreeRetention retention, bool floorBlocked, CancellationToken stoppingToken)
    {
        _blockedConsumers.Remove(treeId);
        _repairableFloorHolders.Remove(treeId);

        if (retention == PhysicalTreeRetention.Discarded)
        {
            if (cursorReporter is null)
            {
                return;
            }

            try
            {
                await cursorReporter.UnregisterTreeAsync(treeId, CancellationToken.None).ConfigureAwait(false);
                if (_deletedTreeHolds.Add(treeId))
                {
                    logger.LogInformation(
                        "WAL GC retired every materialiser pin on tree {Tree}: it is a discarded physical copy (an undone resize's destination) that can never be recovered, so no pin held against it protects anything. Its leaves are not reactivated.",
                        treeId);
                }
            }
            catch (Exception ex)
            {
                logger.LogWarning(
                    ex,
                    "WAL GC could not retire the materialiser pins of discarded tree {Tree}; they keep holding its WAL until a later pass retires them.",
                    treeId);
            }

            return;
        }

        if (retention == PhysicalTreeRetention.Deleted
            && await TryDiscardAbandonedCopyAsync(treeId, stoppingToken).ConfigureAwait(false))
        {
            // The discard retired the pins and trimmed the log itself; the next
            // pass finds the floor clear or reports the copy as discarded.
            return;
        }

        if (floorBlocked && _deletedTreeHolds.Add(treeId))
        {
            if (await IsRetiredByResizeAsync(treeId, stoppingToken).ConfigureAwait(false))
            {
                logger.LogInformation(
                    "WAL GC is holding tree {Tree}'s WAL: it is a physical copy a resize retired, kept soft-deleted so an undo can still recover it, and its durable materialiser pins hold the cursor floor until its scheduled purge releases them. Its leaves are not reactivated.",
                    treeId);
                return;
            }

            logger.LogError(
                "WAL GC cannot reclaim tree {Tree}: its cursor floor is held by durable materialiser pins of a physical tree that has been deleted. Nothing can checkpoint a deleted tree's leaves, so the floor cannot advance and its WAL is retained until the tree is purged or recovered; its leaves are not reactivated. Purging the tree releases the pins.",
                treeId);
        }
    }

    /// <summary>
    /// Retires a materialiser pin whose leaf has been reclaimed or purged, so
    /// the cursor floor can advance past it (issue #3101).
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Why the sweep retires it rather than the leaf.</b> The leaf now does
    /// retire its own pins at its terminal seam, which closes the source. That
    /// is not sufficient on its own: every deployment that reclaimed a leaf
    /// before that seam existed is already carrying orphans, and those pins have
    /// no leaf left to retire them. Without a repair here they would retain
    /// their WAL prefix for the life of the store, so the source fix alone would
    /// stop the bleeding without healing the wound.
    /// </para>
    /// <para>
    /// <b>Why a failure here is only logged.</b> Retirement is a repair, not a
    /// precondition of the pass. A failed removal leaves the pin exactly as it
    /// was - blocking, and re-examined on the next sweep - which is the
    /// behaviour that held before this repair existed, so the pass proceeds and
    /// reclaims whatever it would otherwise have reclaimed.
    /// </para>
    /// <para>
    /// A host with no reporter registered (a pre-WAL host) publishes no leaf
    /// pins, so this is a no-op there. Since issue #5358 the removal goes through
    /// the pin grains' fence (<see cref="RetireConsumerFencedAsync"/>), not the
    /// reporter, so it no longer drops the consumer from this silo's in-memory
    /// cursor registry or the reporter's pending durable pin. The drive targets
    /// the durable pin only, and a pending pin a later flush re-publishes is an
    /// orphan the next drive or sweep retires again.
    /// </para>
    /// </remarks>
    private async Task RetireOrphanedPinAsync(
        string treeId,
        string consumerId,
        KeyValuePair<string, object?> treeTag,
        KeyValuePair<string, object?> tenantTag)
    {
        if (cursorReporter is null)
        {
            return;
        }

        // The NotDriven verdict proves the DRIVEN grain has no tree id. It is
        // only evidence about the pin's publisher when the consumer id is
        // provably that leaf's own (issue #4238). A refusal is counted on its
        // own arm (issue #4246), so a declined removal is visible rather than
        // inferred from the absence of a retirement.
        var verdict = RetirementVerdict(treeId, consumerId);
        if (verdict != ConsumerIdVerdict.LeafPublished)
        {
            RecordDriveOrphanPinRetirement(
                verdict == ConsumerIdVerdict.MalformedId
                    ? LatticeMetrics.OrphanPinRefusedMalformedId
                    : LatticeMetrics.OrphanPinRefusedAmbiguousPartition,
                treeTag,
                tenantTag,
                1);
            logger.LogWarning(
                "WAL GC refused to retire materialiser pin {Consumer} on tree {Tree}: the leaf it drove reported no bound tree id, but the gate judged the consumer id {Verdict} - not exactly one a leaf of this tree publishes under its registry-pinned WAL partition count - so the verdict is not evidence about the pin's publisher. The pin is left holding the floor (issues #4238, #4246).",
                consumerId,
                treeId,
                verdict);
            return;
        }

        try
        {
            // The NotDriven verdict was true when the drive returned and proves
            // nothing about the grain id afterwards: a purge-cleared leaf can be
            // populated again and seed its block pin under this very consumer id
            // (issue #5358). So the removal is not taken on it. It runs the same
            // fenced sequence as the sweep - tokens, then a fresh durable read of
            // the leaf, then removals that a merge since the tokens refuses.
            if (!await RetireConsumerFencedAsync(treeId, consumerId).ConfigureAwait(false))
            {
                RecordDriveOrphanPinRetirement(LatticeMetrics.OrphanPinRetireFailed, treeTag, tenantTag, 1);
                return;
            }

            RecordDriveOrphanPinRetirement(LatticeMetrics.OrphanPinRetired, treeTag, tenantTag, 1);

            // The per-pin audit line (issue #4246). The drive is bounded by its
            // per-pass touch budget, so this cannot run hot.
            logger.LogInformation(
                "WAL GC retired orphaned materialiser pin {Consumer} on tree {Tree}, cause {Cause}: its leaf reported no bound tree id, so the leaf was reclaimed or purged and the pin outlived it. The cursor floor is no longer blocked on its account.",
                    consumerId,
                    treeId,
                    LatticeMetrics.PinRetirementCauseNotDriven.Value);
        }
        catch (Exception ex)
        {
            RecordDriveOrphanPinRetirement(LatticeMetrics.OrphanPinRetireFailed, treeTag, tenantTag, 1);
            logger.LogWarning(
                ex,
                "WAL GC could not retire orphaned materialiser pin {Consumer} on tree {Tree}; it stays registered and keeps blocking the cursor floor until a later sweep retires it.",
                    consumerId,
                    treeId);
        }
    }

    /// <summary>
    /// Retires one consumer's durable pins for the starvation drive, through
    /// the same fenced sequence as the orphan sweep (issue #5358): a token and a
    /// pin read from every read key, then one durable read of the pinned leaf
    /// taken after all of them, then a removal from each key the pin was found
    /// under that the key's fence refuses if the consumer was merged since.
    /// </summary>
    /// <remarks>
    /// The durable read replaces the drive's NotDriven verdict as the evidence,
    /// because only a read taken after the tokens is fenced against a leaf
    /// re-created in between. Fail-closed: with no leaf-state storage, an id
    /// that does not resolve, or a read that is not a husk, nothing is removed.
    /// Provider faults propagate to the caller, which counts a failed removal.
    /// </remarks>
    /// <param name="treeId">The tree the pin belongs to.</param>
    /// <param name="consumerId">A consumer id the removal gate judged a leaf's own.</param>
    /// <returns><see langword="true"/> when the pin is gone from every key it was found under.</returns>
    private async Task<bool> RetireConsumerFencedAsync(string treeId, string consumerId)
    {
        if (leafStateStorage is null
            || !TryResolveLeafGrainId(treeId, consumerId, out var leafGrainId, out var partition))
        {
            logger.LogWarning(
                "WAL GC cannot verify that materialiser pin {Consumer} on tree {Tree} belongs to a cleared leaf - no leaf-state storage, or the id does not resolve - so it is left holding the floor (issue #5358).",
                consumerId,
                treeId);
            return false;
        }

        var shardCount = BPlusTree.Grains.WalMaterialiserPinRouting.ResolveShardCount(optionsMonitor);
        var keys = BPlusTree.Grains.WalMaterialiserPinRouting.EnumerateReadKeys(treeId, shardCount);
        var foundAt = new List<string>(1);
        var tokens = new Dictionary<string, BPlusTree.Grains.WalMaterialiserPinToken>(StringComparer.Ordinal);
        for (var i = 0; i < keys.Count; i++)
        {
            var pinGrain = grainFactory.GetGrain<BPlusTree.Grains.IWalMaterialiserPinGrain>(keys[i]);
            var token = await Bounded(pinGrain.GetRetirementTokenAsync(), OrphanSweepOperationBudget, CancellationToken.None)
                .ConfigureAwait(false);
            var pins = await Bounded(pinGrain.GetPinsAsync(), OrphanSweepOperationBudget, CancellationToken.None)
                .ConfigureAwait(false);
            if (pins.ContainsKey(consumerId))
            {
                foundAt.Add(keys[i]);
                tokens[keys[i]] = token;
            }
        }

        var snapshot = await ReadLeafSnapshotOrNullAsync(leafStateStorage, leafGrainId, CancellationToken.None)
            .ConfigureAwait(false);
        var state = ClassifyLeafSnapshot(snapshot, partition).State;
        if (!WalOrphanPinRetirementCore.IsHusk(state))
        {
            logger.LogWarning(
                "WAL GC did not retire materialiser pin {Consumer} on tree {Tree}: its leaf reported no bound tree id to the drive, but its durable row now reads {PinState}, so the pin is left holding the floor (issue #5358).",
                consumerId,
                treeId,
                state);
            return false;
        }

        return await RemovePinFromKeysAsync(treeId, consumerId, foundAt, tokens, CancellationToken.None)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Enumerates a blocked tree's entire durable materialiser pin store and
    /// retires every pin whose leaf no longer exists, bounded by
    /// <see cref="MaxOrphanRetirementsPerPass"/> (issue #3105).
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Why this cannot be left to the reactivation sweep.</b> That sweep
    /// retires an orphan only as a by-product of a reactivation touch, and its
    /// every input is sized for driving a <i>live but stuck</i> leaf: it acts
    /// on the floor's blocking report, which names at most
    /// <c>LatticeWalGc.MaxReportedBlockingConsumers</c> consumers; it waits
    /// <see cref="ReactivationMinBlockAge"/> before a first touch; it spends one
    /// of <see cref="MaxReactivationAttempts"/> and then waits
    /// <see cref="ReactivationRetryCooldown"/>. Every one of those bounds is
    /// justified for a live leaf and <i>none</i> of them applies to an orphan,
    /// where the remedy is deleting a row. The resulting ceiling of roughly
    /// eight pins per minimum block age cannot converge on a backlog of
    /// thousands, and because the trim floor is a minimum over every pin, a
    /// backlog that is 99% drained still reclaims exactly nothing.
    /// </para>
    /// <para>
    /// <b>Why the pin store is read directly.</b> The floor's blocking report is
    /// a capped diagnostic, so it can never reveal how many pins a tree holds,
    /// let alone how many are orphaned. Reading
    /// <see cref="BPlusTree.Grains.IWalMaterialiserPinGrain.GetPinsAsync"/>
    /// across <see cref="BPlusTree.Grains.WalMaterialiserPinRouting.EnumerateReadKeys"/>
    /// - the same union the floor itself minimises over - is the only way to see
    /// the whole population, and it is what makes
    /// <see cref="LatticeMetrics.WalGcOrphanPinSweep"/> summable.
    /// </para>
    /// <para>
    /// <b>Why a husk proves the leaf is gone.</b> A leaf's pin registration is
    /// birth-gated on a persisted tree id, so a durable pin can only exist if
    /// the leaf's state carried one when the pin was written. Reading that state
    /// back and finding no record, or a record with no tree id, therefore
    /// establishes that the state was cleared <i>after</i> the pin was
    /// published. That is the same conclusion
    /// <c>DriveStarvedCheckpointAsync</c> reaches when it reports
    /// <c>NotDriven</c>, arrived at by a storage read that never activates the
    /// leaf and never takes a replay permit.
    /// </para>
    /// <para>
    /// <b>Why the removal is fenced.</b> The husk is a fact about the moment of
    /// the read, not about the grain id: a purge-cleared leaf can be populated
    /// again (a recovery, a reused tree id re-seeding a deterministic root leaf,
    /// a bulk load re-using a leaf id) and its birth seeds a block pin under the
    /// very same consumer id - often into the surviving entry, where the
    /// monotone merge changes nothing a read can see. So every key's retirement
    /// token is taken before its pins are read, and the removal presents it;
    /// the pin grain refuses it if the consumer was merged since (issue #5358).
    /// </para>
    /// <para>
    /// <b>Fail-closed.</b> A read that throws counts as <c>unreadable</c> and is
    /// never retired, and the sweep does not run at all on a silo with no
    /// storage provider. Retiring a pin whose leaf might still be live would
    /// authorise a trim over a prefix that leaf has not replayed, so every
    /// uncertain case leaves the pin exactly where it is - blocking, and
    /// re-examined on the next sweep.
    /// </para>
    /// <para>
    /// <b>Why removal is per key rather than through the reporter.</b>
    /// <c>ILeafCursorReporter.UnregisterAsync</c> must fan out to every read key
    /// because it does not know which one holds the pin - 17 grain calls per pin
    /// at eight shards. The sweep enumerated the store itself, so it knows
    /// exactly which keys a pin was found under and removes it from precisely
    /// those. There is no in-memory registration to clear: the durable floor is
    /// consulted only for consumers absent from the in-memory cursor registry,
    /// which is what makes them eligible to be examined here.
    /// </para>
    /// <para>
    /// <b>The return value is three-valued, and the distinction is
    /// load-bearing (issue #3164).</b> <see langword="null"/> means no
    /// classification ran on this call - no storage provider, rate limited by
    /// <see cref="OrphanSweepInterval"/>, cancelled, or
    /// <paramref name="classifyFloorHolders"/> was false. An empty list means
    /// the floor holders were classified and none of them is repairable. Those
    /// are opposite instructions to the caller, because the sweep is rate
    /// limited to once per <see cref="OrphanSweepInterval"/> while passes run at
    /// the cadence floor: most passes return <see langword="null"/>, and a
    /// caller that read that as "nothing to repair" would end the blocked
    /// episode on most passes and destroy the attempt budget with it, which is
    /// issue #2772 rebuilt one level up. Do not collapse this to a list.
    /// </para>
    /// </remarks>
    private async Task<FloorHolderRepairSet?> SweepOrphanedMaterialiserPinsAsync(
        string treeId,
        KeyValuePair<string, object?> treeTag,
        KeyValuePair<string, object?> tenantTag,
        CancellationToken stoppingToken,
        bool classifyFloorHolders = false)
    {
        // No provider means no way to distinguish an orphan from a live leaf,
        // and the sweep's whole authority to delete rests on that distinction.
        if (leafStateStorage is null)
        {
            return null;
        }

        // One sweep per tree per interval for the whole cluster, not one per silo
        // (issue #5097). Every silo runs this scheduler and reaches this point for
        // the same blocked tree, so the sweep - a durable leaf-state read per pin -
        // is delegated to the tree's coordinator grain, which runs it at most once
        // per OrphanSweepInterval and hands every silo the same outcome. A silo
        // that cannot reach the coordinator falls back to sweeping locally under
        // its own rate limit, which is the historical behaviour and still safe:
        // the sweep is idempotent and fail-closed.
        if (orphanSweepCoordinator is not null)
        {
            PrimeOrphanPinSweep(treeId, treeTag, tenantTag);
            try
            {
                var outcome = await orphanSweepCoordinator
                    .RequestSweepAsync(treeId, classifyFloorHolders, stoppingToken)
                    .ConfigureAwait(false);
                if (outcome is not { Available: false })
                {
                    return ApplyCoordinatedOrphanSweep(treeId, outcome, classifyFloorHolders);
                }

                logger.LogDebug(
                    "WAL GC orphan sweep coordinator cannot sweep tree {Tree}; sweeping locally instead.",
                    treeId);
            }
            catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
            {
                logger.LogDebug(
                    ex,
                    "WAL GC orphan sweep could not reach the coordinator for tree {Tree}; sweeping locally instead.",
                    treeId);
            }
        }

        var now = _time.GetUtcNow();
        if (_lastOrphanSweep.TryGetValue(treeId, out var last) && now - last < OrphanSweepInterval)
        {
            return null;
        }

        _lastOrphanSweep[treeId] = now;
        var local = await RunOrphanSweepExclusiveAsync(treeId, classifyFloorHolders, stoppingToken).ConfigureAwait(false);
        if (local is null)
        {
            return null;
        }

        ApplyOrphanSweepPopulation(treeId, local);
        return local.Classified ? RepairSetFromOutcome(local) : null;
    }

    /// <summary>
    /// Folds a coordinated orphan-sweep outcome into this silo's caches and
    /// converts it to the three-valued result
    /// <see cref="SweepOrphanedMaterialiserPinsAsync"/> returns (issue #5097).
    /// </summary>
    /// <remarks>
    /// Measured populations are applied once per outcome. A repair set is
    /// returned only to a classifying caller, only for an outcome that was
    /// itself classified, and only the first time this silo sees it, so one
    /// classification is reported as fresh exactly once - as the local rate
    /// limit did - and a non-classifying caller can never consume it.
    /// </remarks>
    private FloorHolderRepairSet? ApplyCoordinatedOrphanSweep(
        string treeId,
        WalOrphanPinSweepOutcome? outcome,
        bool classifyFloorHolders)
    {
        if (outcome is null)
        {
            return null;
        }

        var marker = (outcome.Epoch, outcome.Generation);
        if (!_appliedOrphanSweep.TryGetValue(treeId, out var applied) || applied != marker)
        {
            _appliedOrphanSweep[treeId] = marker;
            ApplyOrphanSweepPopulation(treeId, outcome);
        }

        if (!classifyFloorHolders || !outcome.Classified)
        {
            return null;
        }

        if (_returnedOrphanSweep.TryGetValue(treeId, out var returned) && returned == marker)
        {
            return null;
        }

        _returnedOrphanSweep[treeId] = marker;
        return RepairSetFromOutcome(outcome);
    }

    private static FloorHolderRepairSet RepairSetFromOutcome(WalOrphanPinSweepOutcome outcome) =>
        new(outcome.RepairConsumerIds, outcome.RequireOffsetAdvance);

    private void ApplyOrphanSweepPopulation(string treeId, WalOrphanPinSweepOutcome outcome)
    {
        _floorHolderPinPopulation[treeId] = outcome.PinPopulation;
        if (outcome.PartitionPopulations is { } partitions)
        {
            _floorHolderPinPopulationByPartition[treeId] = partitions;
            _floorHolderOffsetPinPopulation[treeId] = outcome.OffsetPopulation;
        }
    }

    /// <inheritdoc/>
    Task<WalOrphanPinSweepOutcome?> IWalOrphanPinSweepRunner.RunAsync(
        string treeId,
        bool classifyFloorHolders,
        CancellationToken cancellationToken) =>
        RunOrphanSweepExclusiveAsync(treeId, classifyFloorHolders, cancellationToken);

    private async Task<WalOrphanPinSweepOutcome?> RunOrphanSweepExclusiveAsync(
        string treeId,
        bool classifyFloorHolders,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        if (leafStateStorage is null)
        {
            return null;
        }

        await _orphanSweepGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var treeTag = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, treeId);
            var tenantTag = LatticeTenantLabel.ForTree(treeId);
            await Bounded(RefreshPinnedWalPartitionsAsync(treeId), OrphanSweepOperationBudget, cancellationToken)
                .ConfigureAwait(false);
            var swept = await SweepOrphanedMaterialiserPinsCoreAsync(
                    treeId, treeTag, tenantTag, cancellationToken, classifyFloorHolders)
                .ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            return swept;
        }
        finally
        {
            _orphanSweepGate.Release();
        }
    }

    /// <summary>
    /// The body of <see cref="SweepOrphanedMaterialiserPinsAsync"/> without its
    /// rate limit, shared by the local path and the tree's coordinator grain.
    /// </summary>
    private async Task<WalOrphanPinSweepOutcome?> SweepOrphanedMaterialiserPinsCoreAsync(
        string treeId,
        KeyValuePair<string, object?> treeTag,
        KeyValuePair<string, object?> tenantTag,
        CancellationToken stoppingToken,
        bool classifyFloorHolders)
    {
        PrimeOrphanPinSweep(treeId, treeTag, tenantTag);

        var shardCount = BPlusTree.Grains.WalMaterialiserPinRouting.ResolveShardCount(optionsMonitor);
        var keys = BPlusTree.Grains.WalMaterialiserPinRouting.EnumerateReadKeys(treeId, shardCount);

        // Consumer id -> the read keys it was found under. Keyed by consumer so
        // the population counted is the logical pin, not the row: a pin
        // duplicated across keys by an earlier routing is one pin to a reader
        // and must be removed from all of them.
        var located = new Dictionary<string, List<string>>(StringComparer.Ordinal);

        // Read key -> the retirement token taken before its pins were read
        // (issue #5358). Every removal presents the token of the key it removes
        // from, so a merge since that read refuses it.
        var tokens = new Dictionary<string, BPlusTree.Grains.WalMaterialiserPinToken>(StringComparer.Ordinal);

        // The lowest pins seen so far, ascending. The global unusable sample uses
        // FloorHolderRemedyCandidateBudget; it is MaxFloorHolderClassifications-
        // PerSweep on any tree small enough not to need more, and scales with the
        // measured tree population above that (issue #3279). Offset sample caps
        // divide one tree-wide offset-candidate budget proportionally across the
        // measured partition populations, with enough slots per partition to
        // cover one pass's distinct-leaf touch budget; before the first
        // partition measurement, the same minimum is combined with an even
        // division using the tree's pinned partition count. The two
        // were one constant until the remedy that #3178 hung off this sample was
        // measured starving on it: the pool saturated at 8 on 43 of 43 sweeps of a
        // 20,992-pin tree while the drive it feeds averaged 1.79 of its own budget
        // of 4. Collected only when this arm owes a classification, and bounded in
        // memory rather than sorted at the end. Offset-bearing candidates are
        // kept in a separate list per partition, so the total remains bounded
        // by max(tree-wide candidate budget, partition count x touch budget).
        // Sharing one list would make busy partitions evict the only floor
        // candidate from another partition again (issue #3611), while a single
        // slot per partition can starve distinct-leaf drives when several
        // leaves share a partition floor.
        //
        // The unusable list is global because its pins constrain the HLC floor;
        // offset-bearing lists are partition-local because each offset constrains
        // only its own partition's floor. ComputeMaterialiserOffsetFloorAsync
        // skips every -1, so a -1 pin is the *weakest* pin on that axis, not the
        // strongest. Keeping the lists disjoint prevents never-trimmed sentinel
        // pins from evicting every pin that holds an offset floor.
        //
        // The ordering axis here is the offset one, and MaxFloorHolderClassifications-
        // PerSweep's own remarks state the same claim from the other end. Keep the
        // two in step: a frontier-ordered sample would not select these pins, because
        // frontier and offset advance independently (issue #3194).
        var globalRemedyCandidateBudget = FloorHolderRemedyCandidateBudget(treeId);
        var offsetPartitionPopulations = classifyFloorHolders
            ? new Dictionary<int, int>()
            : null;
        var unusableHolders = classifyFloorHolders
            ? new List<WalGcFloorHolderCandidate>()
            : null;
        var offsetHolders = classifyFloorHolders
            ? new SortedDictionary<int, List<WalGcFloorHolderCandidate>>()
            : null;

        for (var i = 0; i < keys.Count; i++)
        {
            if (stoppingToken.IsCancellationRequested)
            {
                return null;
            }

            IReadOnlyDictionary<string, HybridLogicalClock> pins;
            BPlusTree.Grains.WalMaterialiserPinToken token;
            try
            {
                // The token is taken BEFORE the pins are read, and so before any
                // leaf read a removal of them is decided on (issue #5358): a merge
                // the pin grain records after it - a re-created leaf seeding its
                // block pin under the same consumer id - fences the removal.
                var pinGrain = grainFactory.GetGrain<BPlusTree.Grains.IWalMaterialiserPinGrain>(keys[i]);
                token = await Bounded(pinGrain.GetRetirementTokenAsync(), OrphanSweepOperationBudget, stoppingToken)
                    .ConfigureAwait(false);
                pins = await Bounded(
                    pinGrain.GetPinsAsync(),
                    OrphanSweepOperationBudget, stoppingToken)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not TimeoutException && !stoppingToken.IsCancellationRequested)
            {
                // One unreadable shard must not abandon the rest: the others
                // hold pins this sweep can still retire, and the floor is a
                // minimum over all of them either way.
                logger.LogDebug(
                    ex,
                    "WAL GC orphan sweep could not read durable pins at shard key {GrainKey} on tree {Tree}; the remaining shards are still swept.",
                    keys[i],
                    treeId);
                continue;
            }

            tokens[keys[i]] = token;

            // The offset half of the same shard's pins. Read separately because
            // it is a separate durable projection, and fail-soft to "no offsets
            // known" for the same reason the frontier read above is fail-soft:
            // the sweep's retirement work does not depend on it, and a pin whose
            // offset is unknown is simply ranked as if it constrained no offset
            // floor - which is what an absent entry already means.
            IReadOnlyDictionary<string, long>? offsets = null;
            if (classifyFloorHolders)
            {
                try
                {
                    offsets = await Bounded(
                        grainFactory.GetGrain<BPlusTree.Grains.IWalMaterialiserPinGrain>(keys[i]).GetPinOffsetsAsync(),
                        OrphanSweepOperationBudget, stoppingToken)
                        .ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not TimeoutException && !stoppingToken.IsCancellationRequested)
                {
                    logger.LogDebug(
                        ex,
                        "WAL GC orphan sweep could not read durable pin offsets at shard key {GrainKey} on tree {Tree}; the floor-holder sample falls back to the frontier axis for this shard.",
                        keys[i],
                        treeId);
                }
            }

            foreach (var consumerId in pins.Keys)
            {
                var firstLocation = false;
                if (located.TryGetValue(consumerId, out var foundAt))
                {
                    foundAt.Add(keys[i]);
                }
                else
                {
                    firstLocation = true;
                    foundAt = new List<string>(1) { keys[i] };
                    located[consumerId] = foundAt;
                }

                if (unusableHolders is null || offsetHolders is null)
                {
                    continue;
                }

                var offset = offsets is not null && offsets.TryGetValue(consumerId, out var pinOffset)
                    ? pinOffset
                    : -1L;
                var resolved = TryResolveLeafGrainId(treeId, consumerId, out var leafGrainId, out var partition);
                var candidate = new WalGcFloorHolderCandidate(
                    consumerId, leafGrainId, resolved, offset, pins[consumerId]);

                if (firstLocation && resolved && offset >= 0)
                {
                    var populations = offsetPartitionPopulations!;
                    populations[partition] = populations.GetValueOrDefault(partition) + 1;
                }

                if (offset < 0)
                {
                    OfferFloorHolderCandidate(unusableHolders, globalRemedyCandidateBudget, candidate);
                }
                else
                {
                    var samplePartition = resolved ? partition : -1;
                    if (!offsetHolders.TryGetValue(samplePartition, out var partitionHolders))
                    {
                        partitionHolders = new List<WalGcFloorHolderCandidate>();
                        offsetHolders.Add(samplePartition, partitionHolders);
                    }

                    var sampleBudget = resolved
                        ? FloorHolderRemedyCandidateBudget(treeId, partition)
                        : globalRemedyCandidateBudget;
                    OfferFloorHolderCandidate(partitionHolders, sampleBudget, candidate);
                }
            }
        }

        // Keep this census sweep-local: schedulers can apply an older coordinator
        // outcome while this sweep awaits storage. Build the completed outcome
        // from these values, never by reading those shared caches back. Its
        // population includes zero and non-classifying sweeps, so applying it
        // refreshes the next pass's budgets even after a tree drains (issue #3279).
        // An unreadable shard contributes nothing: a partial census under-counts
        // and yields a smaller budget, the fail-safe direction.
        var offsetPartitionPopulation = 0;
        if (offsetPartitionPopulations is not null)
        {
            foreach (var partitionPopulation in offsetPartitionPopulations.Values)
            {
                offsetPartitionPopulation += partitionPopulation;
            }
        }

        // Classify the floor's holders before anything is retired, so the states
        // recorded describe the floor as it stood when it was enumerated rather
        // than the floor this sweep is about to leave behind. Sited above the
        // empty-population return so that a tree holding no pins at all still
        // records a measured (0, 0) coverage rather than an absence.
        // One durable read per leaf for the whole sweep (issue #5097): the census
        // and the retirement batch below share it, so a leaf holding pins on
        // every WAL partition is read once rather than once per partition.
        var leafReads = new Dictionary<GrainId, LeafCheckpointSnapshot?>();

        FloorHolderRepairSet? repairable = null;
        if (unusableHolders is not null && offsetHolders is not null)
        {
            repairable = await ClassifyFloorHolderPinsAsync(
                treeId,
                unusableHolders,
                offsetHolders,
                offsetPartitionPopulations!,
                offsetPartitionPopulation,
                located.Count,
                treeTag,
                tenantTag,
                leafReads,
                stoppingToken)
                .ConfigureAwait(false);
        }

        if (located.Count == 0)
        {
            return CreateOutcome();
        }

        // Retirement attempts this pass, charged against MaxOrphanRetirementsPerPass
        // whether or not the removal then completes.
        var attempted = 0;
        var live = 0;
        var unresolved = 0;
        var unreadable = 0;

        // Every branch of the removal decision, by cause (issue #4246): indexed
        // [decision * SweepRetirementCauses.Length + cause].
        var decisions = new int[OrphanPinDecisionStatuses.Length * SweepRetirementCauses.Length];
        var auditLogged = 0;

        // Classify in bounded-concurrency batches. The reads go straight to the
        // storage provider, so the batch is I/O against the provider and never
        // an activation storm.
        var batch = new List<KeyValuePair<string, List<string>>>(OrphanSweepReadConcurrency);
        var reads = new ValueTask<LeafCheckpointSnapshot?>[OrphanSweepReadConcurrency];
        var leafIds = new GrainId[OrphanSweepReadConcurrency];
        var partitions = new int[OrphanSweepReadConcurrency];
        var resolvable = new bool[OrphanSweepReadConcurrency];
        var pendingReads = new Dictionary<GrainId, Task<LeafCheckpointSnapshot?>>(OrphanSweepReadConcurrency);

        foreach (var entry in located)
        {
            batch.Add(entry);
            if (batch.Count < OrphanSweepReadConcurrency)
            {
                continue;
            }

            await ClassifyAndRetireBatchAsync().ConfigureAwait(false);
            if (stoppingToken.IsCancellationRequested)
            {
                break;
            }
        }

        if (batch.Count > 0 && !stoppingToken.IsCancellationRequested)
        {
            await ClassifyAndRetireBatchAsync().ConfigureAwait(false);
        }

        for (var d = 0; d < OrphanPinDecisionStatuses.Length; d++)
        {
            for (var c = 0; c < SweepRetirementCauses.Length; c++)
            {
                RecordOrphanPinDecision(
                    OrphanPinDecisionStatuses[d],
                    SweepRetirementCauses[c],
                    treeTag,
                    tenantTag,
                    decisions[(d * SweepRetirementCauses.Length) + c]);
            }
        }

        RecordOrphanPinSweep(LatticeMetrics.OrphanPinLive, treeTag, tenantTag, live);
        RecordOrphanPinSweep(LatticeMetrics.OrphanPinUnresolved, treeTag, tenantTag, unresolved);
        RecordOrphanPinSweep(LatticeMetrics.OrphanPinUnreadable, treeTag, tenantTag, unreadable);

        var retired = DecisionTotal(decisions, OrphanPinDecisionRetired);
        var retireFailed = DecisionTotal(decisions, OrphanPinDecisionRetireFailed);
        var deferred = DecisionTotal(decisions, OrphanPinDecisionDeferred);
        var refused = DecisionTotal(decisions, OrphanPinDecisionRefusedMalformedId)
            + DecisionTotal(decisions, OrphanPinDecisionRefusedAmbiguousPartition);
        if (retired > 0 || retireFailed > 0 || deferred > 0 || refused > 0)
        {
            logger.LogInformation(
                "WAL GC orphan sweep examined {Examined} durable materialiser pins on tree {Tree}: retired {Retired} ({RetiredOrphaned} orphaned, {RetiredNoDurableState} no durable state), failed to retire {RetireFailed}, deferred {Deferred} to a later sweep because the per-pass budget was spent, refused {Refused} whose consumer id is not provably the leaf's own, left {Live} belonging to live leaves. A non-zero deferred count means the backlog is still draining.",
                located.Count,
                treeId,
                retired,
                decisions[(OrphanPinDecisionRetired * SweepRetirementCauses.Length) + SweepCauseOrphaned],
                decisions[(OrphanPinDecisionRetired * SweepRetirementCauses.Length) + SweepCauseNoDurableState],
                retireFailed,
                deferred,
                refused,
                live);
        }

        if (retired > MaxOrphanRetirementAuditLines)
        {
            logger.LogInformation(
                "WAL GC orphan sweep retired {Retired} durable materialiser pins on tree {Tree} this pass; the first {Logged} are named individually above and the remaining {Suppressed} are not, to bound the audit log.",
                retired,
                treeId,
                MaxOrphanRetirementAuditLines,
                retired - MaxOrphanRetirementAuditLines);
        }

        async Task ClassifyAndRetireBatchAsync()
        {
            for (var i = 0; i < batch.Count; i++)
            {
                var consumerId = batch[i].Key;
                resolvable[i] = TryResolveLeafGrainId(treeId, consumerId, out var leafGrainId, out var partition);
                leafIds[i] = leafGrainId;
                partitions[i] = partition;
                if (!resolvable[i])
                {
                    reads[i] = new((LeafCheckpointSnapshot?)null);
                }
                else if (leafReads.TryGetValue(leafGrainId, out var snapshot))
                {
                    reads[i] = new(snapshot);
                }
                else
                {
                    if (!pendingReads.TryGetValue(leafGrainId, out var pending))
                    {
                        pending = ReadLeafSnapshotOrNullAsync(leafStateStorage!, leafGrainId, stoppingToken);
                        pendingReads.Add(leafGrainId, pending);
                        ObserveIfAbandoned(pending);
                    }

                    reads[i] = new(pending);
                }
            }

            for (var i = 0; i < batch.Count; i++)
            {
                var consumerId = batch[i].Key;
                var snapshot = await reads[i].ConfigureAwait(false);
                if (resolvable[i])
                {
                    leafReads[leafIds[i]] = snapshot;
                }
                var state = ClassifyLeafSnapshot(snapshot, partitions[i]).State;

                // Unresolved and unreadable are separated here rather than at
                // the read, because ReadBlockingPinStateAsync folds both onto
                // Unreadable - correct for a diagnostic, but this sweep must
                // distinguish "the id does not parse" from "the provider
                // failed" to be actionable.
                if (!resolvable[i])
                {
                    unresolved++;
                    continue;
                }

                // The read proves the PARSED grain is gone. It is only evidence
                // about the pin's publisher when the id is provably that leaf's
                // own (issue #4238), so the gate's verdict is taken for a husk;
                // the decision itself is the shared core's (issue #5349).
                var verdict = WalOrphanPinRetirementCore.IsHusk(state)
                    ? RetirementVerdict(treeId, consumerId)
                    : ConsumerIdVerdict.LeafPublished;
                var decision = WalOrphanPinRetirementCore.Decide(
                    state, verdict, budgetAvailable: attempted < MaxOrphanRetirementsPerPass);
                if (decision == OrphanPinRemovalDecision.KeepUnreadable)
                {
                    unreadable++;
                    continue;
                }

                if (decision == OrphanPinRemovalDecision.KeepLive)
                {
                    live++;
                    continue;
                }

                // Two opposite readings share the husk arm, so the cause travels
                // with every decision taken on it (issue #4246).
                var cause = state == WalGcBlockingPinState.Orphaned
                    ? SweepCauseOrphaned
                    : SweepCauseNoDurableState;

                if (decision is OrphanPinRemovalDecision.RefuseMalformedId
                    or OrphanPinRemovalDecision.RefuseAmbiguousPartition)
                {
                    // Left holding the floor and counted on a refusal arm of its
                    // own, so a parse defect surfaces there instead of as a
                    // deleted live pin.
                    decisions[(RefusalDecision(verdict) * SweepRetirementCauses.Length) + cause]++;
                    logger.LogWarning(
                        "WAL GC orphan sweep refused to retire materialiser pin {Consumer} on tree {Tree}: its leaf read {PinState}, but the gate judged the consumer id {Verdict} - not exactly one a leaf of this tree publishes under its registry-pinned WAL partition count - so the read is not evidence about the pin's publisher. The pin is left holding the floor (issues #4238, #4246).",
                        consumerId,
                        treeId,
                        state,
                        verdict);
                    continue;
                }

                if (decision == OrphanPinRemovalDecision.Defer)
                {
                    decisions[(OrphanPinDecisionDeferred * SweepRetirementCauses.Length) + cause]++;
                    continue;
                }

                attempted++;
                var removed = await RemovePinFromKeysAsync(treeId, consumerId, batch[i].Value, tokens, stoppingToken)
                    .ConfigureAwait(false);
                if (!removed)
                {
                    decisions[(OrphanPinDecisionRetireFailed * SweepRetirementCauses.Length) + cause]++;
                    continue;
                }

                decisions[(OrphanPinDecisionRetired * SweepRetirementCauses.Length) + cause]++;

                // The per-pin audit trail for the one WAL GC action that deletes
                // durable state (issue #4246). Bounded per pass: the summary
                // below names how many were not logged.
                if (auditLogged < MaxOrphanRetirementAuditLines)
                {
                    auditLogged++;
                    logger.LogInformation(
                        "WAL GC orphan sweep retired durable materialiser pin {Consumer} on tree {Tree} from {KeyCount} shard key(s): its leaf read {PinState}, cause {Cause} (issue #4246).",
                        consumerId,
                        treeId,
                        batch[i].Value.Count,
                        state,
                        SweepRetirementCauses[cause].Value);
                }
            }

            batch.Clear();
            pendingReads.Clear();
        }

        return CreateOutcome();

        WalOrphanPinSweepOutcome CreateOutcome() => new()
        {
            Classified = repairable.HasValue,
            RepairConsumerIds = repairable is { } set ? set.ConsumerIds.ToImmutableArray() : [],
            RequireOffsetAdvance = repairable is { } advance && advance.RequireOffsetAdvance.Count > 0
                ? advance.RequireOffsetAdvance.ToImmutableHashSet(StringComparer.Ordinal)
                : ImmutableHashSet<string>.Empty,
            PinPopulation = located.Count,
            PartitionPopulations = offsetPartitionPopulations?.ToImmutableDictionary(),
            OffsetPopulation = offsetPartitionPopulation,
        };
    }

    /// <summary>
    /// Removes one orphaned durable pin from exactly the read keys it was found
    /// under, each through the fence of the token taken before that key's pins
    /// were read (issue #5358).
    /// </summary>
    /// <remarks>
    /// A key whose fence refuses - the consumer was merged after its token, as
    /// a leaf re-created under the same grain id does at birth, or the pin
    /// grain's activation changed - keeps the pin and counts as a failed
    /// removal: the pin is re-examined by the next sweep, against a fresh read.
    /// Each key is attempted independently so an ordinary provider fault cannot
    /// abandon the rest, matching <c>LeafCursorReporter.RemoveDurablePinAsync</c>.
    /// A timeout aborts the sweep rather than publishing an incomplete census.
    /// An ordinary failure is logged and reported to the caller, which counts it on the
    /// <c>retire_failed</c> arm rather than as a retirement (issue #4246):
    /// retirement is a repair, not a precondition of the pass, and a pin left
    /// behind is simply re-examined by the next sweep.
    /// </remarks>
    /// <returns>
    /// <see langword="true"/> only when the pin was removed from every key; a
    /// failure or cancellation part-way returns <see langword="false"/>.
    /// </returns>
    private async Task<bool> RemovePinFromKeysAsync(
        string treeId,
        string consumerId,
        List<string> keys,
        IReadOnlyDictionary<string, BPlusTree.Grains.WalMaterialiserPinToken> tokens,
        CancellationToken stoppingToken)
    {
        var removedEverywhere = true;
        for (var i = 0; i < keys.Count; i++)
        {
            if (stoppingToken.IsCancellationRequested)
            {
                return false;
            }

            try
            {
                var removed = await Bounded(
                    grainFactory.GetGrain<BPlusTree.Grains.IWalMaterialiserPinGrain>(keys[i])
                        .RemoveIfUnmergedSinceAsync(consumerId, tokens[keys[i]]),
                    OrphanSweepOperationBudget, stoppingToken)
                    .ConfigureAwait(false);
                if (!removed)
                {
                    removedEverywhere = false;
                    logger.LogWarning(
                        "WAL GC refused to remove materialiser pin {Consumer} on tree {Tree} at shard key {GrainKey}: the pin was merged after the retirement read it - a leaf re-created under the same grain id seeds its pin under the same consumer id - or the pin grain reactivated since. It stays registered and the next sweep re-examines it (issue #5358).",
                        consumerId,
                        treeId,
                        keys[i]);
                }
            }
            catch (Exception ex) when (ex is not TimeoutException && !stoppingToken.IsCancellationRequested)
            {
                removedEverywhere = false;
                logger.LogWarning(
                    ex,
                    "WAL GC orphan sweep could not remove orphaned materialiser pin {Consumer} on tree {Tree} at shard key {GrainKey}; it stays registered and keeps flooring the trim point until a later sweep removes it.",
                    consumerId,
                    treeId,
                    keys[i]);
            }
        }

        var complete = removedEverywhere && !stoppingToken.IsCancellationRequested;
        if (complete)
        {
            await RetireAppendEpochEntryAsync(treeId, consumerId, stoppingToken).ConfigureAwait(false);
        }

        return complete;
    }

    /// <summary>
    /// Retires the cleared leaf's WAL append-epoch entry at the partition whose
    /// pin was just retired (epic #5605), under the same retirement token: this is
    /// the pin-retirement step of the design note, and the sweep that removes an
    /// entry left by a clear that could not retire it. The partition raises its
    /// retired floor above the entry and the leaf's epoch row before deleting it.
    /// The partition reads the epoch row itself, so the sweep issues no storage read
    /// of its own and its leaf-read admission is unaffected; a leaf with no row -
    /// one that never claimed, or whose clear already retired it - costs the
    /// partition that one read and no floor or entry I/O.
    /// Best effort: a leftover entry only ever sits above a re-claim, so a failure
    /// is logged and left.
    /// </summary>
    private async Task RetireAppendEpochEntryAsync(string treeId, string consumerId, CancellationToken stoppingToken)
    {
        if (!TryResolveLeafGrainId(treeId, consumerId, out var leafGrainId, out var partition))
        {
            return;
        }

        try
        {
            await Bounded(
                grainFactory.GetGrain<BPlusTree.Grains.IWalShardGrain>($"{treeId}/{partition}")
                    .RetireAppendEpochAsync(leafGrainId.GetGuidKey(), BPlusTree.Grains.WalAppendFenceRows.RowEpochUnread, CancellationToken.None),
                OrphanSweepOperationBudget, stoppingToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (!stoppingToken.IsCancellationRequested && BPlusTree.Grains.WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
        {
            // The partition is hosted by a silo whose build predates the fence, during
            // a rolling upgrade or a rollback: expected. The pin is already removed, so
            // no later sweep retries this; the entry is left in place, which is safe,
            // for the orphaned-row sweep (#5634).
            logger.LogDebug(
                "WAL GC could not retire the WAL append-epoch entry of materialiser pin {Consumer} on tree {Tree} at partition {Partition}: the partition's silo predates the append fence (epic #5605).",
                consumerId,
                treeId,
                partition);
        }
        catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
        {
            logger.LogWarning(
                ex,
                "WAL GC retired materialiser pin {Consumer} on tree {Tree} but could not retire its leaf's WAL append-epoch entry at partition {Partition}; the entry is left in place, which is safe (epic #5605).",
                consumerId,
                treeId,
                partition);
        }
    }

    /// <summary>
    /// Records one removal-decision arm of
    /// <see cref="LatticeMetrics.WalGcOrphanPinSweep"/>, with the cause the
    /// decision rested on (issue #4246). The single site both the zero primes
    /// and the real emissions route through, so the two carry an identical tag
    /// set by construction.
    /// </summary>
    private static void RecordOrphanPinDecision(
        in KeyValuePair<string, object?> status,
        in KeyValuePair<string, object?> cause,
        in KeyValuePair<string, object?> treeTag,
        in KeyValuePair<string, object?> tenantTag,
        long delta) =>
        LatticeMetrics.WalGcOrphanPinSweep.Add(
            delta,
            new System.Diagnostics.TagList { treeTag, status, cause, tenantTag });

    /// <summary>
    /// Records one arm of <see cref="LatticeMetrics.WalGcDriveOrphanPinRetirements"/>.
    /// The cause is always <see cref="LatticeMetrics.PinRetirementCauseNotDriven"/>:
    /// the drive's only route to a removal is a <c>NotDriven</c> verdict.
    /// </summary>
    private static void RecordDriveOrphanPinRetirement(
        in KeyValuePair<string, object?> status,
        in KeyValuePair<string, object?> treeTag,
        in KeyValuePair<string, object?> tenantTag,
        long delta) =>
        LatticeMetrics.WalGcDriveOrphanPinRetirements.Add(
            delta,
            new System.Diagnostics.TagList
            {
                treeTag,
                status,
                LatticeMetrics.PinRetirementCauseNotDriven,
                tenantTag,
            });

    /// <summary>Sums one decision arm of the sweep's decision tally over every cause.</summary>
    private static int DecisionTotal(int[] decisions, int decision)
    {
        var total = 0;
        for (var c = 0; c < SweepRetirementCauses.Length; c++)
        {
            total += decisions[(decision * SweepRetirementCauses.Length) + c];
        }

        return total;
    }

    /// <summary>
    /// The refusal arm a non-authorising gate verdict lands on. Throws on an
    /// unmapped verdict rather than folding it onto another arm.
    /// </summary>
    private static int RefusalDecision(ConsumerIdVerdict verdict) => verdict switch
    {
        ConsumerIdVerdict.MalformedId => OrphanPinDecisionRefusedMalformedId,
        ConsumerIdVerdict.AmbiguousPartition => OrphanPinDecisionRefusedAmbiguousPartition,
        _ => throw new ArgumentOutOfRangeException(nameof(verdict), verdict, "Not a refusal verdict."),
    };

    /// <summary>
    /// Records one <see cref="LatticeMetrics.WalGcOrphanPinSweep"/> arm.
    /// </summary>
    private static void RecordOrphanPinSweep(
        in KeyValuePair<string, object?> status,
        in KeyValuePair<string, object?> treeTag,
        in KeyValuePair<string, object?> tenantTag,
        long delta) =>
        LatticeMetrics.WalGcOrphanPinSweep.Add(delta, treeTag, status, tenantTag);

    /// <summary>
    /// Zero-primes every <see cref="LatticeMetrics.WalGcOrphanPinSweep"/> arm
    /// for one tree, once per process.
    /// </summary>
    /// <remarks>
    /// Without this, a tree that holds no orphans exports no series at all, and
    /// "the sweep found nothing" is indistinguishable from "the sweep is not
    /// running on this build" - which is precisely the ambiguity that let issue
    /// #3105 go undetected for days.
    /// </remarks>
    private void PrimeOrphanPinSweep(
        string treeId,
        in KeyValuePair<string, object?> treeTag,
        in KeyValuePair<string, object?> tenantTag)
    {
        if (!_primedOrphanSweepTrees.TryAdd(treeId, 0))
        {
            return;
        }

        for (var d = 0; d < OrphanPinDecisionStatuses.Length; d++)
        {
            for (var c = 0; c < SweepRetirementCauses.Length; c++)
            {
                RecordOrphanPinDecision(OrphanPinDecisionStatuses[d], SweepRetirementCauses[c], treeTag, tenantTag, 0);
            }
        }

        RecordOrphanPinSweep(LatticeMetrics.OrphanPinLive, treeTag, tenantTag, 0);
        RecordOrphanPinSweep(LatticeMetrics.OrphanPinUnresolved, treeTag, tenantTag, 0);
        RecordOrphanPinSweep(LatticeMetrics.OrphanPinUnreadable, treeTag, tenantTag, 0);
    }

    /// <summary>
    /// Parses a materialiser consumer id back into the grain id of the leaf
    /// that published it <i>and</i> the WAL partition the pin belongs to.
    /// </summary>
    /// <remarks>
    /// The partition is the half <see cref="TryResolveLeafGrainId(string, string, out GrainId)"/>
    /// discards, and it is exactly what the blocking-pin classifier needs: the
    /// leaf's durable checkpoint is per-partition, so a classification that did
    /// not know which partition blocked would have to guess one. A consumer id
    /// carrying no suffix is partition <c>0</c>, matching the legacy
    /// single-partition shape the unsuffixed form exists for.
    /// <para>
    /// The suffix is read against the tree's <b>registry-pinned</b> partition
    /// count (issue #4238), never the configured one. A tree whose count has not
    /// been resolved on this pass resolves nothing.
    /// </para>
    /// </remarks>
    private bool TryResolveLeafGrainId(string treeId, string consumerId, out GrainId leafGrainId, out int partition)
    {
        if (!_pinnedWalPartitions.TryGetValue(treeId, out var walPartitions))
        {
            leafGrainId = default;
            partition = 0;
            return false;
        }

        return WalFloorHolderReader.TryParseConsumerId(
            treeId, consumerId, walPartitions, out leafGrainId, out partition);
    }

    /// <summary>
    /// Whether a pin removal may act on <paramref name="consumerId"/> at all
    /// (issue #4238): only when it is exactly the id a leaf of this tree would
    /// publish under the tree's registry-pinned partition count. See
    /// <see cref="WalFloorHolderReader.IsLeafPublishedConsumerId"/>.
    /// </summary>
    private bool IsRetirableLeafConsumer(string treeId, string consumerId) =>
        RetirementVerdict(treeId, consumerId) == ConsumerIdVerdict.LeafPublished;

    /// <summary>
    /// The removal gate's verdict on <paramref name="consumerId"/> under the
    /// tree's registry-pinned partition count (issues #4238, #4246). A tree whose
    /// count has not been resolved on this pass has no partition to read the id
    /// against, so the verdict is <see cref="ConsumerIdVerdict.AmbiguousPartition"/>.
    /// </summary>
    private ConsumerIdVerdict RetirementVerdict(string treeId, string consumerId) =>
        _pinnedWalPartitions.TryGetValue(treeId, out var walPartitions)
            ? WalFloorHolderReader.ClassifyConsumerId(treeId, consumerId, walPartitions)
            : ConsumerIdVerdict.AmbiguousPartition;

    /// <summary>
    /// Resolves <paramref name="treeId"/>'s registry-pinned WAL partition count
    /// for this pass (issue #4238).
    /// </summary>
    /// <remarks>
    /// Through <see cref="BPlusTree.LatticeOptionsResolver.GetWalPartitionsAsync"/>,
    /// which <c>AddLattice</c> registers alongside this service; its cache makes
    /// this free after the first pass. The configured value is used only when no
    /// resolver was supplied, which is a direct construction rather than a silo.
    /// A resolve that faults clears the entry rather than keeping a stale or
    /// configured one, so the pass parses no consumer id and removes no pin.
    /// </remarks>
    private async Task RefreshPinnedWalPartitionsAsync(string treeId)
    {
        if (optionsResolver is null)
        {
            _pinnedWalPartitions[treeId] = Math.Max(1, optionsMonitor.Get(treeId).WalPartitions);
            return;
        }

        try
        {
            var pinned = await optionsResolver.GetWalPartitionsAsync(treeId).ConfigureAwait(false);
            _pinnedWalPartitions[treeId] = Math.Max(1, pinned);
        }
        catch (Exception ex)
        {
            _pinnedWalPartitions.TryRemove(treeId, out _);
            logger.LogWarning(
                ex,
                "WAL GC could not resolve the registry-pinned WAL partition count of tree {Tree}; this pass resolves no materialiser consumer id on it, so it reaches no leaf and removes no pin (issue #4238).",
                treeId);
        }
    }

    /// <summary>
    /// Classifies which durable-pin state each blocking consumer is in, without
    /// activating the leaf (issue #3042).
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Why this cannot ask the leaf.</b> The population being measured is
    /// precisely the population that will not activate - a leaf that could be
    /// activated would report a cursor, be <i>present</i> in the registry, and
    /// therefore be skipped by the floor before its pin was ever evaluated, so
    /// it could not have been the blocker. An instrument that needed the leaf
    /// live would measure only leaves that are not the problem, which is the
    /// same error as the coverage repair it exists to adjudicate. The read
    /// therefore goes straight to the storage provider, following the
    /// precedent set by <c>LeafCursorReporter.DirectStoreSlotAsync</c> - a path
    /// that exists specifically as the fallback for when the grain cannot be
    /// called.
    /// </para>
    /// <para>
    /// <b>Cost.</b> A leaf's durable state carries its projection, so this is
    /// not a cheap read. It is charged once per consumer per blocked episode,
    /// not once per pass: the result is latched on the consumer's budget, which
    /// lives on the episode observation and is discarded with it when the tree
    /// unblocks. A tree blocked for an hour at the cadence floor therefore pays
    /// for one read per blocker, not one per pass. The latch is deliberately
    /// not refreshed while an episode runs - a classification that changed would
    /// mean the leaf wrote durable state, which requires an activation, which
    /// would clear the block and end the episode.
    /// </para>
    /// <para>
    /// <b>Diagnostic only.</b> Nothing here feeds the trim predicate. A pass
    /// reclaims exactly the entries it would have reclaimed had this method not
    /// run, and a throw is swallowed into the <c>unreadable</c> arm rather than
    /// failing the pass.
    /// </para>
    /// </remarks>
    private async Task ClassifyBlockingPinsAsync(
        string treeId,
        IReadOnlyList<string> blockingConsumerIds,
        Dictionary<string, ConsumerReactivationBudget> budgets,
        KeyValuePair<string, object?> treeTag,
        KeyValuePair<string, object?> tenantTag,
        CancellationToken stoppingToken)
    {
        for (var i = 0; i < blockingConsumerIds.Count; i++)
        {
            if (stoppingToken.IsCancellationRequested)
            {
                return;
            }

            var consumerId = blockingConsumerIds[i];
            if (!budgets.TryGetValue(consumerId, out var budget) || budget.PinStateClassified)
            {
                continue;
            }

            // Latch before the read, not after. A read that throws must still
            // count exactly once - retrying it every pass would turn a single
            // unreadable leaf into an unbounded stream of storage calls on a
            // tree that is, by construction, blocked indefinitely.
            budgets[consumerId] = budget with { PinStateClassified = true };

            var resolved = TryResolveLeafGrainId(treeId, consumerId, out var leafGrainId, out var partition);
            var partitionTag = resolved
                ? partition.ToString(CultureInfo.InvariantCulture)
                : LatticeMetrics.PartitionUnknown;

            var state = resolved
                ? await ReadBlockingPinStateAsync(leafGrainId, partition, stoppingToken).ConfigureAwait(false)
                : WalGcBlockingPinState.Unreadable;

            // Latched on the budget so the episode's blocked warning can name
            // the category (issue #5570): a host logging at warning level never
            // sees the information-level line below.
            budgets[consumerId] = budgets[consumerId] with { PinState = state };

            // Prime this partition's other arms before recording the one that
            // resolved, so a reader sees a measured zero on the states that did
            // not apply rather than an absence they have to interpret.
            PrimeBlockingPinStates(partitionTag, treeTag, tenantTag);
            RecordBlockingPinState(state, partitionTag, treeTag, tenantTag);

            logger.LogInformation(
                "WAL GC classified blocking pin {Consumer} on tree {Tree} partition {Partition} as {PinState}. This is diagnostic only and does not change what the pass may trim.",
                    consumerId,
                    treeId,
                    partitionTag,
                    state);
        }
    }

    /// <summary>
    /// Offers one durable materialiser pin to a bounded ascending sample of the
    /// pins holding a tree's retention floor (issue #3158), ordered on the axis
    /// that floor is actually minimised over and deduplicated by leaf
    /// (issue #3178).
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Why the lowest pin is the right sample.</b> A retention floor is a
    /// <i>minimum</i> over every pin, so the lowest pins are the ones holding it
    /// and any pin above them is by definition not the answer to "what is
    /// pinning this tree". A sample drawn in enumeration order would be an
    /// arbitrary eight of tens of thousands and would almost never contain the
    /// holder.
    /// </para>
    /// <para>
    /// <b>The axis is the offset, and that is a correction (issue #3178).</b>
    /// This selector ranked on the frontier alone, while the method it feeds is
    /// documented - correctly - as classifying the pins holding the
    /// <i>offset</i> floor. Those are two independent minima over the same pin
    /// population: <c>ApplyDurableMaterialiserFloorAsync</c> folds the frontier
    /// half into the HLC cursor floor, and
    /// <c>ComputeMaterialiserOffsetFloorAsync</c> minimises the offset half,
    /// skipping every <c>-1</c>. A pin holding one is not in general the pin
    /// holding the other, so ranking on the frontier selected the wrong pins
    /// whenever the pass was stopping at <c>offset_floor</c> - which on the tree
    /// this issue was filed against was every stop reason it had. The frontier
    /// remains the secondary key, so a population whose offsets all tie (every
    /// pin at <c>-1</c>, the shape a never-trimmed tree carries) is ordered
    /// exactly as it was before.
    /// </para>
    /// <para>
    /// <b>Deduplicated by leaf, not by consumer id (issue #3178, AC 4).</b> A
    /// leaf publishes one pin per WAL partition, so a sample keyed by consumer
    /// id spends all eight of its places on <i>one</i> leaf of an eight-partition
    /// tree - and the reactivation touches those places license all resolve to
    /// that same leaf grain. Keeping only a leaf's lowest pin is what makes the
    /// cap a bound on leaves, and it costs no information: the lowest pin is the
    /// one holding the floor, and the drive is per leaf and partition-agnostic.
    /// </para>
    /// <para>
    /// <b>Bounded in memory as well as in reads.</b> <paramref name="candidates"/>
    /// never exceeds <paramref name="cap"/>, so enumerating a 52,224-pin tree
    /// costs a constant-size list and <c>O(population * cap)</c> comparisons
    /// rather than a sort over the population. This is the single point at which
    /// the read budget is enforced: the classification reads exactly the
    /// candidates this method admitted.
    /// </para>
    /// <para>
    /// <b>Ties break on the consumer id</b> so the sample is stable across
    /// sweeps. A tree whose pins are all <see cref="HybridLogicalClock.Zero"/> -
    /// the birth-seeded block pin, and the common shape on a tree that has never
    /// trimmed - would otherwise report a different eight holders every sweep
    /// purely from dictionary ordering, and a reader comparing two scrapes could
    /// not tell that from the population actually changing.
    /// </para>
    /// <para>
    /// A pin found under more than one read key is one pin to a reader, so a
    /// repeat offer for a pin already held is collapsed onto the lower of the
    /// two rather than admitted twice.
    /// </para>
    /// </remarks>
    /// <param name="candidates">The bounded ascending sample to offer into.</param>
    /// <param name="cap">The most places the sample may ever hold.</param>
    /// <param name="candidate">The pin being offered.</param>
    internal static void OfferFloorHolderCandidate(
        List<WalGcFloorHolderCandidate> candidates,
        int cap,
        WalGcFloorHolderCandidate candidate)
    {
        if (cap <= 0)
        {
            return;
        }

        for (var i = 0; i < candidates.Count; i++)
        {
            if (!candidates[i].SameLeafAs(candidate))
            {
                continue;
            }

            if (!candidate.Precedes(candidates[i]))
            {
                return;
            }

            // Re-insert rather than overwrite in place: the pin that just fell
            // is also the sort key, so leaving it where it sits would break the
            // ascending order every later offer depends on.
            candidates.RemoveAt(i);
            break;
        }

        var insertAt = candidates.Count;
        for (var i = 0; i < candidates.Count; i++)
        {
            if (candidate.Precedes(candidates[i]))
            {
                insertAt = i;
                break;
            }
        }

        if (insertAt >= cap)
        {
            return;
        }

        candidates.Insert(insertAt, candidate);
        if (candidates.Count > cap)
        {
            candidates.RemoveAt(candidates.Count - 1);
        }
    }

    /// <summary>
    /// Classifies the durable-pin state of pins holding per-partition
    /// materialiser offset floors, for a tree that reached the sweep without a
    /// floor-blocked report to name a blocker (issue #3158).
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>The gap this closes.</b>
    /// <see cref="LatticeMetrics.WalGcBlockingPinStates"/> is the only signal
    /// that names <i>which</i> durable pin holds a tree's WAL floor, and until
    /// this method existed it was reachable from exactly one place: the
    /// floor-blocked heal path. A tree classified <c>over_ceiling</c> produces
    /// no blocking report, so <see cref="ClassifyBlockingPinsAsync"/> was never
    /// called for it - and its driving argument being derived from that same
    /// report, calling it anyway would have iterated an empty list and recorded
    /// nothing. The diagnostic was therefore structurally unavailable on exactly
    /// the population it was built for: a tree earns <c>over_ceiling</c> by
    /// having a WAL that will not shrink. Measured on a live deployment as five
    /// arms, all zero, all under the reserved partition value
    /// <see cref="LatticeMetrics.PartitionNone"/>, against 1.07 GiB of retained
    /// WAL - the signature of priming and nothing since.
    /// </para>
    /// <para>
    /// <b>Both halves are addressed here, which is why this is not simply the
    /// other method called from a second site.</b> Reachability comes from the
    /// sweep, which issue #3154 already brought to the breach arm. The
    /// <i>input</i> comes from the sweep's own enumeration of the durable pin
    /// store - the only view of the true population, the floor's report being
    /// capped - so the candidates owe nothing to a report this tree does not
    /// have.
    /// </para>
    /// <para>
    /// <b>The read budget.</b> Resolved offset samples are partition-local. Each
    /// partition retains enough candidates for one distinct-leaf drive pass,
    /// and measured populations share any remaining tree budget proportionally;
    /// before measurement, the registry-pinned partition count sets the initial
    /// cap. The aggregate offset sample is bounded by the greater of the tree
    /// candidate budget and the active partition count times the per-pass touch
    /// budget. Unresolved positive-offset pins and pins holding no offset floor
    /// each have a separate bounded sample. Every admitted candidate costs one
    /// durable read; this bound is enforced by
    /// <see cref="OfferFloorHolderCandidate"/> when the samples are built.
    /// Coverage
    /// is then reported on
    /// <see cref="LatticeMetrics.WalGcFloorHolderClassification"/> so the small
    /// sample is visible as a small sample: without that denominator a handful
    /// of classifications on a 52,224-pin tree would read as a complete census,
    /// which is the same class of misreading - a primed zero taken for a
    /// measured one - that made this defect invisible.
    /// </para>
    /// <para>
    /// <b>Diagnostic, plus one action.</b> Nothing here feeds the trim
    /// predicate, and a failed read is swallowed into the <c>unreadable</c> arm
    /// by <see cref="ReadBlockingPinStateAsync"/> rather than failing the sweep.
    /// The returned list is the subset classified exactly
    /// <see cref="WalGcBlockingPinState.CheckpointedUncovered"/>, which issue
    /// #3164 drives into the existing reactivation remedy, plus the subset
    /// classified <see cref="WalGcBlockingPinState.CheckpointedCoverageUnknown"/>
    /// whose durable offset equals its partition's offset floor, which issue #3178
    /// drives into the same remedy for liveness rather than for coverage; see
    /// <see cref="_repairableFloorHolders"/>. It is a filter over what was
    /// already read and measured, not a second pass.
    /// </para>
    /// </remarks>
    private async Task<FloorHolderRepairSet> ClassifyFloorHolderPinsAsync(
        string treeId,
        List<WalGcFloorHolderCandidate> unusableHolders,
        SortedDictionary<int, List<WalGcFloorHolderCandidate>> offsetHolders,
        IReadOnlyDictionary<int, int> partitionPopulations,
        int offsetPopulation,
        int population,
        KeyValuePair<string, object?> treeTag,
        KeyValuePair<string, object?> tenantTag,
        Dictionary<GrainId, LeafCheckpointSnapshot?> leafReads,
        CancellationToken stoppingToken)
    {
        var classified = 0;
        var repairable = new List<string>();

        // The legacy admission instrument is tree-scoped, so it is charged as
        // admitted only when every sampled partition floor is admitted.
        var allPartitionFloorsAdmitted = true;
        var hasOffsetFloor = false;

        // The offset-axis admission cap uses the same proportional share as the
        // candidate sample, based on this sweep's measured offset-bearing pins.
        var perPartitionOffsetAdmissionBudget = MaxFloorHolderClassificationsPerSweep;
        // Lazily allocated. The offset-axis branch below admits nothing on the
        // overwhelming majority of sweeps - most classified holders are either
        // unusable or not on the floor - and this method runs per tree per
        // classifying sweep, so an unconditional set would be a per-sweep
        // allocation to hold nothing. The empty case is served by a shared
        // singleton instead.
        HashSet<string>? requireOffsetAdvance = null;
        var sampled = unusableHolders.Count;
        foreach (var partitionSample in offsetHolders.Values)
        {
            sampled += partitionSample.Count;
        }

        var logged = 0;

        // Process the global HLC-unusable sample first, then each ascending
        // partition-local offset sample. Each partition gets its own floor and
        // admission state: a blocked floor on one partition must neither hide
        // nor authorize candidates on another (issue #3611).
        using var partitionSamples = offsetHolders.GetEnumerator();
        var candidates = unusableHolders;
        long? offsetFloor = null;
        var floorAdmitted = false;
        var offsetAdmitted = 0;
        var sampleIndex = 0;
        var candidateIndex = 0;
        var partitionFloorPending = false;
        while (true)
        {
            if (candidateIndex >= candidates.Count)
            {
                if (partitionFloorPending)
                {
                    hasOffsetFloor = true;
                    allPartitionFloorsAdmitted &= floorAdmitted;
                    partitionFloorPending = false;
                }

                if (sampleIndex >= offsetHolders.Count)
                {
                    break;
                }

                partitionSamples.MoveNext();
                var partitionSample = partitionSamples.Current;
                candidates = partitionSample.Value;
                offsetFloor = partitionSample.Key >= 0 && candidates.Count > 0
                    ? candidates[0].Offset
                    : null;
                perPartitionOffsetAdmissionBudget = partitionSample.Key >= 0
                    && partitionPopulations.TryGetValue(partitionSample.Key, out var partitionPopulation)
                        ? ScaleFloorHolderPartitionBudget(
                            partitionPopulation,
                            offsetPopulation,
                            partitionPopulations.Count)
                        : MaxFloorHolderClassificationsPerSweep;
                floorAdmitted = false;
                offsetAdmitted = 0;
                candidateIndex = 0;
                sampleIndex++;
                partitionFloorPending = offsetFloor is not null;
                continue;
            }

            if (stoppingToken.IsCancellationRequested)
            {
                break;
            }

            var candidate = candidates[candidateIndex++];

            var consumerId = candidate.ConsumerId;
            var resolved = TryResolveLeafGrainId(treeId, consumerId, out var leafGrainId, out var partition);
            var partitionTag = resolved
                ? partition.ToString(CultureInfo.InvariantCulture)
                : LatticeMetrics.PartitionUnknown;

            var (state, durableCheckpoint) = resolved
                ? await ReadBlockingPinStateMemoisedAsync(leafReads, leafGrainId, partition, stoppingToken).ConfigureAwait(false)
                : (WalGcBlockingPinState.Unreadable, (long?)null);

            // Withdraw the one conclusion this arm has no premise for (issue
            // #3168). ReadBlockingPinStateAsync reports CheckpointedUncovered
            // from the persisted checkpoint ALONE; the "uncovered" half is never
            // measured, because coverage is per-activation in-memory state no
            // storage read can reach. What normally licenses it is knowing the
            // pin is unusable - the published pin is min(checkpoint, covered),
            // so unusable AND checkpoint >= 0 entails coverage is absent.
            //
            // The blocked arm has that premise by construction, because
            // ApplyDurableMaterialiserFloorAsync names a consumer only when its
            // pin is <= Zero. This arm does not: it runs only when the cursor
            // floor reports usable - i.e. precisely when NO dormant pin is
            // <= Zero - and it samples by lowest pin, not by usability. So the
            // pins here are the lowest, which is not the same property at all,
            // and asserting a coverage hole over them asserted it in the one
            // population structurally guaranteed not to have one.
            //
            // The same predicate the floor uses is applied per-pin here, against
            // the frontier and offset already in hand. It is not a proxy for the
            // floor's verdict but the identical test, and it has two halves
            // (issue #3605). A pin at <= Zero is unusable to the floor only when
            // it ALSO reports no durable offset: the #3094 exemption in
            // ApplyDurableMaterialiserFloorAsync treats a (<= Zero, offset >= 0)
            // consumer as covered, because the offset floor already speaks for
            // it. That pair is exactly what the #3453 never-written release
            // publishes, so demoting on the frontier alone claimed a coverage
            // hole over every released pin and drove a repair at a leaf the
            // floor had already exempted. Only a (<= Zero, offset < 0) pin whose
            // consumer is present in the live registry - which the floor skipped
            // before ever evaluating it - is genuinely unusable, and it alone
            // stays CheckpointedUncovered.
            //
            // Deliberately narrow. NeverCheckpointed, NoDurableState, Orphaned
            // and Unreadable are statements about the leaf or about the
            // measurement and hold whatever the pin is doing, so none of them is
            // touched. Only CheckpointedUncovered makes a compound claim whose
            // second conjunct was never read.
            if (state == WalGcBlockingPinState.CheckpointedUncovered
                && (candidate.Frontier > HybridLogicalClock.Zero || candidate.Offset >= 0))
            {
                state = WalGcBlockingPinState.CheckpointedCoverageUnknown;
            }

            // Same two-step as the blocked arm: prime this partition's other
            // arms before recording the one that resolved, so a zero on a state
            // reads as measured-and-not-this-state rather than as silence.
            PrimeBlockingPinStates(partitionTag, treeTag, tenantTag);
            RecordBlockingPinState(state, partitionTag, treeTag, tenantTag);

            // Issue #3199. Split the arm above by whether this candidate carried
            // a usable durable offset - the bit the sweep computed when it
            // routed the candidate into one of the two sample lists and then
            // discarded. The two cases have different remedies: an offset-
            // bearing pin is still driven for liveness when its offset equals
            // its partition offset floor (the branch below), while a pin reporting no
            // offset can never satisfy that equality, and the gate above
            // demoted it on its usable frontier alone (a no-offset pin at
            // <= Zero stays CheckpointedUncovered and never reaches this
            // split). Primed
            // on every classification rather than only on the recorded arm, so
            // an empty offset_absent slice is a measured absence.
            PrimeCoverageUnknownPinOffsets(partitionTag, treeTag, tenantTag);
            if (state == WalGcBlockingPinState.CheckpointedCoverageUnknown)
            {
                RecordCoverageUnknownPinOffset(
                    candidate.Offset >= 0, partitionTag, treeTag, tenantTag);
            }

            // Issue #4198. The same split, for the state that actually wedges a
            // tree. NeverCheckpointed is derived from the persisted checkpoint
            // alone and says nothing about the published offset, so this one arm
            // of blocking_pin_state covers two populations with opposite
            // meanings: the benign sentinel at offset -1, which constrains no
            // offset floor and clears as soon as the leaf checkpoints, and an
            // offset-BEARING candidate, which can hold its partition floor and
            // whose refusal there is terminal for that partition (issue #3258).
            // Primed on every classification rather than only on the recorded
            // arm, so an empty offset_usable slice - the wedge-free reading - is
            // a measured absence rather than silence.
            PrimeNeverCheckpointedPinOffsets(partitionTag, treeTag, tenantTag);
            if (state == WalGcBlockingPinState.NeverCheckpointed)
            {
                RecordNeverCheckpointedPinOffset(
                    candidate.Offset >= 0, partitionTag, treeTag, tenantTag);
            }

            classified++;

            // Collect the states a reactivation can repair (issue #3164), plus
            // the one it can advance (issue #3178). Both are exact equalities
            // and deliberately not a set: every other state either has nothing
            // to repair or must not be repaired. NeverCheckpointed is the
            // dangerous one - its leaf has no proven durable checkpoint, so
            // driving it toward coverage would convert a correct block into a
            // trim entitlement the leaf never earned. Orphaned has no leaf left
            // to activate and is the bulk sweep's business, NoDurableState has
            // no checkpoint to make a snapshot from, and Unreadable is an
            // unknown that must fail closed.
            //
            // Do NOT read "NeverCheckpointed" as "its pin is at the blocking
            // sentinel" (issue #3258). The state comes from the PERSISTED
            // checkpoint alone and says nothing about the published offset, so
            // a candidate in this state can and does sit in offsetHolders
            // carrying a real non-negative offset - the leaf applied and
            // published from max(persisted, pending) while activated, then
            // deactivated without persisting, and the durable pin store kept
            // what it published. When such a candidate HOLDS its partition floor
            // the refusal here is still correct, and it is also terminal for
            // that partition: every other candidate there is above the floor,
            // and the issue #3310 prefetch is gated on that floor's own
            // holder having been admitted, and the pin store merges
            // monotonic-max so nothing the leaf later does can lower it. That
            // partition's WAL is then permanently unreclaimable, which reads here as
            // floor_holder_admission{status="blocked"} climbing for ever. The
            // remedy is upstream, in what a leaf may publish durably; widening
            // this gate to admit it is the silent-data-loss change the
            // floor-holder fixtures exist to redden.
            if (state == WalGcBlockingPinState.CheckpointedUncovered)
            {
                repairable.Add(consumerId);

                // This arm is admitted irrespective of offset, so it is only
                // evidence about the FLOOR when this candidate is the one
                // holding it. A candidate drawn from the unusable list carries
                // offset -1 and constrains no offset floor, so the equality
                // below is correctly false for it. Unlike the coverage-unknown
                // arm this one carries no >= 0 guard, and does not need one:
                // the candidate offers partition on offset < 0 (see the split at
                // roughly line 4633), so offsetHolders holds only non-negative
                // offsets and the head of that partition's ascending sample can never be
                // negative. That guarantee lives ~750 lines from this risk,
                // hence the cross-reference.
                if (offsetFloor is { } uncoveredFloor && candidate.Offset == uncoveredFloor)
                {
                    floorAdmitted = true;
                }
            }
            else if (state == WalGcBlockingPinState.CheckpointedCoverageUnknown
                && candidate.Offset >= 0
                && offsetFloor is not null
                && (candidate.Offset == offsetFloor || floorAdmitted)
                && offsetAdmitted < perPartitionOffsetAdmissionBudget)
            {
                // Issue #3178. CheckpointedCoverageUnknown is not a coverage
                // defect and must not be driven as one - that is #3168's finding
                // and it stands. But the gate above only reaches this state by
                // way of two facts it did establish: the pin is USABLE (frontier
                // > Zero) and the leaf HAS durably checkpointed this partition
                // (ClassifyCheckpoint saw checkpoint >= 0). #3174's own note on
                // this enum arm names what remains: such a tree's "WAL floor is
                // held by a pin that is healthy and simply old, which is a
                // frontier-advance question rather than a coverage one". This is
                // that question, on the offset axis, and it has an answer.
                //
                // Advance requires an activation the leaf does not have. Leaf
                // projection checkpoints are scanned-through, not applied-through
                // (issue #2270): replay advances a leaf's checkpoint over entries
                // it does not own, and taking the MINIMUM over all leaves is what
                // makes that safe. Scan-through happens only DURING replay, so a
                // leaf that deactivates freezes its checkpoint at its exit
                // position. On a converged corpus nothing reactivates it, the
                // frozen pin is the minimum, and the tree's whole WAL is pinned
                // by a leaf that has consumed everything addressed to it. That
                // is a safety argument with no liveness bound, and this is the
                // bound.
                //
                // Admitted in ascending offset order, bounded by the candidate
                // budget (issue #3310). It was narrowed to the floor itself, and
                // that narrowing is now the binding constraint on any tree whose
                // pins do not share one offset.
                //
                // The reason it was narrowed, kept verbatim because it has to be
                // answered rather than dropped: "A pin ABOVE the offset floor is
                // by definition not what the trim stops at, so driving it spends
                // an activation to move something that was not in the way - the
                // exact waste #3168 measured."
                //
                // That is true of one sweep and false over an episode, and the
                // difference is the whole of this change. The offsets above the
                // floor are not an unrelated population: they are the NEXT
                // floors, in the order they will become the floor. Drive the
                // floor alone and the level below it becomes the floor, so the
                // pin that was "not in the way" is in the way on the very next
                // sweep, having spent one full ReactivationMinBlockAge waiting
                // to be allowed to matter. Driving it now is PREFETCH, not
                // waste - the activation is spent on a pin that is in the way,
                // merely not yet.
                //
                // That argument has a precondition, and it is enforced rather
                // than assumed: it holds only if the floor is actually going to
                // drain. So an above-floor candidate is admitted only once a
                // candidate AT the floor has been admitted this sweep
                // (floorAdmitted). If the floor is held by a leaf the gate
                // cannot drive - a never-checkpointed one above all - then the
                // level never drains, everything above it is genuinely not in
                // the way and stays that way, and driving it would be exactly
                // #3168's waste with none of the prefetch justification. That
                // partition admits nothing, as it did before.
                //
                // The ordering makes the test sound rather than approximate.
                // the current partition sample is ascending and offsetFloor is
                // its head, so every
                // candidate AT the floor - including ties - has been classified
                // before any candidate above it is considered. floorAdmitted is
                // therefore settled, not racing.
                //
                // This is also what keeps issue #3258 intact. Its instrument
                // rests on "if a partition floor's own holder is inadmissible,
                // nothing on that partition can be admitted", which is true
                // under equality only because every other candidate there sat
                // above the floor. Widening without this precondition would have made that
                // false, turned a terminal wedge into a tree that drives
                // candidates it can never benefit from, and quietly demoted a
                // wedge detector to a sweep counter.
                //
                // #3168's sample could not make the in-the-way distinction at
                // all, because it had "no usability filter and no floor filter
                // at all", so it could not separate a pin that will never be in
                // the way from one that will be shortly. Both filters are
                // retained - the >= 0 usability test directly above, and the
                // current partition's ascending sample, whose head IS the floor.
                // What changes is that the ordering is now used as an ordering
                // rather than collapsed to a point.
                //
                // MEASURED, on the live estate, and it is why this is a defect
                // rather than a tuning question. The admitted set under equality
                // is "every pin sitting on exactly one offset", so its width is
                // set by pin offset DISTRIBUTION and nothing else:
                // repo-context-vector-metadata, whose pins share a single
                // offset, admitted 166 per sweep; repo-context-vector-index,
                // with nine distinct offsets, admitted 1 to 3 - same binary,
                // same silo, same sweep. Spread is normal for a tree under
                // continuous ingest, whose leaves checkpoint at their own
                // offsets rather than as a bulk-written cohort, so the gate
                // starves exactly the trees that need it most. Its WAL grew to
                // 120.8% of its ceiling with zero decreasing intervals in sixty
                // minutes (issue #3310).
                //
                // Safety is unchanged, and this gate was never what supplied it -
                // the "Safety is unchanged and is not this gate's to give"
                // paragraph below still holds in full and is untouched.
                //
                // Nor can it re-open #3168's coverage hole, and this is the
                // structural reason rather than an argument: the coverage-hole
                // population is CheckpointedUncovered, which is a different
                // branch, is admitted unconditionally, and has never been gated
                // on floor equality at all - the offset test in that branch sets
                // only the floorAdmitted diagnostic bit. This branch is the one
                // asserting there is NO coverage hole, and the states that must
                // never be driven - NeverCheckpointed above all, whose leaf has
                // no proven durable checkpoint, so its block is correct rather
                // than a coverage hole - are excluded by the state
                // classification above and are untouched by any of this. Note
                // that exclusion is by STATE and not by offset: a
                // NeverCheckpointed candidate carrying a real offset is refused
                // here too, and when it holds the floor that refusal wedges the
                // tree permanently (issue #3258).
                //
                // The bound is the proportional share of the current offset-pin
                // population, so admission cannot outrun the tree-wide budget
                // that sizes the sample (issue #3279). It is not merely a
                // restatement of the sample cap: the cap was computed from the
                // PREVIOUS sweep's population, this from the current one, so on
                // a tree whose population shrank this is the tighter of the two -
                // the fail-safe direction. Work per pass is bounded separately
                // and is NOT widened: ReactivationTouchBudget still caps how many
                // leaves are driven, and it was measured at 1.4% utilisation on
                // the starved tree, so the activations this admits were already
                // granted and were going unspent.
                //
                // Safety is unchanged and is not this gate's to give. The drive
                // calls DriveStarvedCheckpointAsync, which replays the WAL since
                // the leaf's own checkpoint and republishes its pin. It cannot
                // advance a pin past an entry the leaf owns and has not applied,
                // because the pin is still resolved by ResolveDurablePinForPartition
                // as min(checkpoint, covered) and that is untouched. No trim
                // entitlement is granted here; a dormant leaf is merely made to
                // do the progress it would have made had it been activated.
                //
                // Admitted on the offset axis, and recorded as such (issue
                // #3185). The leaf's own verdict cannot grade this admission.
                // It is leaf-wide on all three of its inputs while the floor is
                // held by this one partition, and it reports the leaf's pins
                // usable rather than moved - which this candidate's pin already
                // was, by the gate directly above. Only this consumer's own
                // durable pin offset moving is evidence that anything happened,
                // so the drive is told to read it either side.
                repairable.Add(consumerId);
                requireOffsetAdvance ??= new HashSet<string>(StringComparer.Ordinal);
                requireOffsetAdvance.Add(consumerId);
                offsetAdmitted++;

                // Issue #3258, and the invariant that survives the widening
                // above. floorAdmitted still means strictly "the candidate
                // DEFINING this partition's floor cleared the gate", which is the
                // only question that instrument asks and the reason it reads
                // differently on a wedged tree than on a healthy one. Reaching
                // here no longer implies equality with the floor, so the test
                // that was structural must now be made explicitly - widening
                // admission while leaving this bare would charge "admitted" for
                // any candidate anywhere above the floor and silently convert a
                // wedge detector into a sweep counter.
                var admittedOnFloor = candidate.Offset == offsetFloor;
                if (admittedOnFloor)
                {
                    floorAdmitted = true;
                }

                // Issue #3310. How WIDE the admitted set was, split at the floor
                // so the widening's own contribution is separable from the
                // admission that predates it. This is the arm that distinguishes
                // a widening that works from one that silently admits nothing:
                // above_floor is precisely the population the equality gate used
                // to refuse, so it reading zero on a tree with a spread of
                // offsets means the change is inert.
                RecordFloorHolderOffsetAdmission(
                    admittedOnFloor
                        ? LatticeMetrics.FloorHolderOffsetAdmissionAtFloor
                        : LatticeMetrics.FloorHolderOffsetAdmissionAboveFloor,
                    treeTag,
                    tenantTag,
                    1);
            }

            if (logged < MaxFloorHolderClassificationsPerSweep)
            {
                // Bounded at the DIAGNOSTIC budget, not the remedy's candidate
                // budget, which is the whole point of having severed the two
                // (issue #3279). The pool now scales with the pin population,
                // but this line is a per-candidate Information-level record
                // whose purpose is to let a reader NAME the floor's holder, and
                // a reader needs a sample of that, not a census of up to
                // MaxFloorHolderRemedyCandidatesPerSample lines per tree per
                // sweep. Widening the remedy must not widen the log. The line
                // still reports {Sampled} as the true pool size, so the reader
                // can see that it is reading a sample and how large the pool it
                // was drawn from actually is.
                logged++;
                _floorHolderClassificationLogger.LogInformation(
                    "WAL GC classified floor-holding pin {Consumer} on tree {Tree} partition {Partition} as {PinState} at offset {PinOffset} (partition offset floor {OffsetFloor}, durable checkpoint {DurableCheckpoint}), from a sample of {Sampled} taken over {Population} durable pins. No floor-blocked report named a blocker on this tree, so this is the only signal naming what holds its WAL floor. The published pin is min(checkpoint, covered): a durable checkpoint EQUAL to the pin offset means the checkpoint is the binding term and is not advancing, while one far ABOVE it means coverage is the binding term and is not restamping - opposite faults with opposite remedies, which the pin offset alone cannot separate. A null checkpoint means none was read (unreadable, absent, or orphaned); coverage is per-activation state no storage read can reach, so it is deliberately not reported here. Diagnostic, except that a usable, durably-checkpointed pin sitting on the partition offset floor is driven for liveness (issue #3178), as are pins ABOVE it once that partition's floor holder has been admitted on the same sweep and within the partition's remedy candidate budget (issue #3310) - it does not change what the pass may trim.",
                    consumerId,
                    treeId,
                    partitionTag,
                    state,
                    candidate.Offset,
                    offsetFloor,
                    durableCheckpoint,
                    sampled,
                    population);
            }
        }

        if (partitionFloorPending)
        {
            hasOffsetFloor = true;
            allPartitionFloorsAdmitted &= floorAdmitted;
        }

        RecordFloorHolderClassification(
            LatticeMetrics.FloorHolderClassified, treeTag, tenantTag, classified);
        RecordFloorHolderClassification(
            LatticeMetrics.FloorHolderUnclassified, treeTag, tenantTag, Math.Max(0, population - classified));

        // Issue #3258. Prime every arm on every sweep that reaches the
        // classifier, before deciding which one to charge. Priming is what
        // makes the readings distinguishable: both verdict arms static at zero
        // means it ran and found no offset floor to admit, a climbing "blocked"
        // arm means it found one and refused it every time, and (issue #4227)
        // a climbing "unreached" arm means the tree's passes took the
        // floor-blocked heal arm and never got here. The arms are also primed
        // per tree in PrimeRetentionSeries, so the series exists for every
        // evaluated tree whether or not it ever reaches this method. Priming
        // the arm that is about to be charged is harmless, since a zero add is
        // a no-op once the series exists.
        PrimeFloorHolderAdmission(treeTag, tenantTag);

        // Issue #3310. Prime both width arms on every sweep that reaches the
        // classifier, for the same reason the admission arms are primed: a
        // widening that silently admits nothing must read as a measured zero
        // rather than as an absent series. Add(0) is idempotent, so priming an
        // arm that was also charged is a no-op.
        PrimeFloorHolderOffsetAdmission(treeTag, tenantTag);

        // Charged only when at least one offset floor actually exists. With no floor
        // there is no holder to admit or refuse, and charging "admitted" there
        // would report absence of work as success, while charging "blocked"
        // would report it as a wedge. Both are lies; the primed zeros are the
        // truth.
        if (hasOffsetFloor)
        {
            RecordFloorHolderAdmission(
                allPartitionFloorsAdmitted
                    ? LatticeMetrics.FloorHolderAdmissionAdmitted
                    : LatticeMetrics.FloorHolderAdmissionBlocked,
                treeTag,
                tenantTag,
                1);
        }

        return new FloorHolderRepairSet(repairable, requireOffsetAdvance ?? NoOffsetAdvanceRequired);
    }

    /// <summary>
    /// The shared empty admission set handed to every sweep that admitted no
    /// offset-axis holder, so the common case costs no allocation.
    /// </summary>
    private static readonly IReadOnlySet<string> NoOffsetAdvanceRequired =
        new HashSet<string>(StringComparer.Ordinal);

    /// <summary>
    /// Records one <see cref="LatticeMetrics.WalGcFloorHolderClassification"/>
    /// arm.
    /// </summary>
    private static void RecordFloorHolderClassification(
        KeyValuePair<string, object?> status,
        KeyValuePair<string, object?> treeTag,
        KeyValuePair<string, object?> tenantTag,
        long delta) =>
        LatticeMetrics.WalGcFloorHolderClassification.Add(delta, treeTag, status, tenantTag);

    /// <summary>
    /// Records one <see cref="LatticeMetrics.WalGcFloorHolderAdmission"/> arm
    /// (issue #3258).
    /// </summary>
    private static void RecordFloorHolderAdmission(
        KeyValuePair<string, object?> status,
        KeyValuePair<string, object?> treeTag,
        KeyValuePair<string, object?> tenantTag,
        long delta) =>
        LatticeMetrics.WalGcFloorHolderAdmission.Add(delta, treeTag, status, tenantTag);

    /// <summary>
    /// Publishes every <see cref="LatticeMetrics.WalGcFloorHolderAdmission"/>
    /// arm at zero for a tree, so a wedged tree reads as a static
    /// <c>blocked = 0</c> beside a moving sibling rather than as an absent
    /// series indistinguishable from a tree the classifier never reached
    /// (issue #3258), and a tree blocked before classification reads as a
    /// climbing <c>unreached</c> arm rather than as silence (issue #4227).
    /// </summary>
    private static void PrimeFloorHolderAdmission(
        KeyValuePair<string, object?> treeTag,
        KeyValuePair<string, object?> tenantTag)
    {
        RecordFloorHolderAdmission(LatticeMetrics.FloorHolderAdmissionAdmitted, treeTag, tenantTag, 0);
        RecordFloorHolderAdmission(LatticeMetrics.FloorHolderAdmissionBlocked, treeTag, tenantTag, 0);
        RecordFloorHolderAdmission(LatticeMetrics.FloorHolderAdmissionUnreached, treeTag, tenantTag, 0);
    }

    /// <summary>
    /// Records one <see cref="LatticeMetrics.WalGcFloorHolderOffsetAdmission"/>
    /// arm (issue #3310).
    /// </summary>
    private static void RecordFloorHolderOffsetAdmission(
        KeyValuePair<string, object?> status,
        KeyValuePair<string, object?> treeTag,
        KeyValuePair<string, object?> tenantTag,
        long delta) =>
        LatticeMetrics.WalGcFloorHolderOffsetAdmission.Add(delta, treeTag, status, tenantTag);

    /// <summary>
    /// Publishes both <see cref="LatticeMetrics.WalGcFloorHolderOffsetAdmission"/>
    /// arms at zero for a tree, so a sweep that admitted nothing above the floor
    /// reads as a measured zero rather than as an absent series (issue #3310).
    /// </summary>
    private static void PrimeFloorHolderOffsetAdmission(
        KeyValuePair<string, object?> treeTag,
        KeyValuePair<string, object?> tenantTag)
    {
        RecordFloorHolderOffsetAdmission(
            LatticeMetrics.FloorHolderOffsetAdmissionAtFloor, treeTag, tenantTag, 0);
        RecordFloorHolderOffsetAdmission(
            LatticeMetrics.FloorHolderOffsetAdmissionAboveFloor, treeTag, tenantTag, 0);
    }

    /// <summary>
    /// Reads one leaf's persisted projection checkpoint for a partition
    /// directly from the storage provider and maps it onto a
    /// <see cref="WalGcBlockingPinState"/>. Never activates the leaf.
    /// </summary>
    private async Task<WalGcBlockingPinState> ReadBlockingPinStateAsync(
        GrainId leafGrainId,
        int partition,
        CancellationToken stoppingToken)
        => (await ReadBlockingPinStateWithCheckpointAsync(leafGrainId, partition, stoppingToken)
            .ConfigureAwait(false)).State;

    /// <summary>
    /// As <see cref="ReadBlockingPinStateAsync"/>, but also returns the numeric
    /// persisted checkpoint the classification was derived from, or
    /// <see langword="null"/> when no checkpoint was read (the state was
    /// unreadable, absent, or orphaned).
    /// <para>
    /// <b>Why the number is surfaced and not just the state.</b> The published
    /// pin is <c>min(checkpoint, covered)</c>, and observing a minimum bounds
    /// BOTH of its arguments while identifying NEITHER. A floor-holding pin
    /// frozen at some offset is therefore consistent with two entirely
    /// different faults - a checkpoint that cannot advance, or coverage that
    /// cannot restamp - which call for opposite remedies, and no tree-scoped
    /// instrument can separate them because the quantity in dispute belongs to
    /// one partition of one leaf.
    /// </para>
    /// <para>
    /// <see cref="ClassifyCheckpoint(LeafNodeState, int)"/> already reads exactly that number and
    /// collapses it to an enum, so the read is free: this overload simply stops
    /// discarding it. Printed beside the pin offset on the floor-holder census
    /// line, it discriminates in one sweep - equality means the checkpoint is
    /// the binding term, and a checkpoint far above the pin means coverage is.
    /// Diagnostic only; nothing branches on it.
    /// </para>
    /// </summary>
    private async Task<(WalGcBlockingPinState State, long? Checkpoint)> ReadBlockingPinStateWithCheckpointAsync(
        GrainId leafGrainId,
        int partition,
        CancellationToken stoppingToken)
    {
        if (leafStateStorage is null)
        {
            // No storage provider on this silo. That is a property of the
            // measurement, not of the leaf, so it is reported as unreadable
            // rather than as an absence of durable state.
            return (WalGcBlockingPinState.Unreadable, null);
        }

        try
        {
            // The read itself is shared with the on-demand floor-holder probe
            // (issue #4195). It reads the tree id before the checkpoint, which is
            // the whole of issue #3105's diagnostic half: a husk that lost its
            // tree id classifies as Orphaned rather than as the repairable
            // 'checkpointed_uncovered' a retained checkpoint would otherwise
            // suggest. Both values derive from the same durable row, read once.
            return await WalFloorHolderReader.ReadLeafCheckpointAsync(leafStateStorage, leafGrainId, partition)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
        {
            logger.LogDebug(
                ex,
                "WAL GC could not read durable state for leaf {Leaf} to classify its blocking pin; counting it as unreadable. The pass is unaffected - this read is diagnostic only.",
                leafGrainId);

            return (WalGcBlockingPinState.Unreadable, null);
        }
    }

    /// <summary>
    /// As <see cref="ReadBlockingPinStateWithCheckpointAsync"/>, but reads each
    /// leaf at most once per orphan sweep (issue #5097).
    /// </summary>
    /// <remarks>
    /// <para>
    /// A leaf publishes one durable pin per WAL partition, so a sweep that read
    /// the leaf once per pin paid one storage read per (leaf, partition) pair -
    /// the partition count times more than the information required, because
    /// every partition's checkpoint lives on the same durable row. The first
    /// pin of a leaf starts the read; every later pin of the same leaf in the
    /// same sweep, whether in the floor-holder census or the retirement batch,
    /// awaits that read and classifies its own partition from the snapshot.
    /// </para>
    /// <para>
    /// The memo is scoped to one sweep and owned by its single logical flow, so
    /// it needs no synchronisation, and a read is never reused across sweeps:
    /// every sweep observes durable state at least as fresh as it did before.
    /// An ordinary storage fault is memoised as <see langword="null"/> and classifies every
    /// partition of that leaf as <see cref="WalGcBlockingPinState.Unreadable"/>,
    /// exactly as the per-pin read did, so the safety of the retirement gate is
    /// unchanged. Cancellation or an operation timeout aborts the sweep instead.
    /// </para>
    /// </remarks>
    internal async ValueTask<(WalGcBlockingPinState State, long? Checkpoint)> ReadBlockingPinStateMemoisedAsync(
        Dictionary<GrainId, LeafCheckpointSnapshot?> memo,
        GrainId leafGrainId,
        int partition,
        CancellationToken stoppingToken)
    {
        if (leafStateStorage is null)
        {
            return (WalGcBlockingPinState.Unreadable, null);
        }

        if (!memo.TryGetValue(leafGrainId, out var snapshot))
        {
            snapshot = await ReadLeafSnapshotOrNullAsync(leafStateStorage, leafGrainId, stoppingToken).ConfigureAwait(false);
            memo.Add(leafGrainId, snapshot);
        }

        return ClassifyLeafSnapshot(snapshot, partition);
    }

    private static (WalGcBlockingPinState State, long? Checkpoint) ClassifyLeafSnapshot(
        LeafCheckpointSnapshot? snapshot, int partition) =>
        snapshot is { } value
            ? WalFloorHolderReader.Classify(value, partition)
            : (WalGcBlockingPinState.Unreadable, null);

    /// <summary>
    /// Reads one leaf's checkpoint snapshot for
    /// <see cref="ReadBlockingPinStateMemoisedAsync"/>, mapping a non-timeout storage fault
    /// to <see langword="null"/> (unreadable) and logging it once per leaf.
    /// </summary>
    private async Task<LeafCheckpointSnapshot?> ReadLeafSnapshotOrNullAsync(
        IGrainStorage storage,
        GrainId leafGrainId,
        CancellationToken stoppingToken)
    {
        stoppingToken.ThrowIfCancellationRequested();
        try
        {
            // An abandoned provider call still owns its slot until it actually
            // completes. Repeated timeouts must not accumulate unbounded I/O.
            if (!_orphanLeafReadSlots.Wait(0))
            {
                throw new TimeoutException("The orphan sweep's leaf-read slots are occupied by unfinished storage calls.");
            }

            var read = WalFloorHolderReader.ReadLeafCheckpointSnapshotAsync(storage, leafGrainId);
            if (read.IsCompleted)
            {
                _orphanLeafReadSlots.Release();
            }
            else
            {
                _ = read.ContinueWith(
                    static (_, state) => { ((SemaphoreSlim)state!).Release(); },
                    _orphanLeafReadSlots, CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
            }

            return await Bounded(read, OrphanSweepOperationBudget, stoppingToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not TimeoutException && !stoppingToken.IsCancellationRequested)
        {
            logger.LogDebug(
                ex,
                "WAL GC could not read durable state for leaf {Leaf} to classify its blocking pins; counting them as unreadable. The pass is unaffected - this read is diagnostic only.",
                leafGrainId);

            return null;
        }
    }

    /// <summary>
    /// Maps a leaf's persisted projection checkpoint for one partition onto the
    /// two states that describe a real leaf.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This MIRRORS <c>BPlusLeafGrain.GetPersistedCheckpointForPartition</c>
    /// slot for slot, and that is the whole contract: the leaf resolves its own
    /// blocking pin from that accessor, so any other reading of the same
    /// durable row makes the classifier disagree with the leaf about the very
    /// condition it exists to name (issue #3157).
    /// </para>
    /// <para>
    /// Partition <c>0</c> therefore reads the SCALAR slot, guarded, and every
    /// higher partition reads the per-partition array. Partition <c>0</c>'s
    /// array slot is only ever a mirror the leaf writes alongside the scalar;
    /// reading it instead looks equivalent and is not, because the array carries
    /// no counterpart to <see cref="LeafNodeState.ProjectionCheckpointOffsetAssigned"/>
    /// and so cannot express the born-<c>0</c> ambiguity at all. A partition
    /// beyond the array's length, or with no array at all, has genuinely never
    /// been checkpointed under that layout.
    /// </para>
    /// <para>
    /// <b>The guard is load-bearing, not defensive.</b>
    /// <see cref="LeafNodeState.ProjectionCheckpointOffset"/> has no
    /// initializer, so it is born <c>0</c> rather than at the <c>-1</c>
    /// "nothing applied" sentinel every other partition uses, and Orleans omits
    /// default-valued members - so a leaf that has never checkpointed partition
    /// <c>0</c> persists nothing and reads back a <c>0</c> indistinguishable
    /// from a real checkpoint at offset <c>0</c> (issue #2703).
    /// <see cref="LeafNodeState.ProjectionCheckpointOffsetAssigned"/> is the
    /// only thing that separates them. Reading the raw scalar reports a
    /// never-checkpointed partition as <c>checkpointed_uncovered</c>: the arm
    /// that says "a snapshot repairs this", for the one population that has no
    /// repair and must keep its block pin. Measured on a live estate, that
    /// misread had a signature no other mechanism produces - four trees whose
    /// every partition read <c>never_checkpointed</c> except partition
    /// <c>0</c>, alone, reading <c>checkpointed_uncovered</c>.
    /// </para>
    /// <para>
    /// <b>The one deliberate divergence.</b> The leaf's
    /// <c>GetCurrentCheckpointForPartition</c> folds in the in-memory pending
    /// offsets on top of this accessor. Those are activation-scoped and not
    /// durable, and this classifier reads durable state precisely because it
    /// must never activate the leaf, so it cannot and must not see them. That
    /// costs nothing here: a leaf with pending offsets has a live activation,
    /// and a live activation reports a cursor, which removes it from the
    /// blocking set before its pin is ever classified.
    /// </para>
    /// </remarks>
    internal static WalGcBlockingPinState ClassifyCheckpoint(LeafNodeState state, int partition) =>
        ClassifyCheckpoint(ReadPersistedCheckpoint(state, partition));

    /// <summary>
    /// Classifies an already-resolved persisted checkpoint (see
    /// <see cref="ReadPersistedCheckpoint(LeafNodeState, int)"/>).
    /// </summary>
    /// <param name="checkpoint">The partition's persisted checkpoint, or <c>-1</c>.</param>
    /// <returns>The classification for that checkpoint.</returns>
    internal static WalGcBlockingPinState ClassifyCheckpoint(long checkpoint)
    {
        // >= 0 means the leaf durably applied up to that offset, so there is a
        // WAL offset it could honestly claim and the unusable pin is the
        // coverage half of min(checkpoint, covered) being absent - repairable.
        // < 0 is the sentinel for "nothing applied", and the blocking pin is
        // then correct by design rather than a defect.
        return checkpoint >= 0
            ? WalGcBlockingPinState.CheckpointedUncovered
            : WalGcBlockingPinState.NeverCheckpointed;
    }

    /// <summary>
    /// Reads one partition's persisted projection checkpoint from a durable
    /// leaf row exactly as the leaf's own accessor does, returning the
    /// <c>-1</c> "nothing applied" sentinel when the partition has never been
    /// checkpointed.
    /// <para>
    /// <b>Internal rather than private so the floor-holder census number can be
    /// gated.</b> This is the value reported beside the pin offset by
    /// <see cref="ReadBlockingPinStateWithCheckpointAsync"/>, and the whole
    /// worth of that diagnostic is that the number does not lie - in
    /// particular that partition <c>0</c>'s born-<c>0</c> ambiguity (issue
    /// #2703) reports the sentinel rather than a phantom checkpoint at
    /// offset <c>0</c>.
    /// </para>
    /// </summary>
    internal static long ReadPersistedCheckpoint(LeafNodeState state, int partition) =>
        ReadPersistedCheckpoint(
            state.ProjectionCheckpointOffset,
            state.ProjectionCheckpointOffsetAssigned,
            state.ProjectionCheckpointOffsetsByPartition,
            partition);

    /// <summary>
    /// Reads one partition's persisted checkpoint from the raw durable fields,
    /// with the same semantics as <see cref="ReadPersistedCheckpoint(LeafNodeState, int)"/>.
    /// Lets a <see cref="LeafCheckpointSnapshot"/> be classified without holding
    /// the whole leaf row (issue #5097).
    /// </summary>
    /// <param name="scalarOffset">Partition 0's scalar checkpoint slot.</param>
    /// <param name="scalarAssigned">Whether partition 0's scalar slot was ever assigned.</param>
    /// <param name="byPartition">The per-partition checkpoint array, or <see langword="null"/>.</param>
    /// <param name="partition">The partition to read.</param>
    /// <returns>The persisted checkpoint, or <c>-1</c> when never checkpointed.</returns>
    internal static long ReadPersistedCheckpoint(
        long scalarOffset,
        bool? scalarAssigned,
        long[]? byPartition,
        int partition)
    {
        if (partition == 0)
        {
            // An unassigned 0 is the type default, not progress. Resolve it the
            // conservative way and report the sentinel, exactly as
            // BPlusLeafGrain.GetPersistedCheckpointForPartition does.
            if (scalarOffset == 0 && scalarAssigned != true)
            {
                return -1L;
            }

            return scalarOffset;
        }

        if (byPartition is null || partition < 0 || partition >= byPartition.Length)
        {
            return -1L;
        }

        return byPartition[partition];
    }

    /// <summary>
    /// One tree's adaptive cadence state.
    /// </summary>
    /// <param name="IntervalTicks">The interval most recently selected for the tree, in ticks.</param>
    /// <param name="NextDueTicks">UTC tick count at which the tree becomes collectable again.</param>
    /// <param name="Generation">Pass counter that last observed the tree in the registry.</param>
    /// <param name="DeferredSince">
    /// When estate load shedding first deferred the tree's due pass (epic #6907,
    /// item #6912), or <see langword="null"/> while it is not deferred. Stamped by
    /// the gate at the first deferral and cleared only when the pass runs: a
    /// recovery in which the pass did not run, or a new shedding episode, leaves
    /// it, so the deferral's age keeps accruing toward overdue.
    /// </param>
    /// <param name="RecheckTicks">
    /// UTC tick count before which a deferred tree is not asked about again;
    /// <see cref="NextDueTicks"/> is left untouched, so the tree keeps its due time.
    /// </param>
    /// <param name="ResumeSpread">
    /// Whether this deferral has already been given its jittered resume time, so
    /// a resume spreads a deferred tree once rather than on every re-check.
    /// </param>
    private readonly record struct TreeCadence(
        long IntervalTicks,
        long NextDueTicks,
        int Generation,
        DateTimeOffset? DeferredSince = null,
        long RecheckTicks = 0,
        bool ResumeSpread = false);
}
