using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice;

/// <summary>
/// Estate load shedding for the WAL GC scheduler (epic #6907, item #6912).
/// </summary>
/// <remarks>
/// <para>
/// <b>What is deferred.</b> Before a due tree is collected the scheduler asks
/// <see cref="IEstateLoadGate"/> about the grain-state target that holds the
/// pin, offset and override-hold census
/// (<see cref="StorageTargetResolver.GrainStateTarget"/>). While it sheds the
/// whole pass is deferred: nothing of the pass runs, the tree keeps its due
/// time, and the deferral stamp the gate hands back is kept on the tree's
/// cadence and passed back on every re-check, so its age accrues until the gate
/// answers <see cref="EstateAdmissionDecision.Overdue"/> and the pass runs on a
/// trickle token. The stamp is cleared only when the pass runs; a recovery in
/// which the pass did not run, or a new shedding episode, leaves it. A WAL
/// partition whose own target sheds is skipped inside an admitted pass (see
/// <see cref="IWalGcPartitionShedding"/>), with a stamp of its own per target,
/// and the pass's blocked-leaf reactivation drives are one more item of
/// deferrable work over every target they touch. The coordinated orphan-pin
/// sweep, which reads the census on its coordinator grain's own timer rather
/// than inside a pass, asks for its own census admission through
/// <see cref="IWalOrphanPinSweepRunner.AdmitSweep"/>; a local fallback sweep
/// runs inside its pass and is covered by that pass's admission.
/// </para>
/// <para>
/// <b>What is never deferred.</b> An explicit <see cref="ILatticeWalGc.RunOnceAsync"/>
/// caller, which never reaches this code. Nothing here raises or lifts a hold:
/// a deleted tree's hold (#3930) and a resize's or undo's retention are passive
/// and stay in force across a deferred pass, a never_checkpointed pin is never
/// driven or lifted on shedding's account (#2692, #3258, #4198), and a deferred
/// census or a skipped partition is never read as an empty one - deferring a
/// pass only ever retains more WAL.
/// </para>
/// <para>
/// <b>Cadence.</b> A deferred tree is asked about again every
/// <see cref="_sheddingRecheck"/>, at most half the gate's trickle-contender
/// timeout so an overdue tree keeps its place in the oldest-first queue. The
/// first time a deferred tree finds its census target no longer shedding it is
/// given a jittered due time over <see cref="_resumeSpreadWindow"/> rather than
/// collected at once, so a resume is not a herd (#3402); the gate's paced
/// release then meters the passes that come due.
/// </para>
/// </remarks>
internal sealed partial class LatticeWalGcScheduler
{
    /// <summary>
    /// Per tree, the deferral stamp of each WAL storage target whose partitions
    /// a pass skipped, carried to the next pass so the skip ages toward overdue.
    /// Confined to the <see cref="ExecuteAsync"/> loop and pruned alongside
    /// <see cref="_cadence"/>.
    /// </summary>
    private readonly Dictionary<string, Dictionary<StorageTargetKey, DateTimeOffset>> _walTargetDeferrals =
        new(StringComparer.Ordinal);

    /// <summary>
    /// How long a deferred tree waits before it is asked about again: the
    /// cadence floor, capped at half of
    /// <see cref="EstateLoadTargetMachine.TrickleContenderTimeout"/>.
    /// </summary>
    private TimeSpan _sheddingRecheck = EstateLoadTargetMachine.TrickleContenderTimeout / 2;

    /// <summary>
    /// The window a resume spreads deferred trees over:
    /// <see cref="LatticeOptions.EstateLoadSheddingRecoveryWindow"/>, the time
    /// the target had to stay clean before it resumed.
    /// </summary>
    private TimeSpan _resumeSpreadWindow = LatticeOptions.DefaultEstateLoadSheddingRecoveryWindow;

    /// <summary>The census target, once resolved.</summary>
    private StorageTargetKey _censusTarget;

    /// <summary>The estate load gate this scheduler was built with, if any. For the DI wiring guard.</summary>
    internal IEstateLoadGate? EstateLoadGate => estateLoadGate;

    /// <summary>The storage target resolver this scheduler was built with, if any. For the DI wiring guard.</summary>
    internal StorageTargetResolver? StorageTargets => storageTargets;

    /// <inheritdoc/>
    /// <remarks>
    /// Read off the coordinator grain's turn rather than the scheduler loop. The
    /// census target it may resolve is one reference wide, so a racing first
    /// read sees either the empty key or the whole resolved one.
    /// </remarks>
    EstateAdmission IWalOrphanPinSweepRunner.AdmitSweep(DateTimeOffset? deferredSince) =>
        estateLoadGate is { IsEnabled: true } gate
            ? gate.TryAdmit(EstateWorkKind.WalGcPass, CensusTarget, deferredSince)
            : EstateAdmission.Admit(deferredSince);

    /// <summary>
    /// Reads the load-shedding cadence once at start, alongside the scheduler's
    /// own cadence knobs.
    /// </summary>
    /// <param name="options">The default (unnamed) options.</param>
    /// <param name="minInterval">The scheduler's effective cadence floor.</param>
    private void ConfigureLoadShedding(LatticeOptions options, TimeSpan minInterval)
    {
        var recheckCeiling = EstateLoadTargetMachine.TrickleContenderTimeout / 2;
        _sheddingRecheck = minInterval > TimeSpan.Zero && minInterval < recheckCeiling ? minInterval : recheckCeiling;
        _resumeSpreadWindow = options.EstateLoadSheddingRecoveryWindow > TimeSpan.Zero
            ? options.EstateLoadSheddingRecoveryWindow
            : _sheddingRecheck;
    }

    /// <summary>
    /// The grain-state target that holds the pin, offset and override-hold
    /// census, or the empty key - which never sheds - when no
    /// <see cref="StorageTargetResolver"/> is registered.
    /// </summary>
    private StorageTargetKey CensusTarget
    {
        get
        {
            if (!_censusTarget.IsEmpty || storageTargets is null)
            {
                return _censusTarget;
            }

            try
            {
                _censusTarget = storageTargets.GrainStateTarget;
            }
            catch (Exception ex)
            {
                logger.LogDebug(ex, "WAL GC could not resolve the grain-state storage target; its passes are not shed on census load.");
            }

            return _censusTarget;
        }
    }

    /// <summary>
    /// Decides whether a due tree's pass runs now (epic #6907, item #6912).
    /// </summary>
    /// <param name="treeId">The due tree.</param>
    /// <param name="cadence">The tree's cadence; updated in place when the pass is deferred.</param>
    /// <param name="nowTicks">The pass's UTC tick count.</param>
    /// <param name="shedding">The pass's shedding scope when it runs and a gate is enabled; otherwise <see langword="null"/>.</param>
    /// <returns><see langword="false"/> when the pass is deferred; <paramref name="cadence"/>'s re-check then says when to ask again.</returns>
    private bool TryAdmitPass(string treeId, ref TreeCadence cadence, long nowTicks, out PassShedding? shedding)
    {
        shedding = null;
        if (estateLoadGate is not { IsEnabled: true } gate)
        {
            return true;
        }

        if (cadence.RecheckTicks > nowTicks)
        {
            return false;
        }

        var census = CensusTarget;

        // Paced resume (#3402): the first re-check that finds the census target
        // no longer shedding moves the tree to a jittered point in the resume
        // window instead of collecting it with every other deferred tree.
        if (cadence.DeferredSince is not null
            && !cadence.ResumeSpread
            && gate.GetState(census) != EstateLoadState.Shedding)
        {
            cadence = cadence with { RecheckTicks = nowTicks + ResumeSpreadTicks(), ResumeSpread = true };
            return false;
        }

        var admission = gate.TryAdmit(EstateWorkKind.WalGcPass, census, cadence.DeferredSince);
        if (!admission.MayRun)
        {
            if (cadence.DeferredSince is null)
            {
                logger.LogDebug(
                    "WAL GC deferred its pass of tree {Tree}: the census target {Target} is shedding estate load. The tree keeps its due time.",
                    treeId,
                    census.Value);
            }

            cadence = cadence with
            {
                DeferredSince = admission.DeferredSince,
                RecheckTicks = nowTicks + _sheddingRecheck.Ticks,
                ResumeSpread = cadence.ResumeSpread && gate.GetState(census) != EstateLoadState.Shedding,
            };
            return false;
        }

        _walTargetDeferrals.TryGetValue(treeId, out var walDeferrals);
        shedding = new PassShedding(gate, census, admission, walDeferrals);
        return true;
    }

    /// <summary>
    /// A uniform offset into the resume window, in whole milliseconds and at
    /// least one: <see cref="Task.Delay(TimeSpan, TimeProvider, CancellationToken)"/>
    /// waits whole milliseconds, so a sub-millisecond remainder would wake the
    /// loop just short of the re-check and spin on a zero wait until the clock
    /// caught up.
    /// </summary>
    private long ResumeSpreadTicks() =>
        TimeSpan.FromMilliseconds(Math.Max(1d, Math.Floor(_resumeSpreadWindow.TotalMilliseconds * Random.Shared.NextDouble()))).Ticks;

    /// <summary>
    /// Returns every admission the pass held and keeps the deferral stamps of
    /// the WAL targets it skipped for the tree's next pass.
    /// </summary>
    /// <param name="treeId">The collected tree.</param>
    /// <param name="shedding">The pass's shedding scope, if any.</param>
    private void CompletePass(string treeId, PassShedding? shedding)
    {
        if (shedding is null)
        {
            return;
        }

        if (shedding.Complete() is { Count: > 0 } deferrals)
        {
            _walTargetDeferrals[treeId] = deferrals;
        }
        else
        {
            _walTargetDeferrals.Remove(treeId);
        }
    }

    /// <summary>
    /// Runs the tree's GC pass, letting it skip the partitions of a shedding WAL
    /// target when the collector supports it.
    /// </summary>
    private Task<LatticeWalGcReport> RunGcAsync(string treeId, PassShedding? shedding, CancellationToken stoppingToken) =>
        shedding is not null && gc is IWalGcPartitionShedding sheddable
            ? sheddable.RunOnceAsync(treeId, shedding, stoppingToken)
            : gc.RunOnceAsync(treeId, stoppingToken);

    /// <summary>
    /// One admitted pass's view of estate load shedding (epic #6907, item
    /// #6912): the census admission that let it run, the WAL targets it asked
    /// about and which of them it skipped, and every admission it holds until it
    /// completes.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Covered targets.</b> An overdue admission holds the target's single
    /// trickle token for the rest of the pass. The pass's drives are part of the
    /// same pass and run after the GC returns, so they run under that token too
    /// rather than queueing behind it: asking for the token again would refuse
    /// them while their own pass holds it, which under perpetual shedding would
    /// defer them for ever.
    /// </para>
    /// <para>
    /// Locked because a GC run abandoned by the scheduler's bounded await can
    /// still ask about a partition after the pass completed; it is then refused,
    /// which retains the partition and holds no admission past the pass.
    /// </para>
    /// </remarks>
    private sealed class PassShedding : IWalGcPartitionAdmission
    {
        private readonly IEstateLoadGate _loadGate;
        private readonly StorageTargetKey _censusTarget;
        private readonly EstateAdmission _passAdmission;

        // Every target the pass touched, census first; also the lock.
        private readonly List<StorageTargetKey> _targets = [];
        private List<StorageTargetKey>? _covered;
        private List<StorageTargetKey>? _skipped;
        private List<EstateAdmission>? _overdue;
        private Dictionary<StorageTargetKey, DateTimeOffset>? _walDeferrals;
        private bool _completed;

        /// <summary>Creates the scope of one admitted pass.</summary>
        /// <param name="loadGate">The silo's estate load gate.</param>
        /// <param name="censusTarget">The census target the pass was admitted on.</param>
        /// <param name="passAdmission">The census admission; disposed when the pass completes.</param>
        /// <param name="walDeferrals">The tree's carried WAL-target deferral stamps, updated in place.</param>
        public PassShedding(
            IEstateLoadGate loadGate,
            StorageTargetKey censusTarget,
            EstateAdmission passAdmission,
            Dictionary<StorageTargetKey, DateTimeOffset>? walDeferrals)
        {
            _loadGate = loadGate;
            _censusTarget = censusTarget;
            _passAdmission = passAdmission;
            _walDeferrals = walDeferrals;
            if (!censusTarget.IsEmpty)
            {
                _targets.Add(censusTarget);
                if (passAdmission.Decision == EstateAdmissionDecision.Overdue)
                {
                    _covered = [censusTarget];
                }
            }
        }

        /// <summary>Whether the pass skipped the partitions of at least one shedding WAL target.</summary>
        public bool SkippedAnyPartition
        {
            get
            {
                lock (_targets)
                {
                    return _skipped is { Count: > 0 };
                }
            }
        }

        /// <inheritdoc />
        public bool MayCollect(StorageTargetKey target)
        {
            if (target.IsEmpty)
            {
                return true;
            }

            lock (_targets)
            {
                if (_completed)
                {
                    return false;
                }

                // The census target's own admission already let this pass run.
                if (target == _censusTarget)
                {
                    return true;
                }

                if (_targets.Contains(target))
                {
                    return _skipped is null || !_skipped.Contains(target);
                }

                _targets.Add(target);
                DateTimeOffset? since = _walDeferrals is not null && _walDeferrals.TryGetValue(target, out var stamp)
                    ? stamp
                    : null;
                var admission = _loadGate.TryAdmit(EstateWorkKind.WalGcPass, target, since);
                if (!admission.MayRun)
                {
                    _walDeferrals ??= new Dictionary<StorageTargetKey, DateTimeOffset>();
                    _walDeferrals[target] = admission.DeferredSince!.Value;
                    (_skipped ??= []).Add(target);
                    return false;
                }

                _walDeferrals?.Remove(target);

                // Only an overdue admission holds anything to return: an
                // ordinary one's Dispose is a no-op, so it is not kept.
                if (admission.Decision == EstateAdmissionDecision.Overdue)
                {
                    (_overdue ??= []).Add(admission);
                    (_covered ??= []).Add(target);
                }

                return true;
            }
        }

        /// <summary>
        /// Asks the gate whether the pass's reactivation drives may run: one
        /// item of <see cref="EstateWorkKind.GcReactivationDrive"/> work over
        /// every target the pass touched that it does not already hold a trickle
        /// token for.
        /// </summary>
        /// <param name="deferredSince">The drives' carried deferral stamp.</param>
        /// <returns>The admission; dispose it once the drives have settled.</returns>
        public EstateAdmission AdmitDrives(DateTimeOffset? deferredSince)
        {
            StorageTargetKey[] uncovered;
            lock (_targets)
            {
                if (_covered is null)
                {
                    // Nothing is covered, so every target gates the drives. The
                    // GC has returned before the heal starts, so the list is not
                    // written while the gate reads it.
                    return _loadGate.TryAdmit(
                        EstateWorkKind.GcReactivationDrive,
                        System.Runtime.InteropServices.CollectionsMarshal.AsSpan(_targets),
                        deferredSince);
                }

                uncovered = new StorageTargetKey[_targets.Count - _covered.Count];
                for (int i = 0, u = 0; i < _targets.Count; i++)
                {
                    if (!_covered.Contains(_targets[i]))
                    {
                        uncovered[u++] = _targets[i];
                    }
                }
            }

            return _loadGate.TryAdmit(EstateWorkKind.GcReactivationDrive, uncovered, deferredSince);
        }

        /// <summary>Whether any target the pass touched is shedding now.</summary>
        public bool AnyTargetShedding()
        {
            lock (_targets)
            {
                for (var i = 0; i < _targets.Count; i++)
                {
                    if (_loadGate.GetState(_targets[i]) == EstateLoadState.Shedding)
                    {
                        return true;
                    }
                }
            }

            return false;
        }

        /// <summary>
        /// Ends the pass: returns every trickle token it held, refuses any later
        /// partition question, and hands back the tree's WAL-target deferral
        /// stamps.
        /// </summary>
        /// <returns>The stamps to carry to the tree's next pass, or <see langword="null"/>.</returns>
        public Dictionary<StorageTargetKey, DateTimeOffset>? Complete()
        {
            List<EstateAdmission>? overdue;
            Dictionary<StorageTargetKey, DateTimeOffset>? deferrals;
            lock (_targets)
            {
                if (_completed)
                {
                    return _walDeferrals;
                }

                _completed = true;
                overdue = _overdue;
                _overdue = null;
                deferrals = _walDeferrals;
            }

            _passAdmission.Dispose();
            if (overdue is not null)
            {
                foreach (var admission in overdue)
                {
                    admission.Dispose();
                }
            }

            return deferrals;
        }
    }
}
