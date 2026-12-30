using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Estate load shedding for the coverage-lag timer's drives (epic #6907, item #6913).
/// <para>
/// The stall, fast-stall, starved and reported-bound catch-up drives are most of the
/// background replay traffic a resident estate makes, and until now they stepped aside
/// only for replays queued on the gate (#5851, BH3). Each drive now also asks the estate
/// load gate (<see cref="IEstateLoadGate"/>), before it reads the log, whether the storage
/// it would touch is shedding. A drive the gate defers is treated exactly as one that yields to queued
/// replays: it takes no replay permit and reads nothing, its owed catch-up stays
/// owed and its residency hold renews (<see cref="NoteOwedCatchUpDriveDenied"/>), the
/// reported-bound catch-up is re-armed (N1), and the stall evidence is not spent, so the
/// next stall check offers the drive again. Nothing new is persisted.
/// </para>
/// <para>
/// <b>Targets.</b> A drive touches the WAL accounts of the partitions it would read and
/// the grain-state account its bank persists to. A reported-bound catch-up reads only the
/// partitions still owing a read (#5941); every other arm may replay any partition. The
/// accounts are named from the placement pin this silo last read for the tree
/// (<see cref="StorageTargetResolver.TryResolveObservedWalPartition"/>), so naming them
/// makes no grain or storage call.
/// </para>
/// <para>
/// <b>Overdue.</b> The leaf keeps one deferral stamp, the time its drive was first
/// deferred, and passes it back on every opportunity, so the gate answers
/// <see cref="EstateAdmissionDecision.Overdue"/> once the drive has been deferred for
/// <see cref="LatticeOptions.EstateLoadSheddingMaxDeferral"/>. An overdue drive runs as
/// any other does, still admitted to the replay gate's GC share. The stamp is cleared
/// once a drive has run, or once the stall check finds the drive no longer owed
/// (<see cref="ForgetCoverageLagDriveDeferralIfNotOwed"/>). A drive the gate admitted
/// but that did not run - refused by the replay gate, say - keeps it, so contention
/// cannot restart its deferral age.
/// </para>
/// <para>
/// <b>Never deferred.</b> Only the coverage-lag timer's drives consult the gate, and only
/// for a read of the log. The consistent cut a drive begins with
/// (<see cref="TryAdvanceCheckpointFromCutAsync"/>) reads none, and settles most drives: a
/// leaf is mostly behind what other leaves have logged. Such a drive stores its new position
/// and is over. When it waited for the gate as well, the leaves stood still while the log
/// went on, and the next opening of each read all of it (issue #7131). The
/// tick's own bank step, the deactivation checkpoint persist, coverage capture, pin
/// publish and activation replays do not. A full pass that finds the leaf stalled ends
/// before its bank step, because the drive stores what it has read. So a stall drive the
/// gate defers takes that step itself, from what the leaf already holds.
/// Nor does the link of a division whose report was
/// lost: the capture a drive ends in makes it, so a deferred drive makes it itself
/// (issue #7072). Nor does the read a leaf owes above the head it opened at: until then it
/// may answer without an acknowledged write (issue #6979).
/// </para>
/// <para>
/// <b>Residency.</b> A deferred drive is owed only in this activation's memory, so a leaf
/// that idled out while its drive was deferred left the debt to the read that next
/// activated it, on the foreground path: deferral did not save the work, it moved it there
/// and let it grow. A leaf whose drive of any arm the gate defers is therefore held
/// resident while the deferral stands, as an owed catch-up already is (#6166): from the
/// first deferral, renewed on each coverage-lag tick, and released once the stamp is
/// cleared - the drive ran, or is no longer owed. The two holds share the activation's
/// one keep-alive through <see cref="RequestResidency"/>, so ending either keeps the other.
/// The hold is bounded by construction: it renews only until it has stood for
/// <see cref="LatticeOptions.EstateLoadSheddingMaxDeferral"/>, so it lapses at most
/// <see cref="OwedCatchUpResidencyHold"/> later even when the stamp outlives the maximum
/// deferral - an overdue drive waiting its turn for a trickle token, or refused by the
/// replay gate. Memory stays bounded as before: the resident working set and the runtime's
/// memory-pressure collection deactivate a leaf explicitly, which no keep-alive delays.
/// With shedding disabled or no gate registered nothing is deferred, so nothing is held.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>The coverage-lag tick's arm label for a stalled-checkpoint drive found by the full pass (#3389).</summary>
    internal const string StalledDriveArm = "arm=stalled-drive";

    /// <summary>The coverage-lag tick's arm label for a stalled-checkpoint drive found by the fast stall check (#6145).</summary>
    internal const string FastStalledDriveArm = "arm=stalled-drive-fast";

    /// <summary>The coverage-lag tick's arm label for the read a leaf owes above the head it opened at (#6979), which never yields.</summary>
    internal const string OwedReadArm = "arm=owed-read";

    /// <summary>Whether <see cref="_estateLoadGate"/> and <see cref="_estateLoadTargets"/> have been resolved.</summary>
    private bool _estateLoadSheddingResolved;

    /// <summary>The silo's estate load gate, or <see langword="null"/> when none is registered.</summary>
    private IEstateLoadGate? _estateLoadGate;

    /// <summary>The silo's storage target resolver, or <see langword="null"/> when none is registered.</summary>
    private StorageTargetResolver? _estateLoadTargets;

    /// <summary>
    /// The targets of the drive being admitted: one per distinct WAL account it would read,
    /// and the grain-state account. Activation memory, sized on first use and reused.
    /// </summary>
    private StorageTargetKey[]? _coverageLagDriveTargets;

    /// <summary>
    /// When this activation's coverage-lag drive was first deferred by the estate load
    /// gate, or <see langword="null"/> when none is deferred: never deferred, run since, or
    /// no longer owed.
    /// </summary>
    private DateTimeOffset? _coverageLagDriveDeferredSince;

    /// <summary>Test seam: the deferral stamp the next coverage-lag drive presents to the gate.</summary>
    internal DateTimeOffset? CoverageLagDriveDeferredSinceForTest => _coverageLagDriveDeferredSince;

    /// <summary>
    /// When this activation's shed-drive residency hold began, a
    /// <see cref="System.Diagnostics.Stopwatch"/> timestamp; 0 when it holds none. Set at
    /// the deferral that stamps <see cref="_coverageLagDriveDeferredSince"/> and cleared
    /// with that stamp, so it never stands without one.
    /// </summary>
    private long _shedDriveResidencySince;

    /// <summary>Whether the current shed-drive hold has stood its bound and stopped renewing; counted once.</summary>
    private bool _shedDriveResidencyLapsed;

    /// <summary>Test seam: overrides the shed-drive hold's bound, <see cref="LatticeOptions.EstateLoadSheddingMaxDeferral"/>.</summary>
    internal TimeSpan? MaxShedDriveResidencyForTest { get; set; }

    /// <summary>Whether a shed coverage-lag drive's hold is keeping this activation resident: held and not lapsed.</summary>
    private bool IsHoldingResidentForShedDrive => _shedDriveResidencySince != 0 && !_shedDriveResidencyLapsed;

    /// <summary>
    /// Test seam: the estate load gate and storage target resolver the coverage-lag drives
    /// use, in place of the ones resolved from the activation's services.
    /// </summary>
    internal void UseEstateLoadSheddingForTest(IEstateLoadGate? gate, StorageTargetResolver? targets = null)
    {
        _estateLoadGate = gate;
        _estateLoadTargets = targets;
        _estateLoadSheddingResolved = true;
    }

    /// <summary>
    /// Asks the estate load gate whether a coverage-lag drive of <paramref name="arm"/>
    /// may run now (#6913). Allocates nothing once its target buffer exists, and costs one
    /// volatile read in the gate while no target sheds or resumes.
    /// </summary>
    /// <param name="partitionCount">The tree's WAL partition count.</param>
    /// <param name="arm">The arm that requested the drive.</param>
    /// <param name="admission">
    /// The admission to hold while the drive runs and dispose after it; <c>default</c>
    /// when the gate is absent, disabled or faulted.
    /// </param>
    /// <returns><see langword="false"/> when the gate deferred the drive.</returns>
    internal bool TryAdmitCoverageLagDrive(int partitionCount, string arm, out EstateAdmission admission)
    {
        admission = default;
        if (!_estateLoadSheddingResolved)
        {
            var services = context.ActivationServices;
            _estateLoadGate = services?.GetService<IEstateLoadGate>();
            _estateLoadTargets = services?.GetService<StorageTargetResolver>();
            _estateLoadSheddingResolved = true;
        }

        if (_estateLoadGate is not { IsEnabled: true } gate)
        {
            return true;
        }

        try
        {
            var count = CollectCoverageLagDriveTargets(partitionCount, arm);
            admission = gate.TryAdmit(
                EstateWorkKind.CoverageLagDrive,
                new ReadOnlySpan<StorageTargetKey>(_coverageLagDriveTargets, 0, count),
                _coverageLagDriveDeferredSince);
        }
        catch (Exception ex)
        {
            // Shedding is relief, not a precondition: a gate that cannot answer leaves the
            // drive as it was before the gate existed.
            ResolveLogger()?.LogDebug(ex, "Leaf {Leaf}: the estate load gate could not admit a coverage-lag drive; driving.", context.GrainId);
            admission = default;
            return true;
        }

        if (admission.MayRun)
        {
            if (admission.Decision == EstateAdmissionDecision.Overdue && AwaitDiagnostics.Enabled)
                AwaitDiagnostics.Count("leaf.drive.shed.overdue");

            return true;
        }

        _coverageLagDriveDeferredSince = admission.DeferredSince;
        return false;
    }

    /// <summary>
    /// Leaves a drive the estate load gate deferred owed, exactly as a drive yielded to
    /// queued replays is (#5851, BH3): the owed catch-up's residency hold renews, the stall
    /// evidence is not spent, and a stall arm's count is left one short, so the next stall
    /// check offers the drive again. The leaf is held resident while the deferral stands
    /// (<see cref="HoldResidentWhileDriveShed"/>). The caller's <c>finally</c> re-arms the
    /// catch-up (N1).
    /// </summary>
    /// <param name="arm">The arm that requested the drive.</param>
    private void YieldCoverageLagDriveToShedding(string arm)
    {
        NoteOwedCatchUpDriveDenied();
        HoldResidentWhileDriveShed();
        _fastStallEvidenceSpent = false;
        if (string.Equals(arm, StalledDriveArm, StringComparison.Ordinal))
        {
            _consecutiveCheckpointStallTicks = CheckpointStallTicksBeforeDrive - 1;
        }
        else if (string.Equals(arm, FastStalledDriveArm, StringComparison.Ordinal))
        {
            _fastCheckpointStallTicks = CheckpointStallTicksBeforeDrive - 1;
        }

        if (AwaitDiagnostics.Enabled)
        {
            AwaitDiagnostics.Count("leaf.drive.shed.deferred");
            // #6917: per arm, and the activation's first deferral as an event keyed by the leaf.
            AwaitDiagnostics.Count(string.Concat(TimerDriveArmCensusName(arm), ".shed-deferrals"));
            if (_diagShedDeferralsThisActivation++ == 0)
                AwaitDiagnostics.Event("leaf.drive.shed.first-deferral", context.GrainId, string.Concat("tree=", state.State.TreeId ?? "-", " ", arm));
            _diagLastShedArm = arm;
        }
    }

    /// <summary>
    /// Whether the full pass that found the leaf stalled had advanced its checkpoint over its own writes. The bank step persists such an advance
    /// whatever the interval says, and here the deferred drive takes that step.
    /// </summary>
    private bool _stalledPassLiveAdvanced;

    /// <summary>
    /// The coverage-lag tick's bank step: persists what is due, stores a snapshot if coverage lags, and publishes the pin. Reads no log and takes no
    /// permit. A tick whose stall drive the gate defers runs it from there.
    /// </summary>
    private async Task BankOnFullPassAsync(LatticeOptions options, int partitionCount, bool liveAdvanced, CancellationToken cancellationToken)
    {
        var flushPending = liveAdvanced || IsResidualPendingCheckpointPersistDue(options);
        if (!liveAdvanced && IsActivationBankDeferred(options.LeafSnapshotMaxCoverageLagSeconds))
        {
            // #6166: see IsActivationBankDeferred.
            if (AwaitDiagnostics.Enabled)
                AwaitDiagnostics.Count("leaf.bank.activation-deferred");
            return;
        }

        _activationBankDeferredFrom = 0;
        using (AwaitDiagnostics.Begin(
            "leaf.timer.coverage-lag", context.GrainId, AwaitDiagnostics.Enabled ? "arm=bank-pin flush=" + flushPending : null))
        {
            await BankDurablePinCoreAsync(partitionCount, flushPendingCheckpoint: flushPending, cancellationToken);
        }
    }

    /// <summary>
    /// Has the shard root link a division whose report was lost, as the snapshot capture of
    /// the deferred drive would have. The failed appends that lose a report are also what
    /// makes the storage shed, so without this the parent would miss the new leaf for as
    /// long as the drive is deferred.
    /// </summary>
    private async Task LinkDivisionDespiteSheddingAsync()
    {
        if (!HasUnlinkedSplit || _splitGate.CurrentCount == 0)
        {
            return;
        }

        try
        {
            await LinkCaptureSplitAsync(UnlinkedSplitResult());
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            LogDivisionRequestFault(ex);
        }
    }

    /// <summary>Benchmark census only (#6917): coverage-lag drives this activation deferred to shedding.</summary>
    private int _diagShedDeferralsThisActivation;

    /// <summary>Benchmark census only (#6917): the arm of this activation's last deferred drive.</summary>
    private string? _diagLastShedArm;

    /// <summary>
    /// Forgets the coverage-lag drive's deferral once the drive it stamped is no longer owed
    /// (#6913). The stall check calls this when it finds the checkpoint moved by a replay,
    /// or no partition checkpointed, and so has no stall to drive. The stamp is kept while a
    /// reported-bound catch-up read is still owed, because that drive is still pending. Left
    /// in place, a stamp from a drive the replay gate refused and later progress made moot
    /// would be the oldest on its targets, so the next episode's first deferral would be
    /// overdue at once and take a trickle token ahead of work that genuinely is.
    /// </summary>
    private void ForgetCoverageLagDriveDeferralIfNotOwed()
    {
        if (_coverageLagDriveDeferredSince is not null && !IsOwingReportedBoundCatchUp())
        {
            EndCoverageLagDriveDeferral();
        }
    }

    /// <summary>
    /// Ends the coverage-lag drive's deferral, if it has one: clears the stamp, and with it
    /// the residency hold the deferral took (#6913). Called when a drive ran, and when the
    /// stall check finds the drive no longer owed. The only place the stamp is cleared, so
    /// the hold never outlives it.
    /// </summary>
    private void EndCoverageLagDriveDeferral()
    {
        _coverageLagDriveDeferredSince = null;
        if (_shedDriveResidencySince == 0)
        {
            return;
        }

        _shedDriveResidencySince = 0;
        _shedDriveResidencyLapsed = false;
        RequestResidency(renew: false);
        if (AwaitDiagnostics.Enabled)
            AwaitDiagnostics.Count("leaf.drive.shed.residency.released");
    }

    /// <summary>
    /// Holds this leaf resident while its coverage-lag drive is deferred by the estate load
    /// gate (#6913). Starts the hold at the deferral that stamped the drive, and is a no-op
    /// while it stands, lapsed or not: only clearing the stamp ends it, so a deferral that
    /// outlives the bound is never held again. Allocates nothing.
    /// </summary>
    private void HoldResidentWhileDriveShed()
    {
        if (_shedDriveResidencySince != 0)
        {
            return;
        }

        _shedDriveResidencySince = System.Diagnostics.Stopwatch.GetTimestamp();
        _shedDriveResidencyLapsed = false;
        RequestResidency(renew: true);
        if (AwaitDiagnostics.Enabled)
            AwaitDiagnostics.Count("leaf.drive.shed.residency.held");
    }

    /// <summary>
    /// Renews, on a coverage-lag tick, the residency a shed coverage-lag drive holds
    /// (#6913), until the hold has stood for
    /// <see cref="LatticeOptions.EstateLoadSheddingMaxDeferral"/>; from then it lapses, and
    /// the leaf is collectable once the last renewal's
    /// <see cref="OwedCatchUpResidencyHold"/> has passed. By then the gate answers the
    /// drive <see cref="EstateAdmissionDecision.Overdue"/>, so a drive still deferred is
    /// waiting its turn for a trickle token or was refused by the replay gate, and holding
    /// the leaf longer would make its residency as unbounded as that wait. Allocates nothing.
    /// </summary>
    internal void RenewShedDriveResidency()
    {
        if (!IsHoldingResidentForShedDrive)
        {
            return;
        }

        var bound = MaxShedDriveResidencyForTest
            ?? optionsResolver.GetConfiguredOptions(Microsoft.Extensions.Options.Options.DefaultName).EstateLoadSheddingMaxDeferral;
        if (System.Diagnostics.Stopwatch.GetElapsedTime(_shedDriveResidencySince) >= bound)
        {
            _shedDriveResidencyLapsed = true;
            if (AwaitDiagnostics.Enabled)
                AwaitDiagnostics.Count("leaf.drive.shed.residency.expired");

            return;
        }

        RequestResidency(renew: true);
    }

    /// <summary>
    /// Fills <see cref="_coverageLagDriveTargets"/> with the distinct storage targets a
    /// drive of <paramref name="arm"/> would touch and returns how many: the WAL account of
    /// every partition it may read - for a reported-bound catch-up, only those still owing
    /// a read (#5941) - and the grain-state account. A partition this silo has read no pin
    /// for names no target. Zero when no resolver is registered.
    /// </summary>
    private int CollectCoverageLagDriveTargets(int partitionCount, string arm)
    {
        if (_estateLoadTargets is not { } resolver || state.State.TreeId is not { Length: > 0 } treeId)
        {
            return 0;
        }

        var targets = _coverageLagDriveTargets;
        if (targets is null || targets.Length < partitionCount + 1)
        {
            targets = _coverageLagDriveTargets = new StorageTargetKey[partitionCount + 1];
        }

        var catchUp = string.Equals(arm, ReportedBoundCatchUpArm, StringComparison.Ordinal);
        var pending = catchUp && _catchUpPending is { } owed && owed.Length == partitionCount ? owed : null;
        var count = 0;
        for (var p = 0; p < partitionCount; p++)
        {
            if (catchUp && (pending is null || !OwesCatchUpRead(pending, p)))
            {
                continue;
            }

            if (resolver.TryResolveObservedWalPartition(treeId, p, out var target))
            {
                count = AddDistinctTarget(targets, count, target);
            }
        }

        return AddDistinctTarget(targets, count, resolver.GrainStateTarget);
    }

    private static int AddDistinctTarget(StorageTargetKey[] targets, int count, StorageTargetKey target)
    {
        if (target.IsEmpty)
        {
            return count;
        }

        for (var i = 0; i < count; i++)
        {
            if (targets[i].Equals(target))
            {
                return count;
            }
        }

        targets[count] = target;
        return count + 1;
    }
}
