using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Estate load shedding for the coverage-lag timer's drives (epic #6907, item #6913).
/// <para>
/// The stall, fast-stall, starved and reported-bound catch-up drives are most of the
/// background replay traffic a resident estate makes, and until now they stepped aside
/// only for replays queued on the gate (#5851, BH3). Each drive now also asks the estate
/// load gate (<see cref="IEstateLoadGate"/>) whether the storage it would touch is
/// shedding. A drive the gate defers is treated exactly as one that yields to queued
/// replays: it takes no replay permit and makes no storage call, its owed catch-up stays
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
/// <b>Never deferred.</b> Only the coverage-lag timer's drives consult the gate. The
/// tick's own bank step, the deactivation checkpoint persist, coverage capture, pin
/// publish and activation replays do not.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>The coverage-lag tick's arm label for a stalled-checkpoint drive found by the full pass (#3389).</summary>
    internal const string StalledDriveArm = "arm=stalled-drive";

    /// <summary>The coverage-lag tick's arm label for a stalled-checkpoint drive found by the fast stall check (#6145).</summary>
    internal const string FastStalledDriveArm = "arm=stalled-drive-fast";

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
    /// check offers the drive again. The caller's <c>finally</c> re-arms the catch-up (N1).
    /// </summary>
    /// <param name="arm">The arm that requested the drive.</param>
    private void YieldCoverageLagDriveToShedding(string arm)
    {
        NoteOwedCatchUpDriveDenied();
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
            AwaitDiagnostics.Count("leaf.drive.shed.deferred");
    }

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
            _coverageLagDriveDeferredSince = null;
        }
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
