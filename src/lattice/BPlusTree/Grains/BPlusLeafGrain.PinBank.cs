using System.Diagnostics;
using Microsoft.Extensions.Logging;

namespace Orleans.Lattice.BPlusTree.Grains;

internal sealed partial class BPlusLeafGrain
{
    /// <inheritdoc />
    public async Task BankDurablePinAsync()
    {
        // Answers without waiting for the activation replay, and does nothing
        // while one is outstanding: the replay owns the checkpoint until it
        // latches, and the caller (the WAL GC's arm-2 first tier) grades the
        // call by the pin and escalates when nothing moved.
        if (string.IsNullOrEmpty(state.State.TreeId)
            || (_replayBarrierArmed && !_replayBarrierSatisfied && !_replayBarrierRetired))
        {
            return;
        }

        var options = await GetOptionsAsync();
        await BankDurablePinCoreAsync(
            Math.Max(1, options.WalPartitions),
            flushPendingCheckpoint: true,
            CancellationToken.None);
    }

    /// <summary>
    /// The permit-free bank step (issue #3599): commits any pending checkpoint
    /// advance, captures a snapshot when a partition's checkpoint has run ahead
    /// of its durable coverage and the existing no-loss precondition holds, and
    /// publishes the durable pin when a partition's
    /// <c>min(persisted checkpoint, durable coverage)</c> is above what an
    /// awaited flush is known to have published.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>It acquires no replay permit and replays nothing.</b> Every step works
    /// only on state this activation already holds: the pending advance was
    /// banked by an earlier apply, the capture serialises the resident cache,
    /// and the publish reads the persisted checkpoint and coverage. That is what
    /// distinguishes it from the starvation drive, whose replay is the expensive,
    /// permit-gated part; this is the drive's tail without its replay.
    /// </para>
    /// <para>
    /// <b>The pin is never loosened.</b> The capture runs through
    /// <see cref="MaybeRunPeriodicSnapshotRecheckAsync"/>, so every no-loss
    /// precondition is the existing one, and coverage is restamped only by a
    /// save the store kept. The publish resolves each partition through
    /// <c>ResolveDurablePinForPartition</c>, which clamps it at the coverage
    /// read AFTER the capture's outcome, so a capture that is declined, throws,
    /// or is not attempted still publishes
    /// <c>min(persisted, existing coverage)</c> and never more. The WAL between
    /// coverage and the checkpoint is the only durable copy of those rows and
    /// deletes, so a higher pin would license a trim a rehydrate could not
    /// recover from.
    /// </para>
    /// <para>
    /// Declines while a starvation drive or warm rescue is in flight on this
    /// activation: both end in this same flush-recheck-publish tail, and both
    /// interleave, so running it underneath them would only race their own
    /// publish. The capture and publish are each contained; the pending-advance
    /// flush is not, exactly as on every other caller of it.
    /// </para>
    /// </remarks>
    /// <param name="partitionCount">The configured WAL partition count.</param>
    /// <param name="flushPendingCheckpoint">
    /// Whether to commit a pending checkpoint advance first. The WAL GC's
    /// explicit call always does; the coverage-lag tick does only when the
    /// checkpoint-coalescing predicate says the advance is due (issue #3608),
    /// so a periodic tick never defeats the coalescing window that
    /// deliberately holds an advance pending, yet cannot leave one pending for
    /// ever on a write-idle leaf. The tick still banks everything already
    /// persisted.
    /// </param>
    /// <param name="cancellationToken">Bounds the flush, the recheck and the publish.</param>
    /// <param name="publishPin">
    /// Whether to publish the pin the bank makes bankable, and to capture the snapshot that
    /// makes it so; <see langword="false"/> only for a stall drive inside its pin-publish
    /// interval (#6166), which flushes and runs the recheck's escapes alone.
    /// </param>
    /// <remarks>See <see cref="IsDrivePinPublishDue"/> for why a drive may not publish.</remarks>
    private async Task BankDurablePinCoreAsync(
        int partitionCount,
        bool flushPendingCheckpoint,
        CancellationToken cancellationToken,
        bool publishPin = true)
    {
        if (_starvationDriveInFlight || _warmRescueInFlight)
        {
            return;
        }

        if (flushPendingCheckpoint)
        {
            await ((ILeafProjection)this).FlushCheckpointAsync(cancellationToken);
        }

        try
        {
            await MaybeRunPeriodicSnapshotRecheckAsync(
                fromCheckpointPersist: false,
                cancellationToken,
                allowCoverageCapture: publishPin);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            ResolveLogger()?.LogWarning(
                ex,
                "Leaf {GrainId}: snapshot recheck failed during the durable pin bank step; the pin is still "
                + "published at the existing coverage (#3599).",
                context.GrainId);
        }

        if (!publishPin || !IsDurablePinBehindBankableOffset(partitionCount))
        {
            return;
        }

        try
        {
            await FlushDurableMaterialiserFrontierAsync(cancellationToken);
            _durableFrontierBarriered = true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            ResolveLogger()?.LogWarning(
                ex,
                "Leaf {GrainId}: publishing the durable pin during the bank step failed; the checkpoint and "
                + "coverage are persisted and the next bank step retries (#3599).",
                context.GrainId);
        }
    }

    /// <summary>
    /// When this activation's stall drive last published the durable pin, as a
    /// <see cref="Stopwatch"/> timestamp; 0 before it first does (#6166).
    /// </summary>
    private long _lastDrivePinPublish;

    /// <summary>
    /// Set while a stall drive inside its pin-publish interval runs its cut and bank, so
    /// the checkpoint flush it makes does not mirror the pin either (#6166). Cleared in the
    /// drive's own frame; a flush interleaved in that window mirrors on its next persist.
    /// </summary>
    private bool _drivePinQuiet;

    /// <summary>
    /// Whether a stall drive should publish the durable pin (#6166): the first in this
    /// activation, and then at most once per coverage-lag period. During an ingest every
    /// resident leaf's checkpoint stalls behind the moving heads and is driven every few
    /// stall ticks; each drive's persist mirrored the pin and its bank published it, so the
    /// tree's few shared pin grains queued the reports of every resident leaf, and a bulk
    /// seed's birth pins - written through to those grains - waited behind them. The pin is
    /// a restart backstop and a WAL GC trim input; one that lags only retains more WAL, the
    /// GC runs far less often than the period, and the coverage-lag full pass and the
    /// deactivation flush still publish it.
    /// </summary>
    /// <param name="coverageLagSeconds">The tree's coverage-lag period, in seconds.</param>
    private bool IsDrivePinPublishDue(int coverageLagSeconds) =>
        _lastDrivePinPublish == 0
        || coverageLagSeconds <= 0
        || Stopwatch.GetElapsedTime(_lastDrivePinPublish) >= TimeSpan.FromSeconds(coverageLagSeconds);

    /// <summary>
    /// When this activation's warm replay advanced its checkpoint by its consistent cut alone,
    /// applying no record, as a <see cref="Stopwatch"/> timestamp; 0 once its first bank has
    /// run, or when there was none to defer (#6166). A replay that applied records banks on
    /// its next tick as before: its cache holds rows no snapshot covers yet.
    /// </summary>
    private long _activationBankDeferredFrom;

    /// <summary>
    /// Whether the coverage-lag tick should still hold back the bank step a warm activation's
    /// replay left due (#6166): the checkpoint persist the activation deferred, the snapshot
    /// capture over it, and the durable pin publish to every pin shard. The first tick of
    /// every leaf woken after a seed ran all three within seconds of its activation, so a
    /// tree's whole first-touch working set reported to the pin shards inside the same few
    /// seconds - about one pin call per partition per activation, as many grain calls as the
    /// activations' own cuts - while those activations were what reads were waiting on.
    /// <para>
    /// The step is spread across the tree's coverage-lag bound, at a point fixed per leaf by
    /// its grain id: the bound is how far coverage may already lag, so a deferral inside it
    /// adds no lag the option does not allow. Nothing durable is claimed meanwhile - the
    /// persisted checkpoint, coverage and pin stay where they were, consistent with each other,
    /// and a restart re-takes the same cut. A live write's advance, the WAL GC's explicit bank
    /// and the deactivation flush are not deferred.
    /// </para>
    /// </summary>
    /// <param name="coverageLagSeconds">The tree's coverage-lag bound, in seconds.</param>
    internal bool IsActivationBankDeferred(int coverageLagSeconds)
    {
        if (_activationBankDeferredFrom == 0 || coverageLagSeconds <= 0)
            return false;

        // A fraction in [0, 1) fixed per leaf, so leaves woken together bank apart.
        var mixed = (ulong)(uint)context.GrainId.GetHashCode() * 0x9E3779B97F4A7C15UL;
        var fraction = (mixed >> 11) / (double)(1UL << 53);
        return Stopwatch.GetElapsedTime(_activationBankDeferredFrom) < TimeSpan.FromSeconds(coverageLagSeconds * fraction);
    }

    /// <summary>Test seam: marks this activation's bank as deferred from now, as a warm replay that advanced does.</summary>
    internal void DeferActivationBankForTest() => _activationBankDeferredFrom = Stopwatch.GetTimestamp();
}
