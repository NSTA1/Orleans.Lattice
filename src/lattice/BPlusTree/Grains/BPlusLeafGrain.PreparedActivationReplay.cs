namespace Orleans.Lattice.BPlusTree.Grains;

internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// A warm activation's sweep and first consistent cut, taken before it queues for a
    /// replay permit (issue #6166), and handed to the replay's first pass in place of its own.
    /// </summary>
    /// <param name="Sweep">The pass-one sweep order, with the heads it probed.</param>
    /// <param name="Advanced">Whether the cut stamped any partition.</param>
    /// <param name="ReadCap">The cap the first pass reads under.</param>
    /// <param name="Census">The activation's census scratch; <see langword="null"/> unless the diagnostic is enabled.</param>
    private readonly record struct PreparedActivationReplay(
        List<(int Partition, long? ProbedHead, WalSplitCut Cut)> Sweep,
        bool Advanced,
        ReplayReadCap ReadCap,
        ActivationReplayCensus? Census);

    /// <summary>
    /// Takes a warm activation's sweep and first cut before the replay permit queue (issue
    /// #6166). Both are metadata round trips - the head probes, the cut's read, view and
    /// hand-off - and read no slice, so holding a permit across them bounded nothing the
    /// permit exists for. Every leaf of a large tree touched first after a seed is such an
    /// activation: on the 10M rig each held a permit for about 190 ms doing only these calls,
    /// and with every permit so held, reads queued 6-16 s behind them. The replay still
    /// reads, and still takes the shard map, only under the permit.
    /// <para>
    /// The probed heads may be older by the queue wait when the replay reads, which bounds
    /// the read as before: a record past a probed head is read by the replay that reads it,
    /// as one that landed between the probe and the read always was. The cut's stamps are
    /// the same proofs a stall drive takes on a live leaf at any moment.
    /// </para>
    /// </summary>
    /// <returns>The prepared pass, or <see langword="null"/> when the leaf has no tree.</returns>
    private async Task<PreparedActivationReplay?> PrepareWarmActivationReplayAsync(CancellationToken cancellationToken)
    {
        var treeId = state.State.TreeId;
        if (string.IsNullOrEmpty(treeId))
            return null;

        _replayAdmissionPhase = ReplayAdmissionPhase.ResolvingOptions;
        var census = AwaitDiagnostics.Enabled
            ? new ActivationReplayCensus(_replaySlicesRead, _replaySliceEntries, _replaySliceTicks, _replayApplyTicks, _replayYieldTicks, _replayCeilingFlushTicks)
            : null;

        _warmCacheReplaysInFlight++;
        if (_warmCacheReplaysInFlight != 1)
            _warmCacheReplayFailed = true;
        _deferringActivationPersists = true;
        try
        {
            // Attributed as each await is entered (#2770): the options read may be a registry call.
            var options = await GetOptionsAsync();
            _replayAdmissionPhase = ReplayAdmissionPhase.PreparingReplay;
            var partitionCount = Math.Max(1, options.WalPartitions);
            census?.Lap(ActivationReplayCensus.Phase.Sweep);
            if (partitionCount > 1)
            {
                (List<(int Partition, long? ProbedHead, WalSplitCut Cut)> Sweep, bool Advanced, ReplayReadCap ReadCap)? cutFirst;
                using (AwaitDiagnostics.Begin("leaf.replay.prepare.cut", context.GrainId))
                {
                    cutFirst = await TryTakeActivationCutFirstAsync(partitionCount, options.WalReplaySliceBudget, census);
                }

                census?.Lap(ActivationReplayCensus.Phase.Cut);
                if (cutFirst is { } taken)
                {
                    ThrowIfAPositionIsBeyondTheLog(taken.Sweep, partitionCount);
                    return new PreparedActivationReplay(taken.Sweep, taken.Advanced, taken.ReadCap, census);
                }

                // No cut was read, so nothing was stamped: probe the heads as before.
                var probedSweep = await BuildPassOneSweepOrderAsync(treeId, partitionCount, checkpointOverride: null, default, atActivation: true, cancellationToken);
                ThrowIfAPositionIsBeyondTheLog(probedSweep, partitionCount);
                census?.Lap(ActivationReplayCensus.Phase.Sweep);
                return new PreparedActivationReplay(probedSweep, false, default, census);
            }

            var sweep = await BuildPassOneSweepOrderAsync(treeId, partitionCount, checkpointOverride: null, default, atActivation: true, cancellationToken);
            census?.Lap(ActivationReplayCensus.Phase.Sweep);

            bool advanced;
            ReplayReadCap readCap;
            using (AwaitDiagnostics.Begin("leaf.replay.prepare.cut", context.GrainId))
            {
                (advanced, readCap) = await TryAdvanceActivationFromCutAsync(
                    sweep, partitionCount, options.WalReplaySliceBudget, allowCatchUp: true, census);
            }

            census?.Lap(ActivationReplayCensus.Phase.Cut);
            return new PreparedActivationReplay(sweep, advanced, readCap, census);
        }
        catch (Exception interruption) when (IsBankableReplayInterruption(interruption))
        {
            // As the replay's own cancellation: the cut's stamps are a pending advance,
            // banked here because Orleans runs no deactivation for a failed activation.
            _warmCacheReplayFailed = true;
            await BankCancelledWarmReplayProgressAsync();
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
            _deferringActivationPersists = false;
        }
    }
}
