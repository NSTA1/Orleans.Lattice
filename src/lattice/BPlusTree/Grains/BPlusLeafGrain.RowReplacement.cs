using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Orleans.Runtime;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// What a leaf must forget when its rows are replaced while it lives, and how two attempts to
/// open it are kept apart (issue #7004).
/// <para>
/// An opening that is cut short is tried again by the same activation. Where the log is trimmed,
/// the second attempt loads the snapshot in place of the rows the first had built. Records the
/// first had applied are below that snapshot's coverage, so only the leaf's ledger still holds
/// them; an attempt that takes them for applied loses them for good.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// Forgets everything this activation noted about records its rows hold, so that the leaf
    /// stands as a new activation does before it reads. Called in the turn that replaces or clears
    /// the rows, by every path that does so: the load of a snapshot and the projection rebuild.
    /// </summary>
    /// <remarks>
    /// Kept, because they describe the stores and not the rows: <see cref="_offeredSnapshotCoverage"/>,
    /// since a snapshot offered earlier may still become durable, and
    /// <see cref="_replayWorkNotInStoredRow"/>, which names what the stored row lacks. The
    /// applied-terminal witness (issue #4545) is a durable record of its own.
    /// </remarks>
    private void ForgetWhatTheRowsHeld()
    {
        if (_replayWorkAwaitingSnapshot is { Count: > 0 } applied)
        {
            ResolveLogger()?.LogInformation(
                "Leaf {LeafId} of tree {TreeId} replaced its rows while it lives; {Records} deferred records it had applied to the old ones are applied again where the new ones lack them (issue #7004).",
                context.GrainId,
                MetricTreeId,
                applied.Count);
        }

        _replayWorkAwaitingSnapshot = null;

        // An advance not yet persisted describes the old rows, and a replay or a capture
        // would go on from it (issue #6985).
        _pendingCheckpointOffsetsByPartition = null;

        _deletesUnderRows = null;
        _replacedAt = null;
        _unnamedDeletes = null;
        _deletedCounters = null;
        _copiesUnderRows = null;
        _rowsBeforeLateChanges = null;
        _unplacedChanges = null;
        _deletesToNoteOnceRead = null;
        _rowsBelowOpenDeletes = null;
        _deletesUnknownUpTo = default;
        _newestRemoved = default;
        _pendingTx = null;
        _batchesByKey.Clear();
        _pendingTxDeltas = null;
        _cancelledChanges = null;
        _deletesUnderPrepares = null;
        _settledChanges = null;
        _copiesTakenIn = null;
        _endedSinceCopy = null;
        _settledBySnapshot = null;
        _heldBySnapshot = null;
        _stampsBeforeEarlyCommits = null;
        _changesRemovedByBatches = null;
        _commitsRead = null;
        _changesBeside = null;
        _valuesOverNothing = null;
        _valuesKeptOut = null;
        _endsOfPlainValues = null;
        _rowsToTell = null;
        _pendingTxBatches = null;
        _pendingTxOffsets = null;
        _repeatedPrepares = null;
        _prepareRecords = null;
        _carriedPrepares = null;
        _carriedPreparesUpTo = null;
        _openElsewhere = null;
        _endedSinceBirth = null;
        AdoptSettledAtBirth(null, []);
        _preparesOpenElsewhere = null;
        _namedAt = null;
        _preparesNamedAtBirth = null;
        _raisedByEnds = null;
        _valuesRaisedBeforeCopy = null;
        _deletesFromPassedOnChanges = null;
        ForgetValuesOfOldPrepares();
        _unmarkedPrepares = null;
        _preparesOfOtherShards = null;
        _endedByOtherShards = null;
        _ownPreparesToldByOthers = null;
        _changesNotInCopy = null;
        _takenForCopied = null;
        _changedByOtherShards = null;
        _ownPartsOfRows = null;
        _changesPassedOver = null;
        _rowsOfOtherShards = null;
        _unmarkedSupersededByMarkedDrain = null;
        _recentlyTerminal = null;
        _backstoppedTerminals = null;
        _terminalLandedClock = null;

        // A shadow marker is safe to read past only once its saga's terminal has been seen
        // here. Kept without that memory it would hold its key back for as long as the leaf lives.
        _shadowedSagas = null;
        _shadowMarkerStamps = null;
        _replacementsOpenElsewhere = null;
        _scansRefusedFor = null;
    }

    /// <summary>
    /// Set when a snapshot of this activation was stored after the one being loaded was read. The
    /// store keeps only coverage that does not fall, so the stored one holds at least as much; the
    /// ledger may already have let go of what the one in hand lacks. The opening loads again.
    /// </summary>
    private bool _loadedSnapshotOvertaken;

    /// <summary>The attempts to open this leaf that may still run, as one task.</summary>
    private Task? _openingAttempts;

    /// <summary>When an attempt first had to wait for an earlier one that does not end; 0 when none does.</summary>
    private long _openingAttemptStuckSince;

    /// <summary>
    /// Set when an attempt that never ended made this activation give up. It serves nothing and
    /// stores no snapshot from then on, whatever the old attempt still does.
    /// </summary>
    private bool _openingGivenUp;

    /// <summary>
    /// Waits until every earlier attempt has ended. A cancelled attempt stops at its next check,
    /// but a call it is in when it is cancelled runs to its end, and what follows that call may
    /// persist a checkpoint, store a snapshot or open the leaf over rows the next attempt has replaced.
    /// </summary>
    /// <remarks>
    /// Runs in the attempt's own background task before it asks for a replay permit, so it holds no
    /// turn, permit or queue place the earlier attempt could need; callers wait and are refused as
    /// they are behind any slow opening. It is bounded by the age at which a caller gives an
    /// attempt up, <see cref="ReplayBarrierAbandonMultiple"/> wait budgets, counted across attempts.
    /// Beyond that the activation ends: a grain call or a storage write that old is lost, and the
    /// next activation shares no memory with it.
    /// </remarks>
    private async Task AwaitEarlierOpeningAttemptsAsync(Task earlier, CancellationToken cancellationToken)
    {
        if (_openingAttemptStuckSince == 0)
            _openingAttemptStuckSince = Stopwatch.GetTimestamp();

        var bound = (await GetOptionsAsync()).LeafReplayBarrierWaitBudget * ReplayBarrierAbandonMultiple;
        var left = bound - Stopwatch.GetElapsedTime(_openingAttemptStuckSince);
        try
        {
            await earlier.WaitAsync(left > TimeSpan.Zero ? left : TimeSpan.Zero, cancellationToken);
        }
        catch (Exception) when (earlier.IsCompleted)
        {
            // How the earlier attempt ended was reported when it did.
        }
        catch (TimeoutException)
        {
            _openingGivenUp = true;
            context.Deactivate(new DeactivationReason(
                DeactivationReasonCode.ApplicationError,
                "An earlier attempt to open the leaf does not end (issue #7004)."));
            ResolveLogger()?.LogWarning(
                "Leaf {LeafId} of tree {TreeId} is deactivated: an attempt to open it was given up and has not ended for {Bound}. It opens in a new activation (issue #7004).",
                context.GrainId,
                MetricTreeId,
                bound);
            throw new OperationCanceledException("An earlier attempt to open the leaf does not end; the activation ends.");
        }

        ResolveLogger()?.LogInformation(
            "Leaf {LeafId} of tree {TreeId} waited {WaitedMs} ms for an earlier attempt to open it to end, and opens it again (issue #7004).",
            context.GrainId,
            MetricTreeId,
            (long)Stopwatch.GetElapsedTime(_openingAttemptStuckSince).TotalMilliseconds);
        _openingAttemptStuckSince = 0;
        cancellationToken.ThrowIfCancellationRequested();
    }

    private LatticeSaturatedException CreateOpeningGivenUpRefusal() =>
        new(
            $"Leaf '{context.GrainId}' is being deactivated because an attempt to open it does not end. The next request opens it in a new activation.",
            state.State.TreeId ?? string.Empty,
            LatticeSaturationSource.ReplayPermitAdmission);
}
