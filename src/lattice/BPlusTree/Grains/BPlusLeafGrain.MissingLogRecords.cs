using System.Diagnostics;
using Microsoft.Extensions.Logging;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Issue #7009: whether the log was trimmed past what this leaf holds. Asked before a replay
/// starts, before anything is stored while it runs, and when it has read every partition, because
/// the log can be trimmed under a running replay.
/// <para>
/// A trim normally stops at the position the leaf has reported. One that read those positions
/// before the first leaf of a shard was born does not (#7008), and is harmless while it ends below
/// the leaf's own records: <see cref="State.LeafNodeState.LogEndsAtBirth"/> says where they begin. A trim that
/// passed that point may have removed some, whatever its reason.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>Marks a partition whose whole log a rebuilt leaf needs: none of it was trimmed at the rebuild.</summary>
    private const long NeedsLogFromStart = -2;

    /// <summary>
    /// Per partition the replay in progress reads, where it started and what the row said then.
    /// <see langword="null"/> once a replay has read everything and the log has confirmed it; one that failed leaves it, so that
    /// what it had not checked is not stored when the activation ends. So does a question that failed, for its partition.
    /// </summary>
    private (long From, long Persisted)?[]? _replayStarts;

    /// <summary>
    /// The end of the last replay's reads, or <see langword="null"/> while one is reading. The first confirmation of a partition ends the watch over it, if
    /// the log was asked after that end: a late answer says nothing about what has been read since the question.
    /// </summary>
    private object? _readsEnded;

    /// <summary>
    /// Per partition of <see cref="_replayStarts"/>, up to which offset the log has confirmed since that nothing was missing
    /// from what was read. It holds after the log has gone silent.
    /// </summary>
    private long[]? _confirmedUpTo;

    private bool[]? _trimBelowBirthLogged;

    /// <summary>
    /// The partitions this activation reads from the log's start and no snapshot ever covered. The
    /// replay coordinator keeps pages in memory and does not know when the log is trimmed, so what such
    /// a read returns may be gone already.
    /// </summary>
    private bool[]? _readFromLogStart;

    /// <summary>
    /// Of those, the ones that stood below the oldest record when it was last asked for: neither the row
    /// nor a snapshot may name a position there.
    /// </summary>
    private bool[]? _belowOldestRecord;

    /// <summary>
    /// How long a leaf waits in all for the log to name its oldest records before it stores something. It also asks when it
    /// shuts down, and a log that does not answer must not keep it from that: no other activation can open until then.
    /// </summary>
    private static readonly TimeSpan OldestRecordWait = TimeSpan.FromSeconds(2);

    /// <summary>For how long a log that gave no answer is not waited for again. A shutdown asks more than once.</summary>
    private static readonly TimeSpan NoAnswerHolds = TimeSpan.FromSeconds(30);

    private long? _logGaveNoAnswerAt;

    /// <summary>
    /// The partitions in which the division under way has handed over rows. They were this leaf's own, and it may have to
    /// hand them over again. So it does not say that it held nothing there, and goes on holding the log. In the other
    /// partitions it goes on saying so: the log is not held back for it, and may be past the position it stores. An
    /// opening reads the rows again, so memory is enough.
    /// </summary>
    private bool[]? _handedOver;

    /// <summary>The partitions this activation reads, or has read, from the log's start with nothing missing.</summary>
    private bool[]? _readWholeLog;

    /// <summary>
    /// Whether the row says that the leaf held nothing in <paramref name="partition"/>. It counts no longer once a snapshot
    /// has covered the partition: that is stored without this, and the pin then lets the log be trimmed past the leaf's own.
    /// </summary>
    private bool HeldNothingAt(int partition) =>
        !WasEverCovered(partition) && state.State.HeldNothingAtPosition is { } flags && partition < flags.Length && flags[partition];

    /// <summary>
    /// Whether the leaf can still tell that it holds nothing in <paramref name="partition"/>: its row says so, or nothing
    /// was ever stored there, or this activation reads the log from the start. Asked before a new position is noted. A
    /// rebuilt leaf cannot tell, because it has accepted a loss, and neither can one that ever had a snapshot.
    /// </summary>
    private bool MayHoldNothing(int partition) =>
        HeldNothingAt(partition)
        || (!WasEverCovered(partition)
            && !state.State.BirthReadPositionsRebuilt
            && (GetPersistedCheckpointForPartition(partition) < 0 || (_readWholeLog is { } read && partition < read.Length && read[partition])));

    /// <summary>
    /// Notes with the positions just set whether the leaf holds nothing in their partitions
    /// (<see cref="State.LeafNodeState.HeldNothingAtPosition"/>). A row or a batch that is not decided counts even above the
    /// position; the leaf then only refuses more often than it has to. So do rows
    /// that a division has handed over (<see cref="_handedOver"/>).
    /// </summary>
    /// <param name="candidates">The partitions for which <see cref="MayHoldNothing"/> was true before.</param>
    /// <param name="partitions">The partitions whose position was set.</param>
    /// <param name="partitionCount">How many partitions the log has, or 0 if that is not known; then none is said to hold nothing.</param>
    private void NoteHeldNothing(List<int>? candidates, IEnumerable<int> partitions, int partitionCount)
    {
        bool[]? live = null;
        foreach (var partition in partitions)
        {
            var nothing = candidates?.Contains(partition) == true && partition < partitionCount && !HasHandedOver(partition);
            if (nothing)
            {
                live ??= ComputePartitionsWithLiveData(partitionCount);
                nothing = !live[partition]
                    && MinUnresolvedPrepareOffsetForPartition(partition) is null
                    && state.State.UnresolvedReplayWork?.Exists(work => work.Partition == partition) != true;
            }

            if (nothing == HeldNothingAt(partition))
                continue;

            var flags = new bool[Math.Max(partition + 1, state.State.HeldNothingAtPosition?.Length ?? 0)];
            state.State.HeldNothingAtPosition?.CopyTo(flags, 0);
            flags[partition] = nothing;
            state.State.HeldNothingAtPosition = flags.Contains(true) ? flags : null;
        }
    }

    private bool HasHandedOver(int partition) =>
        HasInterruptedSplit && _handedOver is { } flags && partition < flags.Length && flags[partition];

    /// <summary>Notes the partitions of rows that a division takes out of this leaf (<see cref="_handedOver"/>).</summary>
    private void NoteHandedOver(IEnumerable<string> keys, int walPartitions)
    {
        var partitions = Math.Max(1, walPartitions);
        if (_handedOver is null || _handedOver.Length < partitions)
            Array.Resize(ref _handedOver, partitions);
        foreach (var key in keys)
            _handedOver[WalPartitionHash.Compute(key, partitions)] = true;
    }

    /// <summary>
    /// How many partitions the log has, for <see cref="NoteHeldNothing"/>. 0 when no position is about to be stored, and when
    /// the tree's options cannot be read: that must not keep the position from being stored.
    /// </summary>
    private async ValueTask<int> PartitionsToNoteAsync()
    {
        if (_pendingCheckpointOffsetsByPartition is not { Count: > 0 })
            return 0;

        try
        {
            return Math.Max(1, (await GetOptionsAsync()).WalPartitions);
        }
        catch (Exception fault)
        {
            ResolveLogger()?.LogDebug(fault, "Leaf {Leaf} stores its position without noting where it holds nothing: it could not read the tree's options.", context.GrainId);
            return 0;
        }
    }

    private bool WasEverCovered(int partition) =>
        state.State.SnapshotCoveredPartitions is { } flags && partition < flags.Length && flags[partition];

    private bool NeedsWholeLog(int partition) =>
        state.State is { BirthReadPositionsRebuilt: true, BirthReadPositions: { } positions }
            && partition < positions.Length && positions[partition] == NeedsLogFromStart;

    private void NoteReplayStart(int partition, int partitionCount, long start)
    {
        if (_replayStarts is null || _confirmedUpTo is null || _replayStarts.Length != partitionCount)
            (_replayStarts, _confirmedUpTo) = (new (long, long)?[partitionCount], new long[partitionCount]);

        _readsEnded = null;
        // An earlier read that is not confirmed stays so if this one begins above it.
        if (start <= KnownWholeUpTo(partition))
            (_replayStarts[partition], _confirmedUpTo[partition]) = ((start, GetPersistedCheckpointForPartition(partition)), -1);
        if (start < 0 && !WasEverCovered(partition) && !NeedsWholeLog(partition))
        {
            if (_readFromLogStart is null || _readFromLogStart.Length != partitionCount)
                (_readFromLogStart, _belowOldestRecord) = (new bool[partitionCount], new bool[partitionCount]);
            if (_readWholeLog is null || _readWholeLog.Length != partitionCount)
                _readWholeLog = new bool[partitionCount];

            _readFromLogStart[partition] = true;
            _readWholeLog[partition] = true;
        }
    }

    /// <summary>
    /// Ends the watch over a replay that has read every partition, and refuses when the log was
    /// trimmed past what the replay had stored. It asks after the reads: if the log still begins at
    /// or below the stored position, every one of them was complete. A partition whose question fails
    /// does not keep the leaf closed. It stays under watch instead: nothing of what was read there is
    /// claimed until the log has answered.
    /// </summary>
    private async Task FinishReplayReadsAsync(CancellationToken cancellationToken)
    {
        await ThrowIfTrimmedDuringReplayAsync(cancellationToken);
        _readsEnded = new();
        EndWatchOnceConfirmed();
    }

    private void EndWatchOnceConfirmed()
    {
        if (_readsEnded is not null && _replayStarts?.All(static start => start is null) == true)
            _replayStarts = null;
    }

    /// <summary>
    /// Whether what a running replay has read so far may be stored. When records are missing the
    /// caller stores nothing, and the replay refuses once it has read everything. Also finds the
    /// partitions whose position is too low to be stored (<see cref="NoteBelowOldestRecordAsync"/>). A
    /// question that fails, or has no answer within <see cref="OldestRecordWait"/>, counts against storing what was
    /// read in that partition (<see cref="KnownWholeUpTo"/>); the others are stored.
    /// </summary>
    /// <param name="forSnapshot">Whether a snapshot is about to be saved.</param>
    private async Task<bool> MayStoreReplayProgressAsync(bool forSnapshot = false)
    {
        if (_replayStarts is null && _readFromLogStart?.Contains(true) != true && !(forSnapshot && state.State.HeldNothingAtPosition is not null))
            return true;

        var waits = !(_logGaveNoAnswerAt is { } at && Stopwatch.GetElapsedTime(at) < NoAnswerHolds);
        using var limit = new CancellationTokenSource(waits ? OldestRecordWait : TimeSpan.Zero);
        try
        {
            return await AskForOldestRecordsAsync(forSnapshot, limit.Token);
        }
        finally
        {
            if (waits && limit.IsCancellationRequested)
                _logGaveNoAnswerAt = Stopwatch.GetTimestamp();
        }
    }

    private async Task<bool> AskForOldestRecordsAsync(bool forSnapshot, CancellationToken limit)
    {
        // Side by side: a silent partition must not use up the time of the others.
        if (_replayStarts is { } starts && _confirmedUpTo is { } confirmed && state.State.TreeId is { } treeId)
        {
            var answers = await Task.WhenAll(Enumerable.Range(0, starts.Length)
                .Select(partition => ConfirmReadsAsync(treeId, partition, starts, confirmed, limit)));
            if (answers.Contains(false))
                return false;
            EndWatchOnceConfirmed();
        }

        if (forSnapshot && state.State.HeldNothingAtPosition is { } heldNothing)
        {
            var length = Math.Max(heldNothing.Length, _readFromLogStart?.Length ?? 0);
            Array.Resize(ref _readFromLogStart, length);
            Array.Resize(ref _belowOldestRecord, length);
            for (var partition = 0; partition < heldNothing.Length; partition++)
                _readFromLogStart[partition] |= heldNothing[partition];
        }

        if (_readFromLogStart is { } readFromStart && _belowOldestRecord is { } below)
            await NoteBelowOldestRecordAsync(readFromStart, below, forSnapshot, limit);

        return true;
    }

    /// <summary>
    /// Finds the partitions where the position this leaf is about to store, in its row or as a
    /// snapshot's claim, lies below the oldest record. Stored, it would say that the leaf needs the
    /// records above it. They are gone, so its next opening would refuse, although it has lost nothing.
    /// Such a partition is left out and the rest is stored; the next opening reads it from the start.
    /// Asked only of a partition read from the log's start, until its row has a position and the read
    /// has passed it. Before a snapshot also while the leaf holds nothing in the partition: the log can
    /// have passed its position, and the snapshot's claim would outlive what the row says about that (#7029).
    /// Without an answer the partition is left out as well. A claim that a snapshot already has is never asked about, and stays.
    /// </summary>
    private async Task NoteBelowOldestRecordAsync(bool[] readFromStart, bool[] below, bool forSnapshot, CancellationToken limit)
    {
        if (_projectionDiscarded || state.State.TreeId is not { } treeId)
        {
            Array.Clear(below);
            return;
        }

        for (var partition = 0; partition < readFromStart.Length; partition++)
        {
            if (!readFromStart[partition])
                continue;

            below[partition] = false;
            var persisted = GetPersistedCheckpointForPartition(partition);
            var claimsForNothing = forSnapshot && HeldNothingAt(partition);
            if (WasEverCovered(partition) || (!_cacheUnanchored && persisted >= 0 && !claimsForNothing))
            {
                readFromStart[partition] = false;
                continue;
            }

            // Until a cold read has passed the row's position, a snapshot claims what was read so far.
            // The row's own position is stored already.
            var position = _cacheUnanchored ? UnanchoredCoverageFor(partition) : GetCurrentCheckpointForPartition(partition);
            if (position < 0 || (position == persisted && !claimsForNothing))
                continue;

            try
            {
                below[partition] = await ReadTailAsync(treeId, partition, limit) > position + 1;
            }
            catch (Exception fault)
            {
                ResolveLogger()?.LogDebug(
                    fault,
                    "Leaf {Leaf} of tree '{TreeId}' stores no position in log partition {Partition} yet: it could not read the oldest record there.",
                    context.GrainId, treeId, partition);
                below[partition] = true;
            }
        }
    }

    /// <summary>
    /// Sets the claim of every partition below the oldest record to -1, and lowers a claim on reads that are not known to be
    /// whole. Returns whether a claim is left: a snapshot without one can never be read back.
    /// </summary>
    private bool WithdrawUnprovenClaims(long[] claims)
    {
        var lowered = false;
        for (var partition = 0; partition < claims.Length; partition++)
        {
            var claim = Math.Min(claims[partition], KnownWholeUpTo(partition));
            if (partition < _belowOldestRecord?.Length && _belowOldestRecord[partition] && DurableSnapshotCoverageForPartition(partition) < 0)
                claim = -1;

            lowered |= claim < claims[partition];
            claims[partition] = claim;
        }

        return !lowered || claims.Any(claim => claim >= 0);
    }

    /// <summary>
    /// Up to which offset the reads of <paramref name="partition"/> are known to be whole. While a replay is under way, or after
    /// one was cut off, the log may have been trimmed under the reads. Above this offset neither the row nor a snapshot nor the
    /// birth of a new leaf may name a position until the log has answered. There is no limit once it has confirmed all that was read.
    /// </summary>
    private long KnownWholeUpTo(int partition) =>
        partition < _replayStarts?.Length && _replayStarts[partition] is { } start
            ? Math.Max(StoredSince(partition, start), _confirmedUpTo![partition])
            : long.MaxValue;

    /// <summary>
    /// A replay may start below the stored position, with an empty cache. It has then read again only what lies above its start,
    /// until it stores a position itself.
    /// </summary>
    private long StoredSince(int partition, (long From, long Persisted) start)
    {
        var persisted = GetPersistedCheckpointForPartition(partition);
        return Math.Max(persisted > start.Persisted ? persisted : start.From, DurableSnapshotCoverageForPartition(partition));
    }

    /// <summary>
    /// Asks the log whether what was read in <paramref name="partition"/> was still all there, and notes it. Returns
    /// <see langword="false"/> only when records are missing. If the question fails or has no answer in time, nothing is noted.
    /// </summary>
    private async Task<bool> ConfirmReadsAsync(string treeId, int partition, (long From, long Persisted)?[] starts, long[] confirmed, CancellationToken limit)
    {
        if (starts[partition] is not { } start)
            return true;

        var whole = Math.Max(StoredSince(partition, start), confirmed[partition]);
        if (GetCurrentCheckpointForPartition(partition) <= whole)
            return true;

        // A cold read may still be below the stored position. Only what it has read is confirmed.
        var read = _cacheUnanchored ? UnanchoredCoverageFor(partition) : GetCurrentCheckpointForPartition(partition);
        var ended = _readsEnded;
        try
        {
            await ThrowIfRecordsAreMissingAsync(treeId, partition, whole, limit);
        }
        catch (LeafProjectionStaleException)
        {
            return false;
        }
        catch (OperationCanceledException) when (limit.IsCancellationRequested)
        {
            return true;
        }
        catch (Exception fault)
        {
            LogReadsNotChecked(fault, treeId, partition);
            return true;
        }

        // Another replay may have started meanwhile, with a start of its own.
        if (starts[partition] != start)
            return true;
        confirmed[partition] = Math.Max(confirmed[partition], read);
        if (ended is not null && ended == _readsEnded)
            starts[partition] = null;
        return true;
    }

    /// <summary>A question that got an error for an answer says nothing against the leaf, and confirms nothing.</summary>
    private void LogReadsNotChecked(Exception fault, string treeId, int partition) =>
        ResolveLogger()?.LogWarning(
            fault,
            "Leaf {Leaf} of tree '{TreeId}' could not check whether partition {Partition} of the log was trimmed while it was reading it.",
            context.GrainId, treeId, partition);

    /// <summary>
    /// The retryable refusal of a leaf that cannot open because one partition of its log fails to say what its oldest record is. The leaf has
    /// records left to read there, and cannot tell whether one of them is gone.
    /// </summary>
    private LatticeSaturatedException CreateOldestRecordUnknownRefusal(string treeId, int partition, Exception fault) =>
        new(
            $"Leaf {context.GrainId} of tree '{treeId}' cannot open yet: partition {partition} of its log did not say which record is its oldest "
            + $"({fault.GetType().Name}: {fault.Message}), so the leaf cannot tell whether one that it needs is gone. Nothing was applied. Retry with backoff.",
            treeId,
            LatticeSaturationSource.ReplayPermitAdmission,
            fault);

    private async Task ThrowIfTrimmedDuringReplayAsync(CancellationToken cancellationToken)
    {
        if (_replayStarts is not { } starts || state.State.TreeId is not { } treeId)
            return;

        for (var partition = 0; partition < starts.Length; partition++)
        {
            if (starts[partition] is not { } start)
                continue;

            try
            {
                await ThrowIfRecordsAreMissingAsync(treeId, partition, StoredSince(partition, start), cancellationToken);
                if (starts[partition] == start)
                    starts[partition] = null;
            }
            catch (Exception fault) when (fault is not LeafProjectionStaleException && !cancellationToken.IsCancellationRequested)
            {
                LogReadsNotChecked(fault, treeId, partition);
            }
        }
    }

    /// <summary>
    /// Refuses to go on when records above <paramref name="held"/> that the leaf needs are no longer
    /// in the log. Otherwise returns where to read from: <paramref name="held"/>, or just below the
    /// oldest record when only records from before the leaf's birth are gone.
    /// </summary>
    private async Task<long> ThrowIfRecordsAreMissingAsync(string treeId, int partition, long held, CancellationToken cancellationToken)
    {
        var covered = WasEverCovered(partition);
        var needsStart = NeedsWholeLog(partition);

        // A leaf that holds nothing and never did is new, and needs only what was appended since. An
        // activation whose projection a rebuild discarded holds nothing either, and stores nothing.
        if (_projectionDiscarded || (held < 0 && !covered && !needsStart))
            return held;

        var oldest = await ReadTailAsync(treeId, partition, cancellationToken);
        if (oldest <= held + 1)
            return held;

        if (state.State.LogEndsAtBirth is { } ends && partition < ends.Length && oldest <= ends[partition] + 1)
        {
            _trimBelowBirthLogged ??= new bool[ends.Length];
            if (!_trimBelowBirthLogged[partition])
            {
                _trimBelowBirthLogged[partition] = true;
                ResolveLogger()?.LogWarning(
                    "Leaf {Leaf} of tree '{TreeId}' has read partition {Partition} of the log up to offset {Held}, but the "
                    + "oldest record left is {Oldest}. The log ended at {BirthEnd} when the leaf was born, so only records "
                    + "from before its birth are gone and none of its own. It opens from the oldest record.",
                    context.GrainId, treeId, partition, held, oldest, ends[partition]);
            }

            return oldest - 1;
        }

        if (HeldNothingAt(partition))
        {
            ResolveLogger()?.LogInformation(
                "Leaf {Leaf} of tree '{TreeId}' has read partition {Partition} of the log up to offset {Held}, but the oldest record left is "
                + "{Oldest}. It held nothing there, so none of the records that are gone was its own. It opens from the oldest record.",
                context.GrainId, treeId, partition, held, oldest);
            return oldest - 1;
        }

        _lastStaleReplayPartition = partition;
        throw new LeafProjectionStaleException(
            $"Leaf {context.GrainId} of tree '{treeId}' cannot open: it needs the records of log partition {partition} from "
            + $"offset {held + 1}, but the log has been trimmed and begins at {oldest}. Offsets {held + 1} to {oldest - 1} are "
            + "gone, and no snapshot of the leaf holds them. A projection rebuild lets the leaf open with what its "
            + "snapshot and the log still hold. It does not bring those records back: restore them from a backup or a peer. "
            + "See docs/lattice/projection-rebuild.md.");
    }

    /// <summary>
    /// The first leaf of a shard reads where each log partition ends before it appends anything. The
    /// next write of its row stores it, so this costs no write of its own. A failed read leaves it
    /// unknown.
    /// </summary>
    private async Task NoteLogEndsAtBirthAsync(string treeId)
    {
        try
        {
            var ends = new long[Math.Max(1, (await GetOptionsAsync()).WalPartitions)];
            var heads = await Task.WhenAll(Enumerable.Range(0, ends.Length)
                .Select(p => grainFactory.GetGrain<ILeafReplayCoordinatorGrain>($"{treeId}/{p}").GetHeadOffsetAsync()));
            for (var p = 0; p < ends.Length; p++)
                ends[p] = heads[p] - 1;
            state.State.LogEndsAtBirth = ends;
        }
        catch (Exception fault)
        {
            ResolveLogger()?.LogDebug(fault, "Leaf {Leaf} of tree '{TreeId}' could not read where the log ends at its birth.", context.GrainId, treeId);
        }
    }
}
