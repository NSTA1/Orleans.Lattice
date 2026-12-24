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
    /// <see langword="null"/> once a replay has read everything; one that failed leaves it, so that
    /// what it had not checked is not stored when the activation ends.
    /// </summary>
    private (long From, long Persisted)?[]? _replayStarts;

    private bool[]? _trimBelowBirthLogged;

    private bool WasEverCovered(int partition) =>
        state.State.SnapshotCoveredPartitions is { } flags && partition < flags.Length && flags[partition];

    private bool NeedsWholeLog(int partition) =>
        state.State is { BirthReadPositionsRebuilt: true, BirthReadPositions: { } positions }
            && partition < positions.Length && positions[partition] == NeedsLogFromStart;

    private void NoteReplayStart(int partition, int partitionCount, long start)
    {
        if (_replayStarts is null || _replayStarts.Length != partitionCount)
            _replayStarts = new (long, long)?[partitionCount];

        _replayStarts[partition] = (start, GetPersistedCheckpointForPartition(partition));
    }

    /// <summary>
    /// Ends the watch over a replay that has read every partition, and refuses when the log was
    /// trimmed past what the replay had stored. It asks after the reads: if the log still begins at
    /// or below the stored position, every one of them was complete.
    /// </summary>
    private async Task FinishReplayReadsAsync(CancellationToken cancellationToken)
    {
        await ThrowIfTrimmedDuringReplayAsync(everyPartition: true, cancellationToken);
        _replayStarts = null;
    }

    /// <summary>
    /// Whether what a running replay has read so far may be stored. When records are missing the
    /// caller stores nothing, and the replay refuses once it has read everything.
    /// </summary>
    private async Task<bool> MayStoreReplayProgressAsync()
    {
        try
        {
            await ThrowIfTrimmedDuringReplayAsync(everyPartition: false, CancellationToken.None);
            return true;
        }
        catch (LeafProjectionStaleException)
        {
            return false;
        }
    }

    private async Task ThrowIfTrimmedDuringReplayAsync(bool everyPartition, CancellationToken cancellationToken)
    {
        if (_replayStarts is not { } starts || state.State.TreeId is not { } treeId)
            return;

        for (var partition = 0; partition < starts.Length; partition++)
        {
            if (starts[partition] is not { } start)
                continue;

            // A replay may start below the stored position, with an empty cache. It has then
            // read again only what lies above its start, until it stores a position itself.
            var persisted = GetPersistedCheckpointForPartition(partition);
            var stored = Math.Max(
                persisted > start.Persisted ? persisted : start.From,
                DurableSnapshotCoverageForPartition(partition));
            if (!everyPartition && GetCurrentCheckpointForPartition(partition) <= stored)
                continue;

            try
            {
                await ThrowIfRecordsAreMissingAsync(treeId, partition, stored, cancellationToken);
            }
            catch (Exception fault) when (fault is not LeafProjectionStaleException && !cancellationToken.IsCancellationRequested)
            {
                // A question that got no answer says nothing against the leaf.
                ResolveLogger()?.LogWarning(
                    fault,
                    "Leaf {Leaf} of tree '{TreeId}' could not check whether partition {Partition} of the log was trimmed while it was reading it.",
                    context.GrainId, treeId, partition);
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
