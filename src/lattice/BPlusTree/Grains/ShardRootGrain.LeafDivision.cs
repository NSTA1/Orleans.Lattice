using Microsoft.Extensions.Logging;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Root-driven completion of a leaf division, off the latency of the write that
/// made it due (issues #5847 and #6942).
/// </summary>
/// <remarks>
/// <para>
/// A write that leaves a leaf over capacity offers the division here
/// (<see cref="RequestLeafDivisionAsync"/>). When this shard root takes it the
/// write returns, and the root has the leaf divide and links the result through
/// <see cref="PromoteRootAsync"/>, the same path a division returned by a write
/// takes, with the same donor acknowledgement. A batch write offers only with
/// <see cref="LatticeOptions.AsyncBatchLeafSplitCompletion"/> on, and its division is
/// taken even from a lone writer; a point write's only while another write is in
/// flight, so a lone point writer still divides inline (see
/// <see cref="ShouldDeferLeafDivision"/>).
/// </para>
/// <para>
/// <b>Why the root runs it, and why it is counted.</b> Inline, a division ran inside
/// a point write, and every serial turn on this activation - the serial reads,
/// scans, counts and statistics, and every topology transition (split, fold,
/// resize and reshard phases, bulk load, reclaim) - waited for that write to drain
/// (see <c>ShardRootGrain.PointWriteQuiesce.cs</c>). A running division is counted
/// in <see cref="SerialExcludedCallsInFlight"/> for exactly that reason: a serial
/// turn waits for it as it waited for a point write that divided, so none sees a
/// division run here half-done, and no topology operation can start part-way through
/// one. Writes are not held back, as they were not by an inline division. A batch
/// write that divides inline is not counted, and serial turns do run beside it
/// (issue #6951).
/// </para>
/// <para>
/// <b>By-key reads do not wait</b> (issue #6958). The leaf answers them correctly while
/// it divides, so <see cref="RunsBesideLeafDivision"/> lets them run beside a counted
/// run. Such a read is still a serial turn to the run, which yields to it as to any
/// other, and to a write, whose division is not taken while it runs.
/// </para>
/// <para>
/// <b>What bounds the wait</b> (issue #6942). A batch write never held serial turns
/// off, so taking its division must not make them wait long: unbounded, they waited
/// 24 s at the median under an insert-heavy batch load. Three bounds together
/// prevent that:
/// </para>
/// <list type="number">
/// <item><description><b>Yield.</b> A run looks for a waiting serial turn after each
/// division it has linked. If there is one it stops counting, which lets the turn
/// run, and parks until the turn is over. It never parks between a completed
/// division and its link, and a run that has just been counted always divides once
/// before it looks, or back-to-back serial turns could park it for ever.</description></item>
/// <item><description><b>Cap.</b> At most <see cref="MaxLeafDivisionRuns"/> runs that a leaf
/// asked for exist, counted or parked, and one for the leaves a large merge left over
/// their limit (<see cref="DivideFurtherAfterMergeAsync"/>). Above that a request is declined: a write divides inline, and
/// a leaf's own re-request backs off and tries again.</description></item>
/// <item><description><b>Backpressure</b>, on the leaf: a write that finds its leaf
/// at twice its capacity divides inline whether or not a request is outstanding, so
/// a leaf does not keep growing while its run is parked.</description></item>
/// </list>
/// <para>
/// So a serial turn waits for at most one division and its link per counted run,
/// and for at most one run more than <see cref="MaxLeafDivisionRuns"/>.
/// </para>
/// <para>
/// A division that cannot complete here - the leaf declined to start it, the call
/// faulted, or this activation was deactivating - is re-requested by the leaf's
/// own watchdog after a back-off, so it completes with no further write.
/// </para>
/// </remarks>
internal sealed partial class ShardRootGrain
{
    /// <summary>
    /// Ceiling on divisions of one leaf per run. A byte-bound leaf several times
    /// over its bound divides more than once, halving each time; the bound keeps
    /// the run provably finite.
    /// </summary>
    internal const int MaxLeafDivisionsPerRun = 8;

    /// <summary>
    /// Ceiling on root-driven division runs, counted or parked. Every parked run
    /// counts again when the serial turn it waits for ends, so this also bounds how
    /// many divisions the next serial turn can wait for.
    /// </summary>
    internal const int MaxLeafDivisionRuns = 4;

    /// <summary>
    /// The leaf of every run, counted or parked, mapped to whether another request
    /// arrived while it ran (and the run must look again).
    /// </summary>
    private readonly Dictionary<GrainId, bool> _leafDivisions = [];

    /// <summary>
    /// Root-driven leaf divisions counted against serial turns; a parked run is not.
    /// Every one also holds a deferred deactivation: none is counted once a
    /// deactivation has been requested.
    /// </summary>
    private int _leafDivisionsInFlight;

    /// <summary>Root-driven leaf divisions currently counted. Exposed for unit tests.</summary>
    internal int LeafDivisionsInFlight => _leafDivisionsInFlight;

    /// <summary>Root-driven division runs, counted or parked. Exposed for unit tests.</summary>
    internal int LeafDivisionRuns => _leafDivisions.Count;

    /// <inheritdoc />
    public Task<bool> RequestLeafDivisionAsync(GrainId leafId, bool requestedByWrite)
    {
        if (_leafDivisions.ContainsKey(leafId))
        {
            _leafDivisions[leafId] = true;
            return Task.FromResult(true);
        }

        if (requestedByWrite && !ShouldDeferLeafDivision())
        {
            // Divided inline by the write, as it always has been.
            return Task.FromResult(false);
        }

        if (_deactivationRequested)
        {
            // The leaf's watchdog re-requests it on the next activation.
            return Task.FromResult(true);
        }

        if (!requestedByWrite && _leavesOverLimit.Contains(leafId))
        {
            // It waits its turn after a merge. Runs of their own for such leaves would divide them side by side.
            return Task.FromResult(true);
        }

        if (_leafDivisions.Count - (_dividesLeafOverLimit ? 1 : 0) >= MaxLeafDivisionRuns)
        {
            return Task.FromResult(false);
        }

        _leafDivisions[leafId] = false;

        // The leaf itself asks, perhaps because it opened over its limit: then its new halves are too.
        if (!requestedByWrite)
            _leavesOverLimit.Add(leafId);

        // Runs synchronously until its first real await, so with no serial turn
        // active the division is counted before this call returns, and therefore
        // before the write that requested it does.
        _ = RunLeafDivisionAsync(leafId);
        return Task.FromResult(true);
    }

    /// <summary>
    /// Whether a division a write made due is taken off that write's latency. A
    /// batch write that offers one is always relieved of it: with a batch write in flight
    /// the requester is either that write or a point write beside it, and either way the division leaves a
    /// write's latency. A lone point writer divides inline. So does any write
    /// while a serial turn is active or a deactivation is pending: a division
    /// deferred then would only wait for that turn or be lost with the activation.
    /// That is also what lets <see cref="DrainBatchWritesAdmittedBeforeAsync"/>,
    /// which runs inside a serial turn, cover the divisions of the writes it drains.
    /// </summary>
    private bool ShouldDeferLeafDivision() =>
        !_deactivationRequested
        && _serialTurnsActive == 0
        && (Volatile.Read(ref _interleavedBatchWritesInFlight) > 0 || _interleavedPointWritesInFlight > 1);

    private async Task RunLeafDivisionAsync(GrainId leafId)
    {
        var counted = false;
        GrainId? linked = null;
        try
        {
            for (var division = 0; division < MaxLeafDivisionsPerRun; division++)
            {
                // Everything the previous pass divided is linked by now, so a
                // waiting serial turn can run here and see no partial division.
                if (counted && _serialTurnsActive > 0)
                {
                    counted = false;
                    EndCountedLeafDivision();
                }

                if (!counted)
                {
                    // No await may come between the release and the count below: the
                    // release queues this continuation before the runtime admits the next
                    // serial turn, which is what keeps back-to-back turns from parking
                    // the run for ever.
                    while (_serialTurnsActive > 0)
                    {
                        _serialTurnsReleased ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        await _serialTurnsReleased.Task;
                    }

                    if (_deactivationRequested)
                    {
                        return;
                    }

                    _leafDivisionsInFlight++;
                    counted = true;

                    // Again after every park: the serial turn may have moved the topology.
                    await PrepareForWriteAsync();
                }

                _leafDivisions[leafId] = false;
                var split = await ResolveLeafGrain(leafId).CompleteRequestedDivisionAsync();
                if (split is null)
                {
                    if (!_leafDivisions[leafId])
                    {
                        break;
                    }

                    continue;
                }

                if (split.NewSiblingId == linked)
                {
                    // The leaf could not settle the division this run has just linked. Another link at once
                    // would do no better; the leaf asks again after its pause.
                    break;
                }

                linked = split.NewSiblingId;
                while (split is not null)
                {
                    split = await PromoteRootAsync(split);
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            if (logger.IsEnabled(LogLevel.Debug))
            {
                logger.LogDebug(
                    ex,
                    "Shard root {TreeId}/{ShardIndex} could not complete the division of leaf {LeafId}; the leaf re-requests it.",
                    TreeId,
                    ShardIndex,
                    leafId);
            }
        }
        finally
        {
            _leafDivisions.Remove(leafId);
            _leavesOverLimit.Remove(leafId);
            if (counted)
            {
                EndCountedLeafDivision();
            }
        }
    }

    // Issue #6997. A merge divides its leaf once, inside the call. An online copy or a shard
    // division sends far more rows at once than a small leaf holds, so both halves stayed over the
    // limit until somebody wrote to them. The rest of the divisions follow here, one at a time and
    // out of the call: a drain that made them itself took many times as long, and a call of a
    // thousand rows could need hundreds of them.

    /// <summary>The leaves <see cref="_leavesOverLimit"/> names, in the order they divide.</summary>
    private readonly Queue<GrainId> _leavesToDivide = new();

    /// <summary>
    /// The leaves a merge may have left over their limit, until each has divided to within it. The
    /// new half of any division of one joins them.
    /// </summary>
    private readonly HashSet<GrainId> _leavesOverLimit = [];

    private bool _dividesLeavesOverLimit;

    /// <summary>Whether one of the runs in <see cref="_leafDivisions"/> is for a leaf from <see cref="_leavesToDivide"/>.</summary>
    private bool _dividesLeafOverLimit;

    /// <summary>Leaves still waiting to divide after a merge. Exposed for unit tests.</summary>
    internal int LeavesOverLimit => _leavesOverLimit.Count;

    /// <summary>
    /// Has the leaves that took <paramref name="entries"/> divide until each is within its limit, if
    /// there are more of them than a leaf holds. Fewer leave no half over the limit. With
    /// <see cref="LatticeOptions.AsyncLeafSplitCompletion"/> off the call has divided them already.
    /// </summary>
    private async ValueTask DivideFurtherAfterMergeAsync(GrainId leafId, Dictionary<string, LwwValue<byte[]>> entries, SplitResult? split)
    {
        var options = await GetOptionsAsync();
        if (!options.AsyncLeafSplitCompletion || !HoldsMoreThanALeaf(entries, options))
            return;

        DivideFurther(leafId);

        // Part of the rows may have gone on to other leaves, which divided as well.
        if (split?.Donor is { } donor)
            DivideFurther(donor);
        foreach (var more in split?.Additional ?? [])
        {
            if (more.Donor is { } other)
                DivideFurther(other);
        }
    }

    internal static bool HoldsMoreThanALeaf(Dictionary<string, LwwValue<byte[]>> rows, ResolvedLatticeOptions options)
    {
        if (rows.Count > options.MaxLeafKeys)
            return true;
        if (options.MaxLeafBytes <= 0)
            return false;

        var bytes = 0L;
        foreach (var (key, row) in rows)
            bytes += LeafEntryCache.EntryBytes(key, row.Value);
        return bytes > options.MaxLeafBytes;
    }

    private void DivideNewHalfOfLeafOverLimit(SplitResult split)
    {
        if (split is { ChildIsLeaf: true, Donor: { } donor } && _leavesOverLimit.Contains(donor))
            DivideFurther(split.NewSiblingId);
    }

    private void DivideFurther(GrainId leafId)
    {
        if (!_leavesOverLimit.Add(leafId))
        {
            // It waits its turn, or its run looks again before it ends.
            if (_leafDivisions.ContainsKey(leafId))
                _leafDivisions[leafId] = true;
            return;
        }

        _leavesToDivide.Enqueue(leafId);
        if (!_dividesLeavesOverLimit)
        {
            _dividesLeavesOverLimit = true;
            _ = DivideLeavesOverLimitAsync();
        }
    }

    /// <summary>
    /// One run after the other, beside the <see cref="MaxLeafDivisionRuns"/> that leaves request, so a
    /// serial turn waits for one division more at most. A leaf that does not get within its limit here,
    /// because its division fails or this activation ends, asks again by itself: it has a timer for that
    /// while it stays open (<c>BPlusLeafGrain.RequestNextDivision</c>), and asks when it next opens.
    /// </summary>
    private async Task DivideLeavesOverLimitAsync()
    {
        try
        {
            while (!_deactivationRequested && _leavesToDivide.TryDequeue(out var leafId))
            {
                while (_leafDivisions.ContainsKey(leafId))
                    await Task.Delay(LeafDivisionRunPoll);

                // Again: the run it waited for took the leaf out.
                _leavesOverLimit.Add(leafId);
                _leafDivisions[leafId] = false;
                _dividesLeafOverLimit = true;
                try
                {
                    await RunLeafDivisionAsync(leafId);
                }
                finally
                {
                    _dividesLeafOverLimit = false;
                }
            }
        }
        finally
        {
            // Not the leaves whose own runs are still going.
            _leavesOverLimit.ExceptWith(_leavesToDivide);
            _leavesToDivide.Clear();
            _dividesLeavesOverLimit = false;
        }
    }

    private static readonly TimeSpan LeafDivisionRunPoll = TimeSpan.FromMilliseconds(50);

    /// <summary>Stops counting one run, waking a serial turn or deactivation that waited for the last.</summary>
    private void EndCountedLeafDivision()
    {
        if (--_leafDivisionsInFlight == 0)
        {
            ReleaseSerialTurnDrainIfIdle();
            CompleteDeferredDeactivation();
        }
    }
}
