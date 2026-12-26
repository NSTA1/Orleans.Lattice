using Microsoft.Extensions.Logging;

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
/// <item><description><b>Cap.</b> At most <see cref="MaxLeafDivisionRuns"/> runs exist,
/// counted or parked. Above that a request is declined: a write divides inline, and
/// a leaf's own re-request backs off and tries again.</description></item>
/// <item><description><b>Backpressure</b>, on the leaf: a write that finds its leaf
/// at twice its capacity divides inline whether or not a request is outstanding, so
/// a leaf does not keep growing while its run is parked.</description></item>
/// </list>
/// <para>
/// So a serial turn waits for at most one division and its link per counted run,
/// and for at most <see cref="MaxLeafDivisionRuns"/> runs.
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

        if (_leafDivisions.Count >= MaxLeafDivisionRuns)
        {
            return Task.FromResult(false);
        }

        _leafDivisions[leafId] = false;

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
            if (counted)
            {
                EndCountedLeafDivision();
            }
        }
    }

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
