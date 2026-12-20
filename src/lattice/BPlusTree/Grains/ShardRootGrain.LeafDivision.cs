using Microsoft.Extensions.Logging;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Root-driven completion of a leaf division, off the latency of the write that
/// made it due (issue #5847).
/// </summary>
/// <remarks>
/// <para>
/// Under concurrent load a point write that leaves a leaf over capacity no longer
/// carries the division (a batch write still does). The leaf registers it here (<see cref="RequestLeafDivisionAsync"/>)
/// and the write returns. This shard root then has the leaf divide and links the
/// result through <see cref="PromoteRootAsync"/>, the same path a division
/// returned by a write takes, with the same donor acknowledgement. A lone writer -
/// no other write in flight on this shard root - still divides inline, so a
/// division is taken off a write only where it would otherwise sit on the tail of
/// writes queued beside it (see <see cref="ShouldDeferLeafDivision"/>).
/// </para>
/// <para>
/// <b>Why the root runs it, and why it is counted.</b> Inline, a division ran inside
/// a point write, and every serial turn on this activation - the serial reads,
/// scans, counts and statistics, and every topology transition (split, fold,
/// resize and reshard phases, bulk load, reclaim) - waited for that write to drain
/// (see <c>ShardRootGrain.PointWriteQuiesce.cs</c>). A pending division is counted
/// in <see cref="SerialExcludedCallsInFlight"/> for exactly that reason: a serial
/// turn waits for it as it waited for the write that divided, so nothing a client
/// can observe through this shard root changes, and no topology operation can
/// start part-way through a division. Writes are not held back, as they were not
/// by an inline division. Like a saga resolution it waits out a serial turn that is
/// already active before it is counted, and it holds a deferred deactivation only
/// if it was registered before the deactivation was requested.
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
    private const int MaxLeafDivisionsPerRun = 8;

    /// <summary>
    /// Leaves whose division is registered and not yet finished, mapped to whether
    /// another request arrived while it ran (and the run must look again).
    /// </summary>
    private readonly Dictionary<GrainId, bool> _leafDivisions = [];

    /// <summary>
    /// Root-driven leaf divisions counted against serial turns. Every one also
    /// holds a deferred deactivation: none is counted once a deactivation has been
    /// requested.
    /// </summary>
    private int _leafDivisionsInFlight;

    /// <summary>Root-driven leaf divisions currently counted. Exposed for unit tests.</summary>
    internal int LeafDivisionsInFlight => _leafDivisionsInFlight;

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

        _leafDivisions[leafId] = false;

        // Runs synchronously until its first real await, so with no serial turn
        // active the division is counted before this call returns, and therefore
        // before the write that requested it does.
        _ = RunLeafDivisionAsync(leafId);
        return Task.FromResult(true);
    }

    /// <summary>
    /// Whether a division a write made due is taken off that write's latency: only
    /// under concurrent load, when this shard root has another write in flight
    /// besides the requester's own. A lone writer divides inline. So does any write
    /// while a serial turn is active or a deactivation is pending: a division
    /// deferred then would only wait for that turn or be lost with the activation,
    /// and a batch write's inline division has always been free to run beside a
    /// serial turn.
    /// </summary>
    private bool ShouldDeferLeafDivision() =>
        !_deactivationRequested
        && _serialTurnsActive == 0
        && _interleavedPointWritesInFlight + Volatile.Read(ref _interleavedBatchWritesInFlight) > 1;

    private async Task RunLeafDivisionAsync(GrainId leafId)
    {
        var counted = false;
        try
        {
            // Loop: another serial turn may become active between the release and
            // this continuation running.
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

            await PrepareForWriteAsync();
            var leaf = ResolveLeafGrain(leafId);
            for (var division = 0; division < MaxLeafDivisionsPerRun; division++)
            {
                _leafDivisions[leafId] = false;
                var split = await leaf.CompleteRequestedDivisionAsync();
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
            if (counted && --_leafDivisionsInFlight == 0)
            {
                ReleaseSerialTurnDrainIfIdle();
                CompleteDeferredDeactivation();
            }
        }
    }
}
