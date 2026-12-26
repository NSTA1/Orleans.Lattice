using System.Diagnostics;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Reads the log again, within the same opening, where storage did not answer in time (issue #7014).
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// Runs one log read of a replay. While the leaf opens, a read given up at its deadline is made
    /// again: ending the attempt there threw away nearly all it had read once the row could hold no
    /// more replay work, and the next attempt began with the same read. The attempt ends when it has
    /// stood still for as long as a caller would let it (issue #7011).
    /// </summary>
    /// <remarks>
    /// The permit goes to the next replay in the queue in between, as it did when the attempt ended,
    /// so slow storage does not keep every permit. A starvation drive makes no second read: the
    /// leaf is open, and the drive has a budget of its own.
    /// </remarks>
    private async Task<T> ReadAgainPastDeadlineAsync<T>(Func<Task<T>> read, CancellationToken cancellationToken)
    {
        var allowed = (await GetOptionsAsync()).LeafReplayBarrierWaitBudget * ReplayBarrierAbandonMultiple;
        while (true)
        {
            try
            {
                return await read();
            }
            catch (ReplaySliceReadDeadlineExceededException) when (
                _replayBarrierArmed && !_replayBarrierSatisfied && DriveSliceReadDeadline.Value is null
                && Stopwatch.GetElapsedTime(_replayBarrierProgressAt) < allowed)
            {
            }

            if (SuspendReplayPermit() is { } suspended)
                await ResumeReplayPermitAsync(suspended, cancellationToken);
        }
    }
}
