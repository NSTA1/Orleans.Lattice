using System.Diagnostics;
using Microsoft.Extensions.Logging;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The store refuses the leaf's row while the leaf reads its log. The row then holds every prepare whose batch's end has not
/// been read yet, and with many batches it is larger than some stores accept. What an opening stores of its progress is only
/// there to spare the next one work, so the opening reads on. The row gets small again as the ends are read.
/// </summary>
/// <remarks>
/// Nothing counts as stored that is not. The write's failure has put the position back to pending
/// (<see cref="RollbackCheckpointCommit"/>), and what the log may be trimmed to goes by the stored position. A snapshot may
/// claim more, but not past a record that the stored row lacks (<see cref="HoldClaimBelowUnstoredReplayWork"/>).
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    private static readonly TimeSpan ShortestWaitAfterRefusedRow = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan LongestWaitAfterRefusedRow = TimeSpan.FromMinutes(5);

    /// <summary>The fault of the last write of the row that carried a position, to tell it from all else that can fail there.</summary>
    private Exception? _rowWriteFault;

    /// <summary>How many records the row held when it was refused, and how long to wait before it is tried again.</summary>
    private (int Records, TimeSpan Wait)? _refusedRow;

    private int RecordsInRow => state.State.UnresolvedReplayWork?.Count ?? 0;

    /// <summary>Whether a try would most likely be refused again: hardly less is in the row, and not much time has passed.</summary>
    private bool WaitsAfterRefusedRow =>
        _refusedRow is { } refused && (_bankingIncrementalReplayProgress || !_replayBarrierSatisfied)
        && RecordsInRow * 2 >= refused.Records && !HasIntervalElapsed(refused.Wait);

    /// <summary>
    /// Whether the fault only says that the row could not be written, and the leaf may go on opening. Another activation that
    /// has written the row, or a leaf that was cleared, ends the opening as before, and so does a gap in the log.
    /// </summary>
    private bool IsRefusedRow(Exception fault) =>
        ReferenceEquals(fault, _rowWriteFault) && !_leafStateCleared
        && fault is not (OperationCanceledException or Orleans.Storage.InconsistentStateException);

    /// <summary>Stores how far an opening has read. If the row is refused, the opening goes on without.</summary>
    private async Task StoreOrGoOnAsync(Func<Task> store)
    {
        try
        {
            await store();
        }
        catch (Exception ex) when (IsRefusedRow(ex))
        {
            NoteRefusedRow(ex);
        }
    }

    private void NoteRefusedRow(Exception fault)
    {
        // Reading the state throws if this activation is no longer valid, and that ends the opening.
        var records = RecordsInRow;
        var wait = 2 * (_refusedRow?.Wait ?? _options?.MaterialiserCheckpointInterval ?? TimeSpan.Zero);
        wait = wait < ShortestWaitAfterRefusedRow ? ShortestWaitAfterRefusedRow : wait > LongestWaitAfterRefusedRow ? LongestWaitAfterRefusedRow : wait;
        _refusedRow = (records, wait);
        _lastCheckpointPersistTimestamp = Stopwatch.GetTimestamp();
        ResolveLogger()?.LogWarning(fault,
            "Leaf {GrainId} of tree '{TreeId}' could not store how far it has read its log. Its row holds {Records} records of batches "
            + "whose end it has not read yet. The leaf reads on and tries again after {Wait}, or once the row holds half as many. If it stops "
            + "before that, the next activation reads this part of the log again. If the store refuses the row because of its size, a "
            + "snapshot of the leaf helps, since the next activation then starts behind it.",
            context.GrainId, state.State.TreeId, records, wait);
    }
}
