using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The clock a leaf opens with. Every new stamp has to be above everything the leaf had confirmed, also when it
/// opens after a crash on a silo whose clock is behind, or had taken over a stamp of a cluster whose clock is ahead.
/// It opens with the highest of its row's clock, its snapshot's clock and the records it reads from the log.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// The clock in the last row that is known to be stored: the lowest one the leaf can open with again.
    /// </summary>
    private HybridLogicalClock _clockInRow;

    /// <summary>
    /// <paramref name="clock"/>, or the clock in the stored row if that is lower. A write whose append failed moves
    /// the clock and leaves nothing behind that a later opening could learn it from (issue #7059).
    /// </summary>
    private HybridLogicalClock StoredClock(HybridLogicalClock clock) => _clockInRow < clock ? _clockInRow : clock;

    /// <summary>
    /// Lifts the clock to what the snapshot had seen (issue #7060). The snapshot can claim records that the row does
    /// not know yet, and the opening skips them.
    /// </summary>
    /// <param name="blob">The snapshot the leaf opens from.</param>
    /// <param name="newestStamp">The newest stamp of its rows, where it does not name the leaf's clock.</param>
    private void AdoptClock(LeafSnapshotBlob blob, HybridLogicalClock newestStamp)
    {
        AdvanceProjectionClock(newestStamp);
        _isSnapshotOfOlderSilo = blob.LeafClock is null;
        // Of an attempt before this one, which read the log from another place.
        (_endWithoutWitness, _endsOfBatchesHere, _stagedValuesCarriedOut) = (null, null, null);
        if (blob.LeafClock is { } clock)
        {
            AdvanceProjectionClock(clock);
        }
        else if (state.State.Clock > HybridLogicalClock.Zero)
        {
            // It can have seen deletes that left no row. A leaf that was never written to stays at zero: its pins depend on it.
            AdvanceProjectionClock(new HybridLogicalClock { WallClockTicks = blob.CapturedAtTicks });
        }
    }
}