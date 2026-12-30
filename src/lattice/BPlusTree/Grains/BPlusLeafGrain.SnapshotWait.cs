namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A leaf waits with its next snapshot while that would hold what an opening could not put right: a change that may stand in the wrong place
/// (issue #7199). An opening from an older snapshot reads it in the log.
/// <para>
/// The log cannot be trimmed meanwhile. So it waits for a limited time, which begins with the first such change and ends with the next snapshot.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>How long a leaf waits in all.</summary>
    internal static readonly TimeSpan SnapshotWaits = TimeSpan.FromMinutes(2);

    private long? _snapshotWaitsSince;

    private bool _snapshotWaitIsSpent;

    /// <summary>Call only with a reason to wait: the time begins with the first call.</summary>
    private bool MayWaitWithSnapshot()
    {
        if (!_snapshotWaitIsSpent)
        {
            _snapshotWaitsSince ??= MissingValueClock.GetTimestamp();
            _snapshotWaitIsSpent = MissingValueClock.GetElapsedTime(_snapshotWaitsSince.Value) >= SnapshotWaits;
        }

        return !_snapshotWaitIsSpent;
    }

    /// <summary>Call once a snapshot is stored.</summary>
    private void EndSnapshotWait() => (_snapshotWaitsSince, _snapshotWaitIsSpent) = (null, false);

    /// <summary>A snapshot was refused for such a reason, and there is none now.</summary>
    private bool OwesSnapshotAfterWait => _snapshotWaitsSince is not null && _settledBesideGap is null;

    /// <summary>Call where the reason goes. The leaf's next attempt could be minutes away.</summary>
    private void StoreSnapshotThatHadToWait()
    {
        if (OwesSnapshotAfterWait)
            HaveDivisionGoOn();
    }
}
