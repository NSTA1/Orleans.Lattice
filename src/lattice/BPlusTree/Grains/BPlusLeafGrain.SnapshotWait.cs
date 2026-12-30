namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A leaf waits with its next snapshot while that would hold what an opening could not put right: a change that may stand in the wrong place
/// (issue #7199), or one beside an open batch that replaces the key (issue #7182). An opening from an older snapshot reads both in the log.
/// <para>
/// The log cannot be trimmed meanwhile. So all of a leaf's reasons share one time, which begins with the first and ends with the next snapshot.
/// Once it was not enough, the leaf stores snapshots as if there were no reason, until it has stored one that had none: batch after batch over
/// the same counter would otherwise hold back the log most of the time.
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

    /// <summary>Call once a snapshot is stored. <paramref name="hadReason"/> says whether it was stored although there was a reason to wait.</summary>
    private void EndSnapshotWait(bool hadReason)
    {
        _snapshotWaitsSince = null;
        _snapshotWaitIsSpent &= hadReason;
    }

    /// <summary>A snapshot was refused for such a reason, and there is none now.</summary>
    private bool OwesSnapshotAfterWait => _snapshotWaitsSince is not null && _settledBesideGap is null && !KeepsChangesBesideOpenBatch();

    /// <summary>
    /// Call where a reason goes. The leaf's next attempt could be minutes away, and meet the next such batch: the time would be over then, although
    /// the leaf had not waited for that one.
    /// </summary>
    private void StoreSnapshotThatHadToWait()
    {
        if (OwesSnapshotAfterWait)
            HaveDivisionGoOn();
    }

    /// <summary>Whether a batch that replaces a key is open, and the leaf keeps what was changed beside it. A snapshot has only the row, not that list.</summary>
    private bool KeepsChangesBesideOpenBatch()
    {
        if (_changesBeside is null)
            return false;
        foreach (var beside in _changesBeside.Values)
        {
            if (beside is { IsGivenUp: false } and ({ Changes.Count: > 0 } or { LaterUnder: not null, HoldsOlder: true }))
                return true;
        }

        return false;
    }
}
