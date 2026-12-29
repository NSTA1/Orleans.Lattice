using Microsoft.Extensions.Logging;
using Orleans.Runtime;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A leaf that opened beside an append that was still open, and had to take a batch's change from the registry (issue #7199).
/// <para>
/// The registry says that the batch is committed, and not when it ended. If its end is that append, it stands below what the leaf has read
/// already, and a plain value above it has replaced the change. The leaf has put the change on top. It cannot take it out again, but the log can
/// tell: once the leaf has read the end, it opens again. Until then it stores no snapshot, so that opening starts from before the doubt.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>The batches whose changes were settled from the registry beside a gap, on a key that a value or delete replaced which was prepared later.</summary>
    private HashSet<Guid>? _settledBesideGap;

    /// <summary>The keys of those changes.</summary>
    private HashSet<string>? _keysInDoubt;

    /// <summary>The changes that this opening settles from the registry beside a gap.</summary>
    private List<(Guid Batch, string Key, HybridLogicalClock Prepared)>? _changesBesideGap;

    private bool _readEndOfSettled;

    private long _inDoubtSince;

    /// <summary>
    /// How long the leaf waits for that end. It stores no snapshot meanwhile, so a storage call that never returns would hold back the log of
    /// all partitions without an end. After that the change stays where it is.
    /// </summary>
    private static readonly TimeSpan DoubtHolds = TimeSpan.FromMinutes(2);

    /// <summary>Whether the leaf may still open again, so that no snapshot may hold what it has now.</summary>
    private bool IsInDoubt()
    {
        if (_settledBesideGap is not null && MissingValueClock.GetElapsedTime(_inDoubtSince) >= DoubtHolds)
            _settledBesideGap = null;
        return _settledBesideGap is not null;
    }

    /// <summary>Whether the row of <paramref name="key"/> may hold a change that does not belong there. Once it was logged so, no opening could tell.</summary>
    private bool IsRowInDoubt(string key) => _keysInDoubt?.Contains(key) == true && IsInDoubt();

    /// <summary>Call before a batch is settled because the registry says that it is committed.</summary>
    private void NoteSettledBesideGap(Guid batch)
    {
        if (!OwesReadAboveGap() || _pendingTxDeltas?.GetValueOrDefault(batch) is not { Count: > 0 } changes
            || _pendingTx?.GetValueOrDefault(batch) is not { } prepared)
            return;
        foreach (var key in changes.Keys)
        {
            if (prepared.TryGetValue(key, out var change))
                (_changesBesideGap ??= []).Add((batch, key, change.Timestamp));
        }
    }

    /// <summary>
    /// Call once all of them are settled. The order of the ends counts only where the row stands on a value or delete that was prepared after the
    /// change, or is such a value. Then the registry has settled that one too, after the change, and the change may have ended last: the next
    /// opening tells as soon as the gap is closed, also if it finds no end of the change.
    /// </summary>
    private void NoteDoubtsBesideGap()
    {
        foreach (var (batch, key, prepared) in _changesBesideGap ?? [])
        {
            var isGone = Cache.TryPeekRow(key, out var row, out _) && HasReplacedWhatIsOlder(key, row);
            if (!isGone && !(NotedDeleteUnder(key) > prepared))
                continue;
            if (_settledBesideGap is null)
                (_settledBesideGap, _keysInDoubt, _inDoubtSince) = ([], [], MissingValueClock.GetTimestamp());
            _settledBesideGap.Add(batch);
            _keysInDoubt!.Add(key);
            _readEndOfSettled |= isGone;
        }

        _changesBesideGap = null;
    }

    /// <summary>Call for each record that is read. A prepare of such a batch that is read once more counts as well, which costs one opening at most.</summary>
    private void NoteEndRead(in LatticeMutation end) =>
        _readEndOfSettled |= _settledBesideGap?.Contains(end.TransactionId) == true;

    /// <summary>Call when an open leaf has read its log. The end of a batch that is not there comes after everything that is.</summary>
    private void OpenAgainIfEndWasRead()
    {
        if (!IsInDoubt() || OwesReadAboveGap())
            return;
        if (!_readEndOfSettled)
        {
            _settledBesideGap = null;
            return;
        }

        ResolveLogger()?.LogInformation(
            "Leaf {LeafId} of tree {TreeId} opened while the end of a batch was being logged, and has read it now. It opens again to put the batch in its place (issue #7199).",
            context.GrainId,
            MetricTreeId);
        this.DeactivateOnIdle();
    }
}
