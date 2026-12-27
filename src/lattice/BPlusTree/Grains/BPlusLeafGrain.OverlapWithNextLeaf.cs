using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A leaf that claims keys of the next one (issue #7087). v10.6.0 could divide a leaf a second time beside a division
/// under way, at a higher key. The leaf then ended there again, above where its next leaf begins. Calls for one key
/// never went to it. But once it had opened again it held old rows of these keys, and a scan that had passed them took
/// the next leaf for one it had read already.
/// <para>
/// Before such a leaf answers a walk, it asks its next leaf where that begins, and ends there. It cannot tell whether a row above
/// that is an old copy or, very rarely, the only copy of a write. So it does not hand the rows on, which could bring a
/// deleted key back, and does not drop them either: no read, count or copy sees them, and every snapshot keeps them.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>The rows of the next leaf's keys that this leaf holds, in key order, or <see langword="null"/>.</summary>
    private List<LeafSnapshotRow>? _rowsPastTheEnd;

    /// <summary>What they add to <see cref="LeafEntryCache.StateBytes"/>'s measure in a snapshot.</summary>
    private long _bytesPastTheEnd;

    /// <summary>A snapshot is stored only to keep such rows. It must not divide the leaf, whose bound is wrong still.</summary>
    private bool _comparesItsEnd;

    /// <summary>From when the leaf compares its end, after an answer that did not come or a snapshot that was not kept.</summary>
    private long _compareEndFrom;

    /// <summary>The comparison under way, if any. A second walk waits for it, since the leaf still answers with these rows.</summary>
    private Task? _comparison;

    /// <summary>Call when an opening has read the log, before the leaf answers anything.</summary>
    private void SetAsideRowsPastTheEnd()
    {
        if (state.State.NextLeafBegan is not { Length: > 0 } end)
            return;
        SetAsideRowsFrom(end);
        WarnOfRowsPastTheEnd(null);
    }

    /// <summary>
    /// Call before the leaf answers for a range or for all it holds, as every walk of the leaves asks it to. A walk
    /// calls the next leaf after this one anyway. An opening does not ask: it would wake the next leaf, which would wake
    /// the one behind it. Asks once, unless the leaf's row is not stored after that, and once more after the leaf took
    /// over another one's range. The next leaf answers from its stored row, also while it opens.
    /// </summary>
    private ValueTask CompareEndWithNextLeafAsync() =>
        _comparison is { IsCompleted: false } running ? new ValueTask(running)
        : MayClaimKeysOfTheNextLeaf && Environment.TickCount64 >= _compareEndFrom ? new ValueTask(_comparison = EndWhereTheNextLeafBeginsAsync(holdsGate: false))
        : ValueTask.CompletedTask;

    /// <summary>While the leaf divides, its new leaf begins below its end by rights.</summary>
    private bool MayClaimKeysOfTheNextLeaf =>
        state.State is { NextLeafBegan: null, TreeId: not null, HighKeyExclusive: not null, NextSibling: { } next, PendingReclaimSuccessorId: null }
        && next != context.GrainId
        && !NeedsSplitRecovery
        && !RangeIsEmpty;

    /// <summary>
    /// Returns whether the leaf now claims no key of the next one, as far as that one says. Never throws. It takes
    /// <c>_splitGate</c> only if the leaf does: a write that finds the gate held does not divide the leaf.
    /// </summary>
    private async Task<bool> EndWhereTheNextLeafBeginsAsync(bool holdsGate)
    {
        try
        {
            if (!MayClaimKeysOfTheNextLeaf)
                return true;
            _compareEndFrom = Environment.TickCount64 + (long)RowOwnerSilencePause.TotalMilliseconds;
            var (claimed, next) = (state.State.HighKeyExclusive!, state.State.NextSibling!.Value);
            var range = (await grainFactory.GetGrain<IBPlusLeafGrain>(next).GetKeyRangeAndNextSiblingAsync().WaitAsync(RowOwnerAnswerLimit)).KeyRange;
            if (!IsStillAsAsked(claimed, next))
            {
                _compareEndFrom = 0;
                return false;
            }

            // The second new leaf got the range from the higher key to where the first one begins.
            var begins = range is { LowKeyInclusive: { } low, HighKeyExclusive: { } high } && string.CompareOrdinal(low, high) >= 0
                ? high
                : range.LowKeyInclusive;
            if (begins == claimed)
            {
                state.State.NextLeafBegan = "";
                return true;
            }

            if (begins is null || string.CompareOrdinal(begins, claimed) > 0)
                return true;
            if (string.CompareOrdinal(begins, state.State.LowKeyInclusive) <= 0)
                return false;
            if (holdsGate)
                return await EndAtAsync(begins, claimed);
            if (!_splitGate.Wait(0))
                return false;

            try
            {
                return IsStillAsAsked(claimed, next) && await EndAtAsync(begins, claimed);
            }
            finally
            {
                _splitGate.Release();
                RequestDivisionIfOverLimit();
            }
        }
        catch (Exception ex)
        {
            LogRowsAboveRange(LogLevel.Debug, ex, "could not compare its upper bound with where its next leaf begins", issue: 7087);
            return false;
        }
    }

    /// <summary>Whether no division and no take-over came between the question and its answer.</summary>
    private bool IsStillAsAsked(string claimed, GrainId next) =>
        MayClaimKeysOfTheNextLeaf && state.State.HighKeyExclusive == claimed && state.State.NextSibling == next;

    /// <summary>Call with <c>_splitGate</c> held. Returns whether the leaf ends there now.</summary>
    private async Task<bool> EndAtAsync(string begins, string claimed)
    {
        if (await MayOweRowsToABulkAppendAsync())
            return false;

        // An opening skips what the log holds of keys the leaf does not claim. So before it stops claiming them,
        // the rows have to be in a snapshot.
        if (Cache.HasKeyAtOrAboveWithoutHydrating(begins))
        {
            var kept = _snapshotKeptRevision;
            _comparesItsEnd = true;
            try
            {
                await TryCaptureSnapshotForAdvisoryAsync();
            }
            finally
            {
                _comparesItsEnd = false;
            }

            if (_snapshotKeptRevision == kept)
            {
                LogRowsAboveRange(LogLevel.Warning, null, "claims keys of its next leaf, so that scans can miss keys. It could not store the rows it holds of them, and tries again later", issue: 7087);
                return false;
            }
        }

        SetHighKeyExclusive(begins);
        state.State.NextLeafBegan = begins;
        try
        {
            await PersistAsync();
        }
        catch
        {
            SetHighKeyExclusive(claimed);
            state.State.NextLeafBegan = null;
            throw;
        }

        SetAsideRowsFrom(begins);
        WarnOfRowsPastTheEnd(claimed);
        return true;
    }

    private void SetAsideRowsFrom(string end)
    {
        // An opening that is tried again finds them in the cache once more, if it reads the snapshot again.
        if (!Cache.HasKeyAtOrAboveWithoutHydrating(end))
            return;
        (_rowsPastTheEnd, _bytesPastTheEnd) = (null, 0);
        foreach (var (key, row) in Cache.EnumerateRange(end, null))
        {
            (_rowsPastTheEnd ??= []).Add(new LeafSnapshotRow(key, row, Cache.GetMergeMode(key)));
            _bytesPastTheEnd += LeafEntryCache.EntryBytes(key, row.Value);
        }

        foreach (var row in _rowsPastTheEnd ?? [])
            RemoveEntry(row.Key);
        BumpLocalRevision();
    }

    /// <summary>The rows a snapshot adds to those of the cache. All of the cache's sort before them.</summary>
    private IReadOnlyList<LeafSnapshotRow> RowsPastTheEndToStore() => _rowsPastTheEnd ?? (IReadOnlyList<LeafSnapshotRow>)[];

    private void WarnOfRowsPastTheEnd(string? claimed)
    {
        if (claimed is null && _rowsPastTheEnd is null)
            return;
        ResolveLogger()?.LogWarning(
            "Leaf {LeafId} of tree {TreeId} was divided twice at once by v10.6.0 or older and claimed keys of its next leaf (issue #7087). That leaf begins at '{End}'{Before}. "
            + "This one holds {Rows} rows of keys from there on, which reads by key never found on it. Scans, counts and copies leave them out as well. Nearly always they are old copies. "
            + "They are kept with the leaf. Resizing the tree makes a copy without them and removes them for good.",
            context.GrainId, state.State.TreeId, state.State.NextLeafBegan, claimed is null ? "" : $", and this one had ended at '{claimed}'", _rowsPastTheEnd?.Count ?? 0);
    }
}
