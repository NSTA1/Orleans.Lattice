using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A batch deletes a key that another batch changes as a CRDT (issue #7162). The ends of the two reach the leaf in any
/// order, and an opening reads them in another. A change is added to what the row holds then, so on top of the delete it
/// brought the key back, and a delete that came after it found a row with a newer stamp and did nothing.
/// <para>
/// So the prepares decide: a change that was prepared before the delete is deleted with the key, as a plain value is that
/// has the older stamp. A change that begins once the delete is confirmed comes after it.
/// </para>
/// </summary>
/// <remarks>
/// One case is left as it was. If a change is prepared or made between a batch delete's prepare and its decision, and lands
/// first, the row holds amounts from before and after the delete, and the delete leaves it alone.
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// By key, the stamp of an open batch's delete that all in the row is older than, although the row has a newer stamp:
    /// a change that was prepared before that delete has ended first.
    /// </summary>
    private Dictionary<string, HybridLogicalClock>? _rowsBelowOpenDeletes;

    /// <summary>
    /// Call before a CRDT change of <paramref name="key"/> gets its stamp. If a batch deletes the key and is decided, its
    /// end is applied first: the caller of that batch may have had its answer, and this change must not be added to what
    /// the batch has deleted. Asks only if such a batch is open here.
    /// </summary>
    private ValueTask ApplyDecidedDeletesBeforeAsync(string key) =>
        IsDeletedByOpenBatch(key) ? new(ApplyDecidedBatchesAsync(key, endExclusive: null)) : ValueTask.CompletedTask;

    /// <summary>The same for a change that a batch stages.</summary>
    private ValueTask ApplyDecidedDeletesBeforeStagingAsync(string key) =>
        LatticeAtomicBatchContext.ChangeOf(key) is null || LatticeAtomicBatchContext.Deletes(key) ? ValueTask.CompletedTask : ApplyDecidedDeletesBeforeAsync(key);

    private bool IsDeletedByOpenBatch(string key)
    {
        foreach (var prepared in _pendingTx?.Values ?? Enumerable.Empty<Dictionary<string, LwwValue<byte[]>>>())
        {
            if (prepared.TryGetValue(key, out var value) && value.IsTombstone)
                return true;
        }

        return false;
    }

    /// <summary>Whether what a batch had prepared for a key came before another batch's delete. Stamps from different clusters say nothing about that.</summary>
    internal static bool IsBeforeBatchDelete(in LwwValue<byte[]> change, in LwwValue<byte[]> delete) =>
        change.Timestamp < delete.Timestamp && (change.OriginClusterId ?? "") == (delete.OriginClusterId ?? "");

    /// <summary>
    /// The oldest open delete that a <paramref name="change"/> which ends now came before, if the same is true of all that
    /// the row holds. Another shard's delete says nothing about a batch of this one.
    /// </summary>
    private HybridLogicalClock? OpenDeleteAbove(string key, in LwwValue<byte[]> change, bool isOtherShards)
    {
        HybridLogicalClock? oldest = null;
        foreach (var (batch, prepared) in _pendingTx ?? [])
        {
            if (prepared.TryGetValue(key, out var delete) && delete.IsTombstone && IsBeforeBatchDelete(change, delete)
                && (isOtherShards || !IsPrepareOfOtherShards(batch, key)) && !(oldest <= delete.Timestamp))
                oldest = delete.Timestamp;
        }

        return oldest is { } stamp && Cache.TryPeekRow(key, out var row, out _) && !row.IsTombstone
            && row.Timestamp >= stamp && !HoldsOnlyWhatIsBelow(key, stamp) ? null : oldest;
    }

    private bool HoldsOnlyWhatIsBelow(string key, HybridLogicalClock delete) =>
        _rowsBelowOpenDeletes?.TryGetValue(key, out var below) == true && below <= delete;

    /// <summary>Call once the change is in the row, with what <see cref="OpenDeleteAbove"/> said before.</summary>
    private void NoteRowBelowOpenDelete(string key, HybridLogicalClock? delete)
    {
        if (delete is { } above)
            (_rowsBelowOpenDeletes ??= new(StringComparer.Ordinal))[key] = above;
    }

    /// <summary>
    /// Whether <paramref name="delete"/>, which has been stored or refused by its stamp, is in the row already: the row holds
    /// it, or a later change named it.
    /// </summary>
    private bool HasBatchDelete(string key, HybridLogicalClock delete) =>
        Cache.TryPeekRow(key, out var row, out _) && row.IsTombstone ? row.Timestamp == delete : NotedDeleteUnder(key) == delete;

    /// <summary>
    /// A batch ends that deletes <paramref name="key"/>, and its <paramref name="delete"/> has been stored by its stamp.
    /// Removes with it what came before it: the changes that are still open, and a row that has a newer stamp only
    /// because such a change ended first.
    /// </summary>
    private void DeleteWhatCameBefore(string key, LwwValue<byte[]> delete, bool isOtherShards)
    {
        CancelChanges(key, onlyOfOtherShards: isOtherShards, change => IsBeforeBatchDelete(change, delete));
        if (!HoldsOnlyWhatIsBelow(key, delete.Timestamp) || !Cache.TryPeekRow(key, out var row, out _) || row.IsTombstone || row.Timestamp < delete.Timestamp)
            return;

        var raised = delete with { Timestamp = TreeShardConsolidationGrain.JustAbove(row.Timestamp) };
        StoreEntry(key, raised);
        AdvanceProjectionClock(raised.Timestamp);
        PublishVersionAdvance(raised.Timestamp);
        // The prepare has the older stamp. An opening that reads a later change, which names this one, has to find it.
        if (_replayBarrierSatisfied)
            (_rowsToTell ??= []).Add(RowLeftByCommit(key, raised, ResolveMergeMode(), delete: null) with { KnowsDeletes = false, DeleteScope = ScopeOfDelete(key, raised.Timestamp) });
    }

    /// <summary>
    /// A <paramref name="batch"/> ends that changes keys, and a delete that was prepared after it is in the row or under it
    /// already, while the deleting batch is still open here. An opening meets that when its snapshot has the delete, or a later
    /// change named it.
    /// </summary>
    private void CancelChangesBelowLandedDeletes(Guid batch)
    {
        if (_pendingTx is not { Count: > 1 } || _pendingTxDeltas?.TryGetValue(batch, out var changes) != true || !_pendingTx.TryGetValue(batch, out var prepared))
            return;
        foreach (var key in changes!.Keys)
        {
            if (prepared.TryGetValue(key, out var change)
                && _pendingTx.Any(other => other.Value.TryGetValue(key, out var delete) && delete.IsTombstone
                    && IsBeforeBatchDelete(change, delete) && HasBatchDelete(key, delete.Timestamp)
                    && (IsPrepareOfOtherShards(batch, key) || !IsPrepareOfOtherShards(other.Key, key))))
                CancelChange(batch, key);
        }
    }

    /// <summary>Whether a batch's change of <paramref name="key"/> is not to be shown, because a delete that was prepared after it is decided too.</summary>
    private bool IsDeletedByDecidedBatch(string key, in LwwValue<byte[]> change, TxDecisionView view)
    {
        foreach (var (batch, prepared) in _pendingTx ?? [])
        {
            if (prepared.TryGetValue(key, out var delete) && delete.IsTombstone && IsBeforeBatchDelete(change, delete) && view.Resolve(batch) == TxStatus.Committed)
                return true;
        }

        return false;
    }

    /// <summary>The notes a snapshot takes along. Call in the turn that copies the rows.</summary>
    private Dictionary<string, HybridLogicalClock>? CaptureRowsBelowOpenDeletes()
    {
        foreach (var key in _rowsBelowOpenDeletes?.Keys ?? Enumerable.Empty<string>())
        {
            if (!IsDeletedByOpenBatch(key) || !DeclaresKey(key))
                _rowsBelowOpenDeletes!.Remove(key);
        }

        return _rowsBelowOpenDeletes is { Count: > 0 } notes ? new(notes) : null;
    }
}
