using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A tree that declares <see cref="LatticeMergeMode.LwwRegister"/> holds whole values, and a batch that changes a counter, set or map in it is refused
/// (issue #7192). But a batch may have been open when the tree was enabled for replication. Its change then counts as the whole value it brings, by the
/// stamp of its prepare, so that all clusters hold the same, also one on v10.6.0 (issue #7131).
/// <para>
/// The answer is given once, when the batch ends. The shard writes it into the end (<see cref="WalRecord.TakesWholeValues"/>), and the leaf logs the row it
/// leaves. An opening goes by those two. A change that ended without them was added to the row, and is so again: the tree declared nothing then.
/// </para>
/// </summary>
/// <remarks>While a silo has not read the settings, a leaf on it adds the change.</remarks>
internal sealed partial class BPlusLeafGrain
{
    private bool HoldsWholeValuesOnly => DeclaredMergeMode() == LatticeMergeMode.LwwRegister;

    /// <summary>Whether the open <paramref name="batch"/> adds a change to the row when it ends. A read between its decision and its end goes by that.</summary>
    private bool WillAddChange(Guid batch, string key) => HasChange(batch, key) && !HoldsWholeValuesOnly;

    /// <summary>The batches with changes here whose end says so, as read from the log. It is applied next.</summary>
    private HashSet<Guid>? _endsOfWholeValues;

    private void NoteEndOfWholeValues(in LatticeMutation end)
    {
        if (end is { Kind: MutationKind.TxCommit, TakesWholeValues: true } && _pendingTxDeltas?.ContainsKey(end.TransactionId) == true)
            (_endsOfWholeValues ??= []).Add(end.TransactionId);
    }

    /// <summary>The registry has the decision, and the leaf ends the batch before the log's end of it says anything: what the tree declares now counts.</summary>
    private void NoteEndAheadOfTheLog(Guid batch)
    {
        if (HoldsWholeValuesOnly && _pendingTxDeltas?.ContainsKey(batch) == true)
            (_endsOfWholeValues ??= []).Add(batch);
    }

    /// <summary>
    /// Whether the row is newer than the whole value of a change that this leaf was only told of. The batch leaves such a row alone, whether or not its end has come,
    /// so no read waits for it. The marker of a change has no stamp of its own.
    /// </summary>
    private bool IsRowOverWholeValueOf(Guid batch, string key, HybridLogicalClock rowStamp) =>
        HoldsWholeValuesOnly && _preparesOpenElsewhere?.TryGetValue((batch, key), out var told) == true && !told.Deletes && rowStamp >= told.At;

    /// <summary>
    /// Drops the <paramref name="changes"/> of the <paramref name="batch"/> that ends now, if they count as whole values, which leaves those. Returns their
    /// keys. Of an end that is read from the log it is known already.
    /// </summary>
    private List<string>? TakeChangesAsWholeValues(Guid batch, Dictionary<string, (byte[] Delta, LatticeMergeMode Mode)>? changes)
    {
        var isSaid = _endsOfWholeValues?.Remove(batch) == true;
        var isRead = !_replayBarrierSatisfied || _replayTerminalStamping || LatticeApplyOffsetContext.Current is not null;
        if (changes is not { Count: > 0 } || !(isSaid || (!isRead && HoldsWholeValuesOnly)))
            return null;
        List<string> keys = [.. changes.Keys];
        changes.Clear();
        return keys;
    }

    /// <summary>Has the rows logged under the <paramref name="batch"/>'s name, also those it did not replace: an opening does not add the change then.</summary>
    private void TellChangesTakenAsWholeValues(Guid batch, List<string>? keys)
    {
        foreach (var key in keys ?? [])
        {
            if (DeclaresKey(key) && Cache.TryGetRow(key, out var row))
                (_rowsToTell ??= []).Add(RowLeftByCommit(key, row, Cache.GetMergeMode(key) ?? LatticeMergeMode.LwwRegister, delete: null) with { TransactionId = batch, IsBackstop = true });
        }
    }
}
