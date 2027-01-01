using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A batch deletes a counter, set or map of a tree that is replicated. The leaf stages the change that takes away what the key shows (<see cref="CrdtRemoval"/>), in the turn that reads the row, and
/// from then on it is a change like any other: in the log, in a division, a move or a resize, in an opening, and in the other clusters (issue #7192).
/// </summary>
/// <remarks>
/// Not a delete that a caller of v10.6.0 stages, and not one that another shard or cluster passes on: that has been staged as a delete there.
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>The kind whose removal the leaf stages for the ambient batch's deletes, or <see langword="null"/> if they stay deletes.</summary>
    private CrdtShape? TakesDeletesAsChanges()
    {
        if (!LatticeDeletesAsChangesContext.IsAsked || !LatticePreparedContext.Current || !string.IsNullOrEmpty(LatticeOriginContext.Current) || LatticeHlcOverrideContext.Current is not null
            || !ReplicatesToOthers || !IsPreparedRouteToThisShard() || DeclaredMergeMode() is not { } kind)
            return null;
        return ResolveCrdtShapeRegistry().TryGet(LogicalTreeId(state.State.TreeId ?? string.Empty), kind) is { RemoveAll: not null, SerializeDelta: not null } shape ? shape : null;
    }

    private bool IsDeleteTakenAsChange(string key) =>
        LatticeAtomicBatchContext.Deletes(key) && !StaysDelete(key) && TakesDeletesAsChanges() is not null;

    /// <summary>Another shard staged it as a delete, or this leaf did, before the tree was replicated or for a coordinator that did not ask.</summary>
    private bool StaysDelete(string key) =>
        LatticeOriginalPrepareStampContext.TryGetStamp(key, out _) || _pendingTx?.GetValueOrDefault(LatticeTransactionContext.Current)?.TryGetValue(key, out var staged) == true && staged.IsTombstone;

    /// <summary>
    /// Call before the ambient batch's deletes are staged as changes. What is decided has to be in the row by then, as a reader sees it already: the removal takes away what the row holds.
    /// </summary>
    private async Task ApplyDecidedBatchesBeforeRemovalsAsync(IEnumerable<string> keys)
    {
        foreach (var key in keys)
        {
            if (!LatticeAtomicBatchContext.Deletes(key))
                continue;
            await ApplyDecidedBatchesAsync(key, endExclusive: null);
            // What the leaf before has still to hand on after a division is seen too, and cannot be taken away without it. One that is staged once more has its change (issue #7131).
            if (_pendingTxDeltas?.GetValueOrDefault(LatticeTransactionContext.Current)?.ContainsKey(key) != true
                && await ConfirmedElsewhereAsync(key, endExclusive: null) is { } missing && BringsValue(key, missing.GetValueOrDefault(key)))
                throw MissingBeforeDeciding(missing);
        }
    }

    /// <summary>
    /// Puts the changes in the place of the deletes among <paramref name="entries"/>, for the ambient batch until the returned scope ends. Nothing may be awaited between this and the append of the
    /// prepares. A batch that is staged once more gets the change it had. <see langword="null"/> if there is nothing to replace.
    /// </summary>
    private IDisposable? TakeDeletesAsChanges(ref List<KeyValuePair<string, byte[]>> entries)
    {
        if (LatticeAtomicBatchContext.CurrentDeleteSet is not { Count: > 0 } deletes || TakesDeletesAsChanges() is not { } shape)
            return null;
        List<KeyValuePair<string, byte[]>>? staged = null;
        Dictionary<string, TakenAsChange> changes = new(StringComparer.Ordinal);
        for (var i = 0; i < entries.Count; i++)
        {
            var key = entries[i].Key;
            if (!deletes.Contains(key) || StaysDelete(key))
                continue;
            var change = RemovalOf(key, shape);
            changes[key] = change;
            (staged ??= [.. entries])[i] = new(key, change.Value);
        }

        if (staged is null)
            return null;
        entries = staged;
        return TakenAsChange.InPlaceOfDeletes(changes);
    }

    private TakenAsChange RemovalOf(string key, CrdtShape shape)
    {
        var batch = LatticeTransactionContext.Current;
        if (_pendingTxDeltas?.GetValueOrDefault(batch)?.TryGetValue(key, out var had) == true && _pendingTx?.GetValueOrDefault(batch)?.TryGetValue(key, out var staged) == true && staged.Value is not null)
            return new(staged.Value, had.Delta, had.Mode);
        var isShown = Cache.TryGetRow(key, out var row) && !row.IsTombstone && !row.IsExpired(DateTimeOffset.UtcNow.Ticks) && row.Value is { Length: > 0 };
        var held = isShown ? shape.DeserializeState(StripStateForFold(row.Value!)) : shape.CreateEmpty();
        var removal = shape.RemoveAll!(held, CrdtRemoval.Reserved + LocalOrigin);
        shape.MergeDelta(held, removal);
        return new(shape.SerializeState(held), shape.SerializeDelta!(removal), shape.Mode);
    }
}
