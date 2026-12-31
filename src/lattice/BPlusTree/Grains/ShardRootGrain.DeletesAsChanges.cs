namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A leaf may have staged a change in the place of a batch's delete (<see cref="TakenAsChange"/>, issue #7192). While a shard moves or a tree is resized, the other side gets that very change: its own
/// leaf holds less than this one, and would take less away.
/// </summary>
internal sealed partial class ShardRootGrain
{
    /// <summary>What the leaves have staged for the ambient batch's deletes among <paramref name="keys"/>. A delete that stayed one is left out.</summary>
    private async Task<Dictionary<string, TakenAsChange>> TakenAsChangesAsync(IEnumerable<string> keys) =>
        LatticeDeletesAsChangesContext.IsAsked && keys.Where(LatticeAtomicBatchContext.Deletes).ToList() is { Count: > 0 } deleted
            ? await TakenAsChange.AskAllAsync(grainFactory, LatticeTransactionContext.Current, deleted, async key => RootIsLeafTyped ? state.State.RootNodeId!.Value : await TraverseToLeafAsync(key))
            : [];

    /// <summary>Passes the delete that has just been staged here on to the shard that the key moves to, if any, as what the leaf has made of it.</summary>
    private async Task ForwardStagedDeleteAsync(string key)
    {
        if (TryResolveSplitShadowTarget(key) is null || await TakenAsChangesAsync([key]) is not { Count: > 0 } changes)
        {
            await ForwardLocalDeleteToShadowIfNeededAsync(key);
            return;
        }

        using (TakenAsChange.InPlaceOfDeletes(changes))
            await ForwardLocalWriteToShadowIfNeededAsync(key, changes[key].Value);
    }

    /// <summary>What the leaves have staged for the deletes among <paramref name="entries"/>, for the copy that a resize makes. <see langword="null"/> if there is no copy or no such change.</summary>
    private async Task<Dictionary<string, TakenAsChange>?> MirroredChangesForDeletesAsync(List<KeyValuePair<string, byte[]>> entries)
    {
        if (!HasShadowTarget() || !LatticeDeletesAsChangesContext.IsAsked || LatticeAtomicBatchContext.CurrentDeleteSet is not { Count: > 0 })
            return null;
        return await TakenAsChangesAsync(entries.Select(static entry => entry.Key)) is { Count: > 0 } changes ? changes : null;
    }
}
