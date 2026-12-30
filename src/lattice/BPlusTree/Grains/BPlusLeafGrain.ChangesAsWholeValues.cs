using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A tree that declares <see cref="LatticeMergeMode.LwwRegister"/> holds whole values, and a batch that changes a counter, set or map in it is refused
/// (issue #7192). But a batch may have been open when the tree was enabled for replication. Its change then counts as the whole value it brings, by the
/// stamp of its prepare, so that all clusters hold the same, also one on v10.6.0 (issue #7131).
/// <para>
/// The leaf decides that once, when the batch ends, and logs the row it leaves. An opening goes by that record. A change that ended without one was
/// added to the row, and is so again: the tree declared nothing then.
/// </para>
/// </summary>
/// <remarks>
/// If the silo stops after the end was logged and before the leaf has applied it, or has not read the settings yet, the change is added.
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    private bool HoldsWholeValuesOnly => DeclaredMergeMode() == LatticeMergeMode.LwwRegister;

    /// <summary>Whether the open <paramref name="batch"/> adds a change to the row when it ends. A read between its decision and its end goes by that.</summary>
    private bool WillAddChange(Guid batch, string key) => HasChange(batch, key) && !HoldsWholeValuesOnly;

    /// <summary>Drops the <paramref name="changes"/> of a batch that ends now, which leaves their whole values. Returns their keys.</summary>
    private List<string>? TakeChangesAsWholeValues(Dictionary<string, (byte[] Delta, LatticeMergeMode Mode)>? changes)
    {
        if (changes is not { Count: > 0 } || !_replayBarrierSatisfied || _replayTerminalStamping || LatticeApplyOffsetContext.Current is not null || !HoldsWholeValuesOnly)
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
