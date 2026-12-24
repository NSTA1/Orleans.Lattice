using Microsoft.Extensions.Logging;
using Orleans.Runtime;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Issue #7040: rows a leaf holds at or above its own upper bound.
/// <para>
/// A division moves them away, but a leaf interrupted in its next division can open from a
/// snapshot that is older than both. The rows are then live here again, whatever their new owner
/// has done to them since. A read by key never finds them, but a scan returns them and so hides
/// the owner's own keys that sort before them, and a copy of the tree brings them back.
/// </para>
/// <para>
/// An unfinished bulk append leaves such rows here on purpose until it has handed them over, and
/// only the shard root knows of it. So the leaf asks it, and only when it holds such a row. A
/// row stored here because the chain named no next leaf is the only copy of a write, and stays.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>The leaf that owns the keys from this leaf's upper bound on, if the chain names one.</summary>
    private GrainId? NextOwner
    {
        get
        {
            // While a division is open the bound is the one from before it, and so is its next leaf.
            var next = HasInterruptedSplit && state.State.SplitKey != state.State.HighKeyExclusive
                ? state.State.OldNextSibling
                : state.State.NextSibling;
            return next == context.GrainId ? null : next;
        }
    }

    private bool HoldsRowsAboveRange =>
        state.State.HighKeyExclusive is { } high
        && NextOwner is not null
        && Cache.HasKeyAtOrAboveWithoutHydrating(high);

    /// <summary>
    /// Drops the rows at or above the upper bound. The caller holds <c>_splitGate</c>, so the
    /// bound cannot change meanwhile. Never throws: a leaf that cannot ask keeps the rows.
    /// </summary>
    /// <returns>Whether the leaf holds no such row now.</returns>
    private async Task<bool> DropRowsAboveRangeAsync()
    {
        if (!HoldsRowsAboveRange)
            return true;
        if (state.State.TreeId is null)
            return false;

        try
        {
            if ((await DivisionShardRoot().GetSamplingStatusAsync()).HasPendingBulkOperation)
                return false;
        }
        catch (Exception ex)
        {
            LogRowsAboveRange(LogLevel.Debug, ex, "keeps rows above its range: its shard root did not say whether a bulk append still owes them to another leaf");
            return false;
        }

        List<string> above = [];
        foreach (var (key, _) in Cache.EnumerateRange(state.State.HighKeyExclusive!, null))
            above.Add(key);
        foreach (var key in above)
            RemoveEntry(key);
        BumpLocalRevision();
        LogRowsAboveRange(LogLevel.Information, null, "dropped rows above its range that an earlier division had moved away");
        return true;
    }

    /// <summary>As <see cref="DropRowsAboveRangeAsync"/>, unless something else holds the gate.</summary>
    private async Task TryDropRowsAboveRangeAsync()
    {
        if (!HoldsRowsAboveRange || !_splitGate.Wait(0))
            return;

        try
        {
            await DropRowsAboveRangeAsync();
        }
        finally
        {
            _splitGate.Release();
        }
    }

    private void LogRowsAboveRange(LogLevel level, Exception? ex, string what) =>
        ResolveLogger()?.Log(level, ex, "Leaf {LeafId} of tree {TreeId} " + what + " (issue #7040). Its upper bound is '{High}'.",
            context.GrainId, state.State.TreeId, state.State.HighKeyExclusive);
}