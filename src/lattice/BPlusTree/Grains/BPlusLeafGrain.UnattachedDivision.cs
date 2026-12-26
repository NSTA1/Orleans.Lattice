using Microsoft.Extensions.Logging;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Issue #7095: a leaf that a bulk append has made does not divide before it is attached to the tree. The append can
/// have broken off, and then the parent would lead to the leaf's new half although no leaf of the chain does: scans
/// would miss what clients write there. No client writes to such a leaf, so only a snapshot can divide it.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>Whether this activation knows that the tree leads to the leaf. A leaf is attached once and stays so.</summary>
    private bool _knownInTree;

    private bool _reportedUnattached;

    /// <summary>
    /// Whether the leaf may not be in the tree yet. A leaf gets its parent when it is attached, so only one without a
    /// parent asks its shard root, which answers without a turn. Besides an unattached leaf that is one of a tree from
    /// before 4.0.0, or one whose shard root stopped before it stored the parent; the tree leads to both. On any other
    /// answer, or none, the leaf stays whole, and its next snapshot asks again.
    /// </summary>
    private async Task<bool> MayBeUnattachedAsync()
    {
        if (_knownInTree || state.State is not { LowKeyInclusive: { } low, ParentId: null, TreeId: not null })
            return false;

        try
        {
            _knownInTree = await DivisionShardRoot().GetDescentVerdictAsync(context.GrainId, low) == DescentVerdict.Reachable;
        }
        catch (Exception ex)
        {
            ResolveLogger()?.LogDebug(ex, "Leaf {LeafId} could not ask its shard root whether it is in the tree (issue #7095).", context.GrainId);
        }

        if (!_knownInTree && !_reportedUnattached)
        {
            _reportedUnattached = true;
            ResolveLogger()?.LogWarning(
                "Leaf {LeafId} of tree {TreeId} is over its limit and does not divide, because the tree does not lead to it yet. A bulk append that has not ended makes such a leaf. If the append failed, repeat it with the same operation id (issue #7095).",
                context.GrainId, state.State.TreeId);
        }

        return !_knownInTree;
    }
}
