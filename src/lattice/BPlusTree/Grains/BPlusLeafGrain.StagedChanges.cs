using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// CRDT changes that a batch stages in a tree that declares no merge mode (issue #7094). The change says itself what kind
/// of value it is for, so its commit adds it to what the key holds then, as in a tree that declares the kind.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// The kind the ambient change of <paramref name="key"/> says it is for, if the tree does not declare one. A kind
    /// this silo cannot add is left out: the commit would fail, and the change is then the plain value it brings along.
    /// </summary>
    private LatticeMergeMode? StagedAs(string key) =>
        (LatticeStagedKindContext.Current?.TryGetValue(key, out var kind) == true || IsSaidInClock(out kind)) && kind != LatticeMergeMode.LwwRegister
            && !IsCrdtTree && state.State.TreeId is { Length: > 0 } treeId
            && ResolveCrdtShapeRegistry().TryGet(LogicalTreeId(treeId), kind) is not null
            ? kind : null;

    /// <summary>The kind the commit of the ambient change adds it by.</summary>
    private LatticeMergeMode KindOfStagedChange(string key) =>
        IsCrdtTree ? ResolveMergeMode() : StagedAs(key) ?? LatticeMergeMode.LwwRegister;

    /// <summary>
    /// Whether the row holds something the change cannot be added to. A tree that declares no kind takes a plain value,
    /// or one of another kind, for the same key, also between the staging and the commit. The batch's value and the row
    /// are then plain values to each other, and the newer one stays.
    /// </summary>
    private bool IsOverAnotherValue(string key, LatticeMergeMode kind)
    {
        if (IsCrdtTree || !Cache.TryPeekRow(key, out var row, out var deferred) || row.IsTombstone)
            return false;
        if (Cache.GetMergeMode(key) is { } held && held != LatticeMergeMode.LwwRegister)
            return held != kind;
        return !deferred && row.Value is { Length: > 0 }
            && !IsStateOf(ResolveCrdtShapeRegistry().TryGet(LogicalTreeId(state.State.TreeId!), kind), row.Value);
    }
}
