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
    /// <remarks>
    /// A batch that a silo of v10.6.0 has stored says no kind, and can be carried out long after it was staged, also when its caller was told that it failed. As a plain value it
    /// would take away what has been confirmed since (issue #7131). So its change is added if the row is of a kind that reads it as what the batch's value already has in it.
    /// </remarks>
    private LatticeMergeMode? StagedAs(string key, byte[]? value)
    {
        if (IsCrdtTree || state.State.TreeId is not { Length: > 0 } treeId)
            return null;
        var shapes = ResolveCrdtShapeRegistry();
        if (LatticeStagedKindContext.Current?.TryGetValue(key, out var said) == true || IsSaidInClock(out said))
            return said != LatticeMergeMode.LwwRegister && shapes.TryGet(LogicalTreeId(treeId), said) is not null ? said : null;
        return LatticeAtomicBatchContext.CurrentDeltaMap?.TryGetValue(key, out var change) == true
            && Cache.GetMergeMode(key) is { } held and not LatticeMergeMode.LwwRegister
            && shapes.TryGet(LogicalTreeId(treeId), held) is { } shape && IsChangeIn(shape, change, value) ? held : null;
    }

    /// <summary>Whether <paramref name="change"/> is one of this very kind, and <paramref name="value"/> has it in it.</summary>
    private bool IsChangeIn(CrdtShape shape, byte[] change, byte[]? value)
    {
        if (shape.SerializeDelta is not { } write || !IsStateOf(shape, value))
            return false;
        try
        {
            var (bytes, held) = (StripDeltaForFold(change), StripStateForFold(value!));
            var (delta, with) = (shape.DeserializeDelta(bytes), shape.DeserializeState(held));
            var before = shape.SerializeState(with);
            shape.MergeDelta(with, delta);
            return write(delta).AsSpan().SequenceEqual(bytes) && shape.SerializeState(with).AsSpan().SequenceEqual(before);
        }
        catch (Exception)
        {
            return false;
        }
    }

    /// <summary>The kind the commit of a change adds it by. <paramref name="stagedAs"/> is what its record says.</summary>
    private LatticeMergeMode KindOfStagedChange(LatticeMergeMode? stagedAs) =>
        IsCrdtTree ? ResolveMergeMode() : stagedAs ?? LatticeMergeMode.LwwRegister;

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
