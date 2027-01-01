using Microsoft.Extensions.DependencyInjection;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A tree that is declared for replication holds one kind of value, and every write has to be of that kind: another cluster
/// reads what comes by the declared kind alone. This is the rule for batches of <see cref="LatticeCrossTreeTxGrain"/> and
/// for the tree writes of an <see cref="AtomicActionGrain"/> (issue #7192), and the message for every write that breaks it.
/// </summary>
internal static class SingleShapeRule
{
    /// <summary>
    /// Refuses a batch that puts a plain value into a tree declared with a CRDT kind, or a change of another kind than the
    /// declared one into any declared tree. A delete is refused only where another cluster could not follow it: a replicated tree of a kind that only grows. A change
    /// that does not say its kind, as from a caller on v10.6.0, is allowed as well and is taken as v10.6.0 takes it.
    /// </summary>
    /// <exception cref="LatticeReplicationModeMismatchException">The batch breaks the rule.</exception>
    internal static void ThrowIfBroken(IServiceProvider services, List<LatticeTreeBatch> batches)
    {
        foreach (var batch in batches)
        {
            // BuildParticipants refuses these with a message of its own.
            if (string.IsNullOrEmpty(batch.TreeId) || batch.Entries is null || DeclaredMode(services, batch.TreeId) is not { } declared)
                continue;

            for (var i = 0; i < batch.Entries.Count; i++)
            {
                var key = batch.Entries[i].Key;
                if (key is null)
                    continue;
                if (batch.EntryDeletes is { } deletes && i < deletes.Count && deletes[i])
                {
                    ThrowIfDeleteIsRefused(services, batch.TreeId, declared, key);
                    continue;
                }

                if (batch.EntryDeltas is not { } deltas || i >= deltas.Count || deltas[i] is null)
                    ThrowIfPlainValueIsRefused(batch.TreeId, declared, key);
                else if (batch.ChangeKinds?.TryGetValue(key, out var kind) == true && kind != declared)
                    throw Change(batch.TreeId, declared, kind, key);
            }
        }
    }

    /// <summary>The same for the tree writes of a plan, which hold plain values and deletes. The undoing of a step is not asked.</summary>
    /// <exception cref="LatticeReplicationModeMismatchException">The plan breaks the rule.</exception>
    internal static void ThrowIfBroken(IServiceProvider services, AtomicActionPlan plan)
    {
        foreach (var step in plan.Steps)
        {
            if (step.Kind != AtomicActionStepKind.TreeWrite || DeclaredMode(services, step.TreeId) is not { } declared)
                continue;

            foreach (var entry in step.Entries ?? [])
            {
                if (entry.Delete)
                    ThrowIfDeleteIsRefused(services, step.TreeId, declared, entry.Key);
                else
                    ThrowIfPlainValueIsRefused(step.TreeId, declared, entry.Key);
            }
        }
    }

    /// <summary>The fault of a plain write to a tree that is declared as <paramref name="declared"/>, a CRDT kind.</summary>
    internal static LatticeReplicationModeMismatchException PlainWrite(string treeId, LatticeMergeMode declared, string? key = null) => new(
        $"Tree '{treeId}' is declared for replication as '{declared}', a typed CRDT mode. A "
        + "replicated tree is single-shape: every value must be authored through the matching "
        + $"CRDT accessor (for example ILattice.{CrdtAccessorHint(declared)}). "
        + (key is null
            ? "Plain last-writer-wins "
                + "writes (SetAsync, SetManyAsync, SetManyAtomicAsync, SetIfVersionAsync, GetOrSetAsync, "
                + "DeleteAsync, DeleteRangeAsync, BulkLoadAsync) are rejected because they would ship bytes "
                + "the receiver cannot decode under the declared shape. Use the CRDT accessor, "
            : $"The atomic write holds a plain value for key '{key}' and was refused before anything was written. "
                + (HasStageMethods(declared)
                    ? "Use the CRDT accessor (its Stage* methods where the change belongs in an atomic batch), "
                    : "Use the CRDT accessor, outside the batch: a batch can only delete in such a tree, "))
        + "or declare the tree as LwwRegister if it holds plain values. See "
        + "docs/lattice.replication/replication-modes.md.",
        treeId, declared, LatticeMergeMode.LwwRegister);

    /// <summary>The fault of a batch's delete in a replicated tree of a kind that only grows.</summary>
    internal static LatticeReplicationModeMismatchException Delete(string treeId, LatticeMergeMode declared, string key) => new(
        $"Tree '{treeId}' is declared for replication as '{declared}', a kind that only grows: no cluster can take anything away from such a value, so the clusters would keep different "
        + $"values for key '{key}' after a delete. The atomic write was refused before anything was written. To make the key go away in all clusters, write one more change with a short "
        + $"time to live through ILattice.{CrdtAccessorHint(declared)}: the whole key expires with it. See docs/lattice.replication/replication-modes.md.",
        treeId, declared, LatticeMergeMode.LwwRegister);

    /// <summary>Whether nothing can be taken away from a value of this kind (<see cref="CrdtRemoval"/>).</summary>
    internal static bool OnlyGrows(LatticeMergeMode mode) =>
        mode is LatticeMergeMode.GCounter or LatticeMergeMode.GSet or LatticeMergeMode.MaxRegister or LatticeMergeMode.MinRegister or LatticeMergeMode.VersionVector;

    /// <summary>The fault of a CRDT change of kind <paramref name="attempted"/> in a tree that is declared as another.</summary>
    internal static LatticeReplicationModeMismatchException Change(string treeId, LatticeMergeMode declared, LatticeMergeMode attempted, string? key = null) => new(
        $"Tree '{treeId}' is declared for replication as '{declared}', but this write uses '{attempted}'"
        + (key is null ? ". A " : $" for key '{key}', and the atomic write was refused before anything was written. A ")
        + "replicated tree is single-shape: every value must be authored under the declared mode. "
        + (declared == LatticeMergeMode.LwwRegister
            ? $"This tree replicates plain last-writer-wins values; author them with {(key is null ? "SetAsync" : "a plain Set")} instead of a CRDT accessor. "
            : $"Author values with the matching accessor (ILattice.{CrdtAccessorHint(declared)}). ")
        + "See docs/lattice.replication/replication-modes.md.",
        treeId, declared, attempted);

    private static bool HasStageMethods(LatticeMergeMode mode) =>
        mode is not (LatticeMergeMode.RwSet or LatticeMergeMode.OrMap or LatticeMergeMode.MaxRegister or LatticeMergeMode.MinRegister);

    // As in LatticeGrain: what another cluster wrote comes in under its name and is of the declared kind already.
    private static LatticeMergeMode? DeclaredMode(IServiceProvider services, string treeId) =>
        LatticeOriginContext.Current is not null ? null : services.GetService<ILatticeMergeModeResolver>()?.Resolve(treeId);

    private static void ThrowIfDeleteIsRefused(IServiceProvider services, string treeId, LatticeMergeMode declared, string key)
    {
        if (OnlyGrows(declared) && services.GetService<ILatticeOriginClusterIdResolver>()?.Resolve(treeId) is { Length: > 0 })
            throw Delete(treeId, declared, key);
    }

    private static void ThrowIfPlainValueIsRefused(string treeId, LatticeMergeMode declared, string key)
    {
        if (declared != LatticeMergeMode.LwwRegister)
            throw PlainWrite(treeId, declared, key);
    }

    /// <summary>
    /// Maps a typed CRDT <see cref="LatticeMergeMode"/> to the
    /// <see cref="ILattice"/> accessor that authors it, for use in the
    /// single-shape guard's diagnostic messages.
    /// </summary>
    private static string CrdtAccessorHint(LatticeMergeMode mode) => mode switch
    {
        LatticeMergeMode.OrSet => "OrSet(key)",
        LatticeMergeMode.PnCounter => "PnCounter(key)",
        LatticeMergeMode.OrFlag => "OrFlag(key)",
        LatticeMergeMode.RwFlag => "RwFlag(key)",
        LatticeMergeMode.RwSet => "RwSet(key)",
        LatticeMergeMode.VersionVector => "VersionVector(key)",
        LatticeMergeMode.MvRegister => "MvRegister<T>(key)",
        LatticeMergeMode.OrMap => "OrMap<TKey, TValue>(key)",
        LatticeMergeMode.Sequence => "Sequence<T>(key)",
        LatticeMergeMode.GSet => "GSet(key)",
        LatticeMergeMode.GCounter => "GCounter(key)",
        LatticeMergeMode.MaxRegister => "MaxRegister<T>(key, orderKeySelector)",
        LatticeMergeMode.MinRegister => "MinRegister<T>(key, orderKeySelector)",
        _ => "the matching CRDT accessor",
    };
}
