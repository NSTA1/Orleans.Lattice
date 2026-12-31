using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>What a leaf has staged in the place of a batch's delete (issue #7192): the value after it, the change, and its kind.</summary>
internal readonly record struct TakenAsChange(byte[] Value, byte[] Delta, LatticeMergeMode Kind)
{
    /// <summary>
    /// What <paramref name="leaf"/> has staged for the batch's deletes of <paramref name="keys"/>, with <see langword="null"/> for those that are deletes: the leaf is of v10.6.0, or the tree is not
    /// replicated. A key that the batch has not staged on this leaf is left out. A leaf of v10.6.0 answers this too.
    /// </summary>
    internal static async Task<Dictionary<string, TakenAsChange?>> AskAsync(IBPlusLeafGrain leaf, Guid batch, IReadOnlyCollection<string> keys)
    {
        int[] slots = [.. keys.Select(static key => ShardMap.GetVirtualSlot(key, LatticeConstants.DefaultVirtualShardCount)).Distinct().Order()];
        var asked = keys.ToHashSet(StringComparer.Ordinal);
        Dictionary<string, TakenAsChange?> staged = new(StringComparer.Ordinal);
        foreach (var prepare in await leaf.GetPendingMutationsForSlotsAsync(slots, LatticeConstants.DefaultVirtualShardCount))
        {
            if (prepare.TransactionId == batch && asked.Contains(prepare.Key))
                staged[prepare.Key] = prepare is { Delta: { } delta, Value: { } value, IsTombstone: false } && prepare.Mode != LatticeMergeMode.LwwRegister ? new TakenAsChange(value, delta, prepare.Mode) : null;
        }

        return staged;
    }

    /// <summary>
    /// The same for keys of one shard, two calls for each leaf that holds some of them. <paramref name="findLeaf"/> names the leaf of a key.
    /// </summary>
    /// <exception cref="StaleShardRoutingException">A leaf has no prepare of the batch for its key. A division can have moved the key since. The caller stages the batch once more.</exception>
    internal static async Task<Dictionary<string, TakenAsChange>> AskAllAsync(IGrainFactory grains, Guid batch, IEnumerable<string> keys, Func<string, Task<GrainId?>> findLeaf)
    {
        Dictionary<string, TakenAsChange> changes = new(StringComparer.Ordinal);
        var left = keys.ToList();
        while (left.Count > 0)
        {
            var staged = await findLeaf(left[0]) is { } leaf ? await AskAsync(grains.GetGrain<IBPlusLeafGrain>(leaf), batch, left) : [];
            if (!staged.ContainsKey(left[0]))
                throw new StaleShardRoutingException(-1, -1, -1);
            foreach (var (key, change) in staged)
            {
                if (change is { } taken)
                    changes[key] = taken;
            }

            left.RemoveAll(staged.ContainsKey);
        }

        return changes;
    }

    /// <summary>Lets the ambient batch name <paramref name="changes"/> instead of its deletes of those keys, until the returned scope ends.</summary>
    internal static IDisposable InPlaceOfDeletes(IReadOnlyDictionary<string, TakenAsChange> changes)
    {
        var deltas = new Dictionary<string, byte[]>(LatticeAtomicBatchContext.CurrentDeltaMap ?? new Dictionary<string, byte[]>(), StringComparer.Ordinal);
        var kinds = new Dictionary<string, LatticeMergeMode>(LatticeStagedKindContext.Current ?? [], StringComparer.Ordinal);
        HashSet<string> deletes = new(LatticeAtomicBatchContext.CurrentDeleteSet ?? new HashSet<string>(), StringComparer.Ordinal);
        foreach (var (key, change) in changes)
        {
            deltas[key] = change.Delta;
            kinds[key] = change.Kind;
            deletes.Remove(key);
        }

        return new Scope(LatticeAtomicBatchContext.With(LatticeAtomicBatchContext.Current, LatticeAtomicBatchContext.CurrentIndexMap, deltas, deletes.Count > 0 ? deletes : null), LatticeStagedKindContext.With(kinds));
    }

    private sealed class Scope(IDisposable batch, IDisposable kinds) : IDisposable
    {
        public void Dispose()
        {
            kinds.Dispose();
            batch.Dispose();
        }
    }
}
