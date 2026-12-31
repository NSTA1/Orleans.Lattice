using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// In a replicated tree that holds counters, sets or maps, a leaf stages the change that takes away what a key shows, in the place of a batch's delete (issue #7192). The coordinator learns it before
/// it can decide, and goes on as if the caller had staged that change: the batch's end can reach a leaf that never had the prepare, and must not delete the key there.
/// </summary>
internal sealed partial class AtomicWriteGrain
{
    private readonly record struct StagedEntries(List<KeyValuePair<string, byte[]>> Entries, List<byte[]?>? Deltas, List<bool>? Deletes, Dictionary<string, LatticeMergeMode>? Kinds)
    {
        internal void PutBack(AtomicWriteState state) => (state.Entries, state.EntryDeltas, state.EntryDeletes, state.ChangeKinds) = (Entries, Deltas, Deletes, Kinds);
    }

    /// <summary>Only a part of a cross-tree write, which is stored with it. Not a step of an <see cref="AtomicActionGrain"/>: its undo writes the old value back, and a removal goes on hiding all that this value holds.</summary>
    private bool TakesDeletesAsChanges => state.State.ExternalAuthorityKey is { Length: > 0 };

    /// <summary>
    /// Asks the leaves what they have made of the batch's deletes, and records it in memory. The caller persists it with the stamps. A delete that stayed one has reported its stamp, and is not asked for.
    /// Returns what was there before, or <see langword="null"/> if nothing has changed.
    /// </summary>
    private async Task<StagedEntries?> AdoptChangesForDeletesAsync()
    {
        var saga = state.State;
        if (!TakesDeletesAsChanges || saga.EntryDeletes is not { } deletes || saga.BoundPhysicalTreeId is not { Length: > 0 } physicalTreeId || saga.TransactionId == Guid.Empty)
            return null;
        Dictionary<string, int> asked = new(StringComparer.Ordinal);
        for (var i = 0; i < saga.Entries.Count && i < deletes.Count; i++)
        {
            if (deletes[i] && saga.OriginalPrepareStamps?.ContainsKey(saga.Entries[i].Key) != true)
                asked[saga.Entries[i].Key] = i;
        }

        if (asked.Count == 0)
            return null;
        // Read anew: a slot can have moved since the staging. The worker that answers keeps its old map until a call that goes through it is refused, and this question does not go through it.
        var map = (await grainFactory.GetGrain<ILattice>(saga.TreeId).GetRoutingAsync(forceRefresh: true).ConfigureAwait(true)).Map;
        var answers = await Task.WhenAll(asked.Keys.GroupBy(map.Resolve).Select(shard =>
            TakenAsChange.AskAllAsync(grainFactory, saga.TransactionId, shard, key => ShardRoot(physicalTreeId, shard.Key).GetLeafIdForKeyAsync(key)))).ConfigureAwait(true);
        if (Array.TrueForAll(answers, static changes => changes.Count == 0))
            return null;
        StagedEntries before = new(saga.Entries, saga.EntryDeltas, saga.EntryDeletes, saga.ChangeKinds);
        List<KeyValuePair<string, byte[]>> entries = [.. saga.Entries];
        List<bool> left = [.. deletes];
        List<byte[]?> deltas = [.. Enumerable.Range(0, entries.Count).Select(i => saga.EntryDeltas is { } had && i < had.Count ? had[i] : null)];
        Dictionary<string, LatticeMergeMode> kinds = new(saga.ChangeKinds ?? [], StringComparer.Ordinal);
        foreach (var (key, change) in answers.SelectMany(static changes => changes))
        {
            var i = asked[key];
            (entries[i], deltas[i], left[i]) = (new(key, change.Value), change.Delta, false);
            kinds[key] = change.Kind;
        }

        (saga.Entries, saga.EntryDeltas, saga.EntryDeletes, saga.ChangeKinds) = (entries, deltas, left.Contains(true) ? left : null, kinds);
        return before;
    }
}
