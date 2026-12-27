namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Finds the leaves that own the keys of a batch before the batch is given to them (issue #7177). Each leaf used to hand it to
/// its neighbour, one call inside the other, and 64 leaves away that ended: the leaf that had begun it could not open any more.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// The leaves this opening has passed on its way to an owner, by where they begin. The next batch goes on from there, so an
    /// opening with many batches walks the chain once.
    /// </summary>
    private SortedList<string, GrainId>? _leavesPassed;

    /// <summary>
    /// Whom the prepares in <paramref name="byNeighbour"/> go to, and the neighbour they stood under. Asks one leaf after the
    /// other where it begins and what comes after it. A leaf answers that from its row, also while it is opening itself.
    /// </summary>
    private async Task<List<(GrainId Owner, GrainId Neighbour, List<PendingMutationSnapshot> Prepares)>> FindOwnersAsync(
        Dictionary<GrainId, List<PendingMutationSnapshot>> byNeighbour)
    {
        var passed = _replayBarrierArmed && !_replayBarrierSatisfied
            ? _leavesPassed ??= new(StringComparer.Ordinal)
            : new SortedList<string, GrainId>(StringComparer.Ordinal);
        var owners = new List<(GrainId, GrainId, List<PendingMutationSnapshot>)>();
        foreach (var (neighbour, prepares) in byNeighbour)
        {
            prepares.Sort(static (a, b) => string.CompareOrdinal(a.Key, b.Key));
            List<PendingMutationSnapshot>? theirs = null;
            var range = default(LeafKeyRange);
            foreach (var prepare in prepares)
            {
                if (theirs is null || !SplitBoundary.Owns(prepare.Key, range.LowKeyInclusive, range.HighKeyExclusive))
                {
                    (var owner, range) = await FindOwnerAsync(neighbour, prepare.Key, passed);
                    owners.Add((owner, neighbour, theirs = []));
                }

                theirs.Add(prepare);
            }
        }

        return owners;
    }

    private async Task<(GrainId Owner, LeafKeyRange Range)> FindOwnerAsync(GrainId neighbour, string key, SortedList<string, GrainId> passed)
    {
        var leaf = neighbour;
        string? known = null;
        for (var i = passed.Count - 1; i >= 0 && known is null; i--)
        {
            if (string.CompareOrdinal(passed.Keys[i], key) <= 0)
                (known, leaf) = (passed.Keys[i], passed.Values[i]);
        }

        HashSet<GrainId>? once = null, twice = null;
        while (true)
        {
            var asked = grainFactory.GetGrain<IBPlusLeafGrain>(leaf);
            var link = await asked.GetKeyRangeAndNextSiblingAsync();
            NoteReplayBarrierProgress();
            var (low, high) = (link.KeyRange.LowKeyInclusive, link.KeyRange.HighKeyExclusive);
            if (known is not null && low != known)
            {
                // Its neighbour has taken it over since.
                passed.Remove(known);
                (known, leaf) = (null, neighbour);
                continue;
            }

            known = null;
            if (low is not null)
                passed[low] = leaf;
            if (SplitBoundary.Owns(key, low, high))
                return (leaf, link.KeyRange);

            var next = low is not null && string.CompareOrdinal(key, low) < 0 ? await asked.GetPrevSiblingAsync() : link.NextSibling;
            // The end of the chain. That leaf decides, as it does for a write.
            if (next is null)
                return (leaf, link.KeyRange);
            // Once back is right: a leaf can take over an empty neighbour meanwhile.
            if (next == context.GrainId || (!(once ??= []).Add(leaf) && !(twice ??= []).Add(leaf)))
            {
                throw new InvalidOperationException(
                    $"The leaf chain names no owner for a key of an atomic batch: the way from leaf {context.GrainId} has come back to leaf {next} (issue #7177). The batch stays here.");
            }

            leaf = next.Value;
        }
    }
}
