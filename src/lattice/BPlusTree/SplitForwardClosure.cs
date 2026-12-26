namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// The shards a saga's terminals go to, and where each of them passes the slots of the saga's
/// keys (issue #6991).
/// </summary>
/// <param name="Shards">The seed and every shard a split or a merge of it leads to, ascending.</param>
/// <param name="SlotTargets">
/// By shard, the receiver of each of the saga's slots that shard is moving or has moved.
/// <see langword="null"/> when the slots were not asked about, or when some shard did not say,
/// as one of an older build does not.
/// </param>
internal sealed record SplitForwardClosure(
    List<int> Shards,
    IReadOnlyDictionary<int, IReadOnlyDictionary<int, int>>? SlotTargets)
{
    /// <summary>
    /// The shards that are about to own a key of <paramref name="slot"/>, in the order the slot
    /// reaches them, starting at its current <paramref name="owner"/>. Empty when the owner keeps it.
    /// </summary>
    /// <param name="owner">The slot's owner by the shard map.</param>
    /// <param name="slot">The virtual slot.</param>
    public IEnumerable<int> ReceiversOf(int owner, int slot)
    {
        if (SlotTargets is null)
            yield break;

        // Two shards can each name the other while a merge returns a slot to the shard that
        // gave it away, so the walk ends where it began and never takes more steps than shards.
        var shard = owner;
        for (var step = 0; step < SlotTargets.Count; step++)
        {
            if (!SlotTargets.TryGetValue(shard, out var targets)
                || !targets.TryGetValue(slot, out var next)
                || next == owner)
            {
                yield break;
            }

            yield return next;
            shard = next;
        }
    }
}
