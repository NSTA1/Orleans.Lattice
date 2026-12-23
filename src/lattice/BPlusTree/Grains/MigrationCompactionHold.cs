namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Keeps tombstone compaction off the shard a split or fold moves slots to, until the source
/// has finished sending (#6974). The source's last drain sends every row once more after the
/// map has changed. Those rows can be the only copy, so it must; but a key deleted on the new
/// owner in the meantime then depends on its tombstone still being there.
/// </summary>
internal static class MigrationCompactionHold
{
    /// <summary>
    /// Takes the hold. Idempotent, and there is nothing to release: compaction drops it once
    /// <paramref name="source"/> no longer names <paramref name="target"/> as its target. A
    /// compaction grain hosted by an older build does not know the call and compacts as it
    /// always did; any other failure is the caller's to retry.
    /// </summary>
    internal static async Task TakeAsync(
        IGrainFactory grainFactory, string treeId, string physicalTreeId, int source, int target)
    {
        await TakeAtAsync(treeId);

        // A resized tree's copy can have a compaction grain of its own.
        if (!string.Equals(treeId, physicalTreeId, StringComparison.Ordinal))
            await TakeAtAsync(physicalTreeId);

        async Task TakeAtAsync(string compactedTreeId)
        {
            try
            {
                await grainFactory.GetGrain<ITombstoneCompactionGrain>(compactedTreeId)
                    .HoldReceivingShardAsync(physicalTreeId, target, source);
            }
            catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
            {
            }
        }
    }
}
