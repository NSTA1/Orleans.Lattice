using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Which source shard a tree merge takes each key from, while the source may split and fold
/// its shards (issue #6993).
/// </summary>
/// <remarks>
/// <para>
/// The merge reads leaves directly, so it also sees rows their shard no longer owns: a split
/// leaves the rows it moved on the shard that gave them up. Once a delete's tombstone has been
/// compacted, such a row is the only one left for its key. So a row is copied only when the
/// saved map gives its key to the shard it was read from.
/// </para>
/// <para>
/// <b>The saved map can go out of date.</b> A leaf that is rebuilt from its log after its slots
/// have moved, for lack of a snapshot, replays it by the current map and drops their records, so
/// its rows for them can be missing or old. A shard seals its leaves before the map changes, and a leaf says which slots
/// it has sealed. A leaf that has sealed none of the slots it is read for is therefore still
/// right about them, and one that has is right only if the map has not changed yet.
/// </para>
/// <para>
/// <b>After a change</b> the merge goes on with the current owners of what it has not swept yet.
/// A new owner has every row of a slot, tombstones included, before the map names it. Shards
/// already swept are not read again, so a source that keeps splitting does not hold a merge up.
/// </para>
/// </remarks>
internal sealed partial class TreeMergeGrain
{
    /// <summary>The physical tree the source's id resolves to, and the map its shards are addressed by.</summary>
    private readonly record struct SourceRouting(string PhysicalTreeId, ShardMap Map);

    private string PhysicalSourceTreeId(TreeRegistryEntry? entry) =>
        entry?.PhysicalTreeId is { Length: > 0 } physical ? physical : state.State.SourceTreeId!;

    /// <summary>
    /// The source's current routing, or <see langword="null"/> when its row has gone, which
    /// leaves nothing to compare with.
    /// </summary>
    private async Task<SourceRouting?> ReadSourceRoutingAsync()
    {
        var sourceTreeId = state.State.SourceTreeId!;
        var registry = grainFactory.GetLatticeRegistry();
        return await registry.GetEntryAsync(sourceTreeId) is { } entry
            ? new SourceRouting(
                PhysicalSourceTreeId(entry),
                await RegistryEntryShardMap.ResolveAsync(registry, optionsResolver, sourceTreeId, entry))
            : null;
    }

    private bool ReadsTree(in SourceRouting routing) =>
        string.Equals(routing.PhysicalTreeId, state.State.SourcePhysicalTreeId, StringComparison.Ordinal);

    /// <summary>
    /// The source's current routing when it differs in any way from the saved one. By version,
    /// because slots can move away and back between two reads.
    /// </summary>
    private async Task<SourceRouting?> ReadChangedSourceRoutingAsync() =>
        await ReadSourceRoutingAsync() is { } now
        && !(ReadsTree(now) && now.Map.Version == state.State.SourceShardMap!.Version)
            ? now
            : null;

    /// <summary>
    /// The source's current routing when a slot that the saved map gives to
    /// <paramref name="shardIndex"/> is no longer there. A shard that has been folded away has no
    /// leaves left to say so.
    /// </summary>
    private async Task<SourceRouting?> ReadMovedSourceRoutingAsync(int shardIndex) =>
        state.State.SourceShardMap is { } saved
        && await ReadSourceRoutingAsync() is { } now
        && !(ReadsTree(now) && KeepsSlots(saved, now.Map, shardIndex))
            ? now
            : null;

    private static bool KeepsSlots(ShardMap saved, ShardMap now, int shardIndex)
    {
        if (saved.VirtualShardCount != now.VirtualShardCount) return false;

        for (var slot = 0; slot < saved.Slots.Length; slot++)
        {
            if (saved.Slots[slot] == shardIndex && now.Slots[slot] != shardIndex) return false;
        }

        return true;
    }

    /// <summary>Whether the leaf has sealed a slot that it is being read for.</summary>
    private static bool HasGivenUpSlots(StateDelta delta, ShardMap sourceMap, int shardIndex)
    {
        if (delta.MovedAwaySlots is not { } sealedSlots || delta.MovedAwayVsc != sourceMap.VirtualShardCount) return false;

        foreach (var slot in sealedSlots)
        {
            if (sourceMap.Slots[slot] == shardIndex) return true;
        }

        return false;
    }

    /// <summary>
    /// Goes on with the shards that now own the slots of every shard this merge has not swept yet.
    /// </summary>
    private Task FollowSourceRoutingAsync(SourceRouting now) =>
        StartSourceGenerationAsync(
            OwnersOfUnsweptSlots(
                state.State.SourceShardMap!, now.Map, state.State.SourcePhysicalShards.AsSpan(state.State.NextShardIndex)),
            now);

    /// <summary>The shards <paramref name="now"/> gives the slots to that <paramref name="saved"/> gave to <paramref name="unswept"/>.</summary>
    internal static IReadOnlyList<int> OwnersOfUnsweptSlots(ShardMap saved, ShardMap now, ReadOnlySpan<int> unswept)
    {
        if (saved.VirtualShardCount != now.VirtualShardCount) return now.GetPhysicalShardIndices();

        var remaining = new HashSet<int>(unswept.Length);
        foreach (var shard in unswept) remaining.Add(shard);

        var owners = new SortedSet<int>();
        for (var slot = 0; slot < saved.Slots.Length; slot++)
        {
            if (remaining.Contains(saved.Slots[slot])) owners.Add(now.Slots[slot]);
        }

        return [.. owners];
    }

    /// <summary>
    /// Saves <paramref name="shards"/> as the shards to sweep next, in place of any not swept
    /// yet, together with the routing they come from.
    /// </summary>
    private async Task StartSourceGenerationAsync(IReadOnlyList<int> shards, SourceRouting routing)
    {
        var prevShards = state.State.SourcePhysicalShards;
        var prevGenerationStart = state.State.SourceGenerationStart;
        var prevRetries = state.State.ShardRetries;
        var prevCursor = state.State.DrainCursorKey;
        var prevPhysicalTreeId = state.State.SourcePhysicalTreeId;
        var prevMap = state.State.SourceShardMap;
        var swept = Math.Min(state.State.NextShardIndex, prevShards.Length);

        state.State.SourcePhysicalShards = [.. prevShards.AsSpan(0, swept), .. shards];
        state.State.SourceGenerationStart = swept;
        state.State.ShardRetries = 0;
        state.State.DrainCursorKey = null;
        state.State.SourcePhysicalTreeId = routing.PhysicalTreeId;
        state.State.SourceShardMap = routing.Map;
        try
        {
            await state.WriteStateAsync();
        }
        catch
        {
            state.State.SourcePhysicalShards = prevShards;
            state.State.SourceGenerationStart = prevGenerationStart;
            state.State.ShardRetries = prevRetries;
            state.State.DrainCursorKey = prevCursor;
            state.State.SourcePhysicalTreeId = prevPhysicalTreeId;
            state.State.SourceShardMap = prevMap;
            throw;
        }

        logger.LogInformation(
            "Merge of tree {SourceTreeId} into {TargetTreeId} goes on with {ShardCount} source shard(s) of {PhysicalTreeId}: the source's shards changed while it ran.",
            state.State.SourceTreeId, TargetTreeId, shards.Count, routing.PhysicalTreeId);
    }
}
