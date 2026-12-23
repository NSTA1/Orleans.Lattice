namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// Finds, in a scan over every shard, the rows that a shard holds for keys it does not own
/// (issue #6991). An atomic batch of an older build left such rows, and nothing removes them until
/// their shard takes part in a merge.
/// <para>
/// A row cannot be dropped just because its shard does not own it by the map the scan started
/// with: a merge may have given the key to that shard since, and the key would then be yielded
/// later and out of order. So the filter asks about the owner instead. The merge reaches a key only
/// after every cursor has passed it. If the owner's page does not have the key, and the owner still
/// kept the key's slot when it filled that page, then the key is not in the tree.
/// </para>
/// <para>
/// The owner kept the slot if the shard map, read after the page, still names it. That one read
/// answers for every later page whose <see cref="IScanPage.KeptSlotsVersion"/> is the same, so a
/// scan over many such rows reads the map once while no shard gives slots away. Where a page has
/// no version the row stays, as before.
/// </para>
/// </summary>
/// <param name="routedMap">The shard map the live shard cursors were opened under.</param>
/// <param name="liveShards">The physical shard index each live cursor reads, by cursor index.</param>
/// <param name="ownerState">
/// The key a live cursor is at, if any, and the version of the page that it is in.
/// </param>
/// <param name="movedSlots">Slots whose owner has reported that it left rows out.</param>
/// <param name="reconciledSlots">Slots the scan has read again from their newer owner.</param>
/// <param name="readMap">Reads the shard map. The read must begin after the call.</param>
internal sealed class StrayRowFilter(
    ShardMap routedMap,
    IReadOnlyList<int> liveShards,
    Func<int, (string? Key, long? KeptSlotsVersion)> ownerState,
    HashSet<int> movedSlots,
    HashSet<int> reconciledSlots,
    Func<Task<ShardMap?>> readMap)
{
    private Dictionary<int, int>? _cursorByShard;
    private long?[]? _confirmedVersions;
    private ShardMap? _confirmedMap;

    /// <summary>
    /// Whether the row for <paramref name="key"/> at the top of the merge, from the cursor at
    /// <paramref name="cursorIndex"/>, is on a shard that does not own the key while the owner has
    /// no such key.
    /// </summary>
    public ValueTask<bool> IsStrayAsync(string key, int cursorIndex)
    {
        // A cursor beyond the live ones reads rows taken from their newer owner.
        if (cursorIndex >= liveShards.Count) return new(false);
        var slot = ShardMap.GetVirtualSlot(key, routedMap.VirtualShardCount);
        var owner = routedMap.Slots[slot];
        if (liveShards[cursorIndex] == owner || movedSlots.Contains(slot) || reconciledSlots.Contains(slot)) return new(false);

        if (!CursorByShard().TryGetValue(owner, out var ownerCursor)) return new(false);
        var (ownerKey, version) = ownerState(ownerCursor);
        if (version is null || string.Equals(ownerKey, key, StringComparison.Ordinal)) return new(false);
        return _confirmedVersions is not null && _confirmedVersions[ownerCursor] == version
            ? new(IsStillOwner(slot, owner))
            : new(ReadMapAsync(slot, owner));
    }

    private async Task<bool> ReadMapAsync(int slot, int owner)
    {
        var versions = new long?[liveShards.Count];
        for (var i = 0; i < versions.Length; i++) versions[i] = ownerState(i).KeptSlotsVersion;
        _confirmedMap = await readMap().ConfigureAwait(true) ?? routedMap;
        _confirmedVersions = versions;
        return IsStillOwner(slot, owner);
    }

    private bool IsStillOwner(int slot, int owner) =>
        _confirmedMap!.VirtualShardCount == routedMap.VirtualShardCount && _confirmedMap.Slots[slot] == owner;

    private Dictionary<int, int> CursorByShard()
    {
        if (_cursorByShard is { } built) return built;
        var byShard = new Dictionary<int, int>(liveShards.Count);
        for (var i = 0; i < liveShards.Count; i++) byShard[liveShards[i]] = i;
        return _cursorByShard = byShard;
    }
}
