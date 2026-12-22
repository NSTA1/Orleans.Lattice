namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// The sealed virtual slots a range delete met on a migration's source, and how many live rows
/// it tombstoned in each (#6963). A leaf reports every slot sealed on it; a shard root passes
/// on only those of a migration that has frozen it and not yet completed, whose new owner may
/// lack the tombstones until the shard map changes.
/// </summary>
/// <remarks>
/// Not counted in the result's own <c>Deleted</c>: the slot's owner counts the same keys. Sent
/// in a new field, so an older build neither sets it nor misses it.
/// </remarks>
[GenerateSerializer]
[Alias(TypeAliases.SealedSlotDeletes)]
[Immutable]
internal sealed record SealedSlotDeletes
{
    /// <summary>The virtual shard count the slots were computed under.</summary>
    [Id(0)] public int VirtualShardCount { get; init; }

    /// <summary>The slots, ascending. A slot whose rows were tombstones already is listed too.</summary>
    [Id(1)] public int[] Slots { get; init; } = [];

    /// <summary>The live rows tombstoned in each of <see cref="Slots"/>, by position.</summary>
    [Id(2)] public int[] Deleted { get; init; } = [];

    /// <summary>The live rows tombstoned in every slot together.</summary>
    public int TotalDeleted
    {
        get
        {
            var total = 0;
            foreach (var deleted in Deleted)
            {
                total += deleted;
            }

            return total;
        }
    }

    /// <summary>The report of <paramref name="bySlot"/>, or <see langword="null"/> when it is empty.</summary>
    public static SealedSlotDeletes? From(int virtualShardCount, SortedDictionary<int, int>? bySlot) =>
        bySlot is { Count: > 0 }
            ? new SealedSlotDeletes { VirtualShardCount = virtualShardCount, Slots = [.. bySlot.Keys], Deleted = [.. bySlot.Values] }
            : null;
}
