using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// How a range delete completes over slots a migration has frozen on their source and not yet
/// handed over (#6963): it waits for the shard map to give them to their new owner, which the
/// next pass then walks.
/// </summary>
internal sealed partial class LatticeGrain
{
    /// <summary>One shard's walk: what it deleted, the frozen slots its pages met, and the newer counters deleted after them (#7033).</summary>
    private readonly record struct ShardRangeDeleteWalk(int Deleted, List<SealedSlotDeletes>? Frozen, int NewerDeleted);

    /// <summary>Every shard's walks of one pass together.</summary>
    private readonly record struct RangeDeleteWalks(int Deleted, List<FrozenSlotReport>? Frozen, int NewerDeleted);

    /// <summary>The frozen slots <paramref name="Shard"/> reported for one page.</summary>
    private readonly record struct FrozenSlotReport(int Shard, SealedSlotDeletes Slots);

    private static void AddFrozen(int shard, List<SealedSlotDeletes>? pages, ref List<FrozenSlotReport>? frozen)
    {
        if (pages is null)
        {
            return;
        }

        frozen ??= [];
        foreach (var page in pages)
        {
            frozen.Add(new FrozenSlotReport(shard, page));
        }
    }

    /// <summary>
    /// The live rows deleted in frozen slots that <paramref name="routing"/> still gave to the
    /// shard that reported them. Another owner was walked in the same pass and counted its own.
    /// </summary>
    private static int FrozenDeletes(RoutingInfo routing, List<FrozenSlotReport>? frozen)
    {
        var total = 0;
        foreach (var report in frozen ?? [])
        {
            for (var i = 0; i < report.Slots.Slots.Length; i++)
            {
                if (IsOwner(routing, report, i))
                {
                    total += report.Slots.Deleted[i];
                }
            }
        }

        return total;
    }

    /// <summary>
    /// Waits until the map gives every frozen slot in <paramref name="frozen"/> to another shard
    /// than the one that reported it, and returns the routing that does. The source may have
    /// taken the delete after its last drain before the flip, so until the new owner has been
    /// walked it may hold the keys live; and walking it helps only once that drain has certainly
    /// reached it, which the flip shows. Fails when the delete's budget runs out.
    /// </summary>
    private async Task<RoutingInfo> AwaitFrozenSlotsMovedAsync(
        RoutingInfo routing, RoutingInfo current, List<FrozenSlotReport>? frozen, long firstWalksEnded, CancellationToken cancellationToken)
    {
        for (var retry = 1; frozen is not null && AnyStillOwned(routing, current, frozen); retry++)
        {
            ThrowIfRangeDeleteCannotSettle(firstWalksEnded);
            await PaceStaleRoutingReadRetryAsync(retry, cancellationToken);
            current = await ConfirmRoutingAsync(routing, cancellationToken);
        }

        return current;
    }

    private static bool AnyStillOwned(RoutingInfo routing, RoutingInfo current, List<FrozenSlotReport> frozen)
    {
        // A cutover to another physical tree ends the migration; every shard is walked again.
        if (!string.Equals(routing.PhysicalTreeId, current.PhysicalTreeId, StringComparison.Ordinal))
        {
            return false;
        }

        foreach (var report in frozen)
        {
            for (var i = 0; i < report.Slots.Slots.Length; i++)
            {
                if (IsOwner(current, report, i))
                {
                    return true;
                }
            }
        }

        return false;
    }

    private static bool IsOwner(RoutingInfo routing, FrozenSlotReport report, int index)
    {
        var owners = routing.Map.Slots;
        return owners.Length == report.Slots.VirtualShardCount && owners[report.Slots.Slots[index]] == report.Shard;
    }
}
