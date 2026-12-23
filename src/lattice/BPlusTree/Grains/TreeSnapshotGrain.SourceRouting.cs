using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Keeps a standalone snapshot on one shard map from start to end (issue #6995).
/// </summary>
/// <remarks>
/// <para>
/// The copy reads, mirrors and locks only the shards its map names, and the destination
/// routes by that map. A split or fold that changes the map meanwhile sends later writes to
/// a shard the copy does not see, or sees under a number the destination does not look at.
/// </para>
/// <para>
/// <b>Before anything is mirrored, locked or copied</b> the snapshot waits until no running
/// migration can still change the map (<see cref="SettleSourceRoutingAsync"/>). It has saved
/// that it is running by then, and a migration asks for that once its own record is open, so
/// one of two that start together always sees the other.
/// </para>
/// <para>
/// <b>Only shards the map routes to are asked.</b> A fold that has changed the map keeps its
/// donor's record open until no snapshot runs any more, so waiting for that record would never
/// end. The donor owns no slot by then, so the map does not name it.
/// </para>
/// <para>
/// <b>At the end</b> the map is compared with the one copied by. Only a silo of an earlier
/// version, whose migrations do not ask, can have changed it; the snapshot then fails rather
/// than report a copy that lacks writes.
/// </para>
/// <para>
/// A snapshot driven by a resize does none of this: the resize refuses to start while a
/// migration runs, and holds new ones back.
/// </para>
/// </remarks>
internal sealed partial class TreeSnapshotGrain
{
    /// <summary>
    /// How long a snapshot waits for migrations that were running when it started. A split
    /// drains 64 leaves every two seconds by default, so this is some 115,000 leaves of one shard.
    /// </summary>
    internal static readonly TimeSpan MaxMigrationWait = TimeSpan.FromHours(1);

    /// <summary>How often one step reads the map again because it moved while the shards were asked.</summary>
    private const int MaxRoutingReadsPerStep = 4;

    private string RoutingTreeId =>
        string.IsNullOrEmpty(state.State.LogicalTreeId) ? SourceTreeId : state.State.LogicalTreeId;

    private async Task<ShardMap> ReadSourceMapAsync() =>
        EffectiveSourceMap((await grainFactory.GetLatticeRegistry().GetEntryAsync(RoutingTreeId))?.ShardMap);

    private ShardMap EffectiveSourceMap(ShardMap? map) =>
        map ?? ShardMap.GetOrCreateDefaultShared(LatticeConstants.DefaultVirtualShardCount, state.State.ShardCount);

    /// <summary>By version too, because slots can move away and back between two reads.</summary>
    private static bool IsSameRouting(ShardMap a, ShardMap b) =>
        ReferenceEquals(a, b) || (a.Version == b.Version && a.Slots.AsSpan().SequenceEqual(b.Slots));

    /// <summary>
    /// Waits, one step per call, until no running migration can still change the source's map,
    /// then takes over the map as it is. Does nothing once the snapshot has left its first phase,
    /// or for a snapshot driven by a resize.
    /// </summary>
    /// <returns><see langword="false"/> while the snapshot must wait, or when it has just failed.</returns>
    private async Task<bool> SettleSourceRoutingAsync()
    {
        if (!state.State.ReleasesShadowForwardOnCompletion
            || state.State.Phase is not (SnapshotPhase.Lock or SnapshotPhase.ShadowBegin)
            || _shadowBeginWork is not null)
        {
            return true;
        }

        var map = await ReadSourceMapAsync();
        for (var read = 0; read < MaxRoutingReadsPerStep; read++)
        {
            var migrating = await ShardMigrationResizeInterlock.FindMigratingShardAsync(
                grainFactory, SourcePhysicalTreeId, map.GetPhysicalShardIndices());

            // Read after the records: a migration whose record was already closed has
            // changed the map by now, and one that opens a record later sees this snapshot.
            var current = await ReadSourceMapAsync();
            if (!IsSameRouting(map, current))
            {
                map = current;
                continue;
            }

            if (migrating is { } shardIndex)
            {
                await WaitForMigrationAsync(shardIndex);
                return false;
            }

            await AdoptSourceMapAsync(map);
            return true;
        }

        return false;
    }

    private async Task WaitForMigrationAsync(int shardIndex)
    {
        var now = DateTime.UtcNow.Ticks;
        if (state.State.MigrationWaitStartedTicks is not { } started)
        {
            Logger.LogInformation(
                "Snapshot of tree {TreeId} waits for the split or consolidation of shard {ShardIndex} to finish.",
                SourceTreeId, shardIndex);
            state.State.MigrationWaitStartedTicks = now;
            try
            {
                await WriteSnapshotStateAsync();
            }
            catch
            {
                state.State.MigrationWaitStartedTicks = null;
                throw;
            }
        }
        else if (now - started > MaxMigrationWait.Ticks)
        {
            await FailSnapshotAsync(
                $"Snapshot of tree '{SourceTreeId}' to '{state.State.DestinationTreeId}' gave up after waiting " +
                $"{MaxMigrationWait.TotalMinutes:0} minutes for the split or consolidation of shard {shardIndex} to finish. " +
                "Nothing was copied. Delete and purge the destination tree, and take the snapshot again once it has finished.");
            return;
        }

        ShardMigrationResizeInterlock.EnsureMigrationDriven(grainFactory, RoutingTreeId, shardIndex);
    }

    /// <summary>
    /// Makes <paramref name="map"/> the map this snapshot copies by and the destination routes
    /// by. The destination was registered with the map of the start and holds nothing yet, but
    /// a router may have read it, so each slot that moved is fenced on its old owner before the
    /// new map is published, as when an empty tree is resharded (issue #4066).
    /// </summary>
    private async Task AdoptSourceMapAsync(ShardMap map)
    {
        var saved = EffectiveSourceMap(state.State.SourceShardMap);
        if (IsSameRouting(saved, map)) return;

        if (saved.VirtualShardCount != map.VirtualShardCount)
            throw new InvalidOperationException(
                $"The virtual shard count of tree '{SourceTreeId}' changed from {saved.VirtualShardCount} to {map.VirtualShardCount} while its snapshot was starting.");

        var destinationTreeId = state.State.DestinationTreeId!;
        var fences = TreeReshardGrain.CollectMovedSlotFences(saved, map, map.VirtualShardCount);
        if (fences.Length > 0)
        {
            await BoundedFanOut.RunAsync(fences.Length, BoundedFanOut.DefaultWidth, i =>
                grainFactory.GetGrain<IShardRootGrain>($"{destinationTreeId}/{fences[i].OldOwner}")
                    .FenceMovedSlotsAsync(fences[i].Slots, fences[i].NewOwners, map.VirtualShardCount));
            await grainFactory.GetLatticeRegistry().SetShardMapAsync(
                destinationTreeId, new ShardMap { Slots = (int[])map.Slots.Clone() });
        }

        var prevMap = state.State.SourceShardMap;
        var prevIndices = state.State.ShardIndices;
        state.State.SourceShardMap = map;
        state.State.ShardIndices = RoutedShardIndices.Resolve(state.State.ShardCount, map);
        try
        {
            await WriteSnapshotStateAsync();
        }
        catch
        {
            state.State.SourceShardMap = prevMap;
            state.State.ShardIndices = prevIndices;
            throw;
        }
    }

    /// <summary>
    /// Whether this snapshot can compare maps: it is standalone, and its start recorded the
    /// source's routing, which a version before the shard list was saved did not.
    /// </summary>
    private bool ComparesSourceRouting =>
        state.State.ReleasesShadowForwardOnCompletion && state.State.ShardIndices is not null;

    /// <summary>
    /// Fails an online snapshot whose source map changed under it. Call it after the mirroring
    /// has stopped: an unchanged map then proves that every write acknowledged before that was
    /// mirrored, whereas a map read first could still change before the mirroring stops.
    /// </summary>
    private async Task<bool> FailIfSourceMapChangedAsync()
    {
        if (!ComparesSourceRouting
            || IsSameRouting(EffectiveSourceMap(state.State.SourceShardMap), await ReadSourceMapAsync()))
        {
            return false;
        }

        await FailSnapshotAsync(SourceMapChangedReason);
        return true;
    }

    /// <summary>
    /// Fails an offline snapshot when <paramref name="shardIndex"/> gave up slots before it was
    /// locked. Call it before the shard is unlocked: a locked shard cannot give any up, and what
    /// it gives up afterwards has been copied. Other shards' slots say nothing about this one.
    /// </summary>
    private async Task<bool> FailIfShardGaveUpSlotsAsync(int shardIndex)
    {
        if (!ComparesSourceRouting) return false;

        var saved = EffectiveSourceMap(state.State.SourceShardMap).Slots;
        var current = (await ReadSourceMapAsync()).Slots;
        var changed = saved.Length != current.Length;
        for (var slot = 0; !changed && slot < saved.Length; slot++)
        {
            changed = saved[slot] == shardIndex && current[slot] != shardIndex;
        }

        if (!changed) return false;

        await FailSnapshotAsync(SourceMapChangedReason);
        return true;
    }

    private string SourceMapChangedReason =>
        $"The shard map of tree '{SourceTreeId}' changed while its snapshot to '{state.State.DestinationTreeId}' ran, so the copy may lack writes. " +
        "A silo on an earlier version split or consolidated a shard. " +
        "Delete and purge the destination tree, and take the snapshot again once every silo is upgraded or no split, consolidation or reshard is running.";
}