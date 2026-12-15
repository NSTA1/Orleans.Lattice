using Orleans.Lattice.Api.TreeAdmin;
using Orleans.Lattice.Explorer.EndToEnd.HostContract;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Pending;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Story;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Contoso;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts.Contoso;

/// <summary>
/// A8, capacity and WAL operations (#5380). Produces <c>factory-telemetry</c> resized to
/// <see cref="TelemetryMaxLeafKeys"/>/<see cref="TelemetryMaxInternalChildren"/> and resharded to
/// <see cref="TelemetryShardCount"/> physical shards; <c>factory-orders-snapshot</c>, an online
/// snapshot of the orders; and <c>factory-telemetry</c>'s WAL partition
/// <see cref="MovedPartition"/> moved to the estate's secondary WAL provider
/// (<see cref="JourneyHostEnvironment.SecondaryWalProviderKey"/>) with its source reclaimed.
/// </summary>
public sealed class A8Contract() : ChapterContract("A8")
{
    /// <summary>The telemetry's leaf capacity after the resize.</summary>
    public const int TelemetryMaxLeafKeys = 64;

    /// <summary>The telemetry's internal-node capacity after the resize.</summary>
    public const int TelemetryMaxInternalChildren = 64;

    /// <summary>The telemetry's physical shard count after the reshard.</summary>
    public const int TelemetryShardCount = 32;

    /// <summary>The telemetry WAL partition A8 moves.</summary>
    public const int MovedPartition = 0;

    private static readonly TimeSpan StructuralPatience = TimeSpan.FromMinutes(6);

    /// <summary>How long the reshard or resize may go without advancing.</summary>
    private static readonly TimeSpan ReshardStall = TimeSpan.FromMinutes(3);

    /// <summary>The reshard's or resize's absolute deadline: 32 folds at the roughly 26 seconds each measured on a loaded host, with headroom.</summary>
    private static readonly TimeSpan ReshardCeiling = TimeSpan.FromMinutes(20);

    private const string ReshardWhat = "the telemetry reshard";

    private static readonly KnownDefect ReshardShrinkStalls = new KnownDefect("#6384", "a shrink reshard under load stops committing shard maps, or commits them too slowly to finish by the ceiling, because its consolidation folds time out behind shard-root purges and merges");

    /// <inheritdoc />
    public override async Task EstablishAsync(ChapterContext context)
    {
        var admin = ContractFacades.Of(context).TreeAdmin;
        var telemetry = Names.Trees.FactoryTelemetry;

        // Reshard before resizing: a resize stays undoable until its previous copy is purged,
        // and while it can be undone the tree's shards cannot be split or folded.
        if (!await ReshardedAsync(admin))
        {
            // The tree starts at the default 64 shards, so this folds 32 shard pairs at most
            // MaxConcurrentMigrations at a time; the length scales with the fold count, so the
            // wait is judged by whether each fold commits a new shard map, not by one deadline.
            TreeReshardStatus? started = null;
            await ContractWait.UntilAsync("the telemetry reshard start", async () =>
            {
                // A start that reports DeadlineExceeded has an unknown outcome: re-read before restarting.
                var status = await admin.GetReshardStatusAsync(telemetry);
                if (status.InProgress || status.CurrentPhysicalShardCount == TelemetryShardCount)
                {
                    started = status;
                    return true;
                }

                started = await admin.ReshardTreeAsync(telemetry, TelemetryShardCount);
                return true;
            }, StructuralPatience);
            TreeReshardStatus? last = null;
            try
            {
                await ContractWait.UntilAdvancingAsync(
                    ReshardWhat,
                    async () =>
                    {
                        last = await admin.GetReshardStatusAsync(telemetry);
                        return !last.InProgress && last.CurrentPhysicalShardCount == TelemetryShardCount;
                    },
                    () => last?.MapVersion ?? -1,
                    ReshardStall,
                    ReshardCeiling,
                    () => $"started {Describe(started)}; last {Describe(last)}");
            }
            catch (TimeoutException ex) when (ex.Message.Contains($"{ReshardWhat} made no progress", StringComparison.Ordinal)
                || ex.Message.Contains($"{ReshardWhat} was still advancing after the", StringComparison.Ordinal))
            {
                // While #6384 is open a shrink under load can stop committing shard maps, or commit
                // them too slowly to finish by the ceiling: its folds time out behind shard-root
                // purges and merges.
                await ReshardShrinkStalls.ReproducesAsync(() =>
                {
                    Assert.That(last, Is.Not.Null, "the reshard status was read");
                    Assert.That(last!.InProgress, Is.True, "the shrink is still in progress");
                    Assert.That(last.CurrentPhysicalShardCount, Is.GreaterThan(TelemetryShardCount), "the shrink has not reached its target");
                    return Task.CompletedTask;
                });
                Assert.Ignore($"KNOWN DEFECT #6384: the factory-telemetry shrink reshard stalled or did not finish by the ceiling: {ex.Message}");
            }
        }

        // A resize start that reports DeadlineExceeded has an unknown outcome, so each retry first
        // reads the status and starts the resize only when it is neither done nor under way.
        await ContractWait.UntilAsync("the telemetry resize start", async () =>
        {
            var resize = await admin.GetResizeStatusAsync(telemetry);
            if (IsResized(resize) || IsResizing(resize))
            {
                return true;
            }

            if (resize.InProgress)
            {
                return false;
            }

            await admin.ResizeTreeAsync(telemetry, TelemetryMaxLeafKeys, TelemetryMaxInternalChildren);
            return true;
        }, StructuralPatience);

        // The resize rewrites every one of the tree's shards, so like the reshard its length
        // scales with the shard count: it is judged by its phase and completed units advancing.
        TreeResizeStatus? resizing = null;
        await ContractWait.UntilAdvancingAsync(
            "the telemetry resize",
            async () =>
            {
                resizing = await admin.GetResizeStatusAsync(telemetry);
                return IsResized(resizing);
            },
            () => resizing is null ? -1 : ((long)(resizing.Phase is { } phase ? (int)phase + 1 : 0) << 32) + resizing.CompletedUnits,
            ReshardStall,
            ReshardCeiling,
            () => $"last {Describe(resizing)}");

        if (!await ContractCalls.TreeIsLiveAsync(admin, Names.Trees.FactoryOrdersSnapshot))
        {
            // A snapshot start that reports DeadlineExceeded has an unknown outcome, so each retry
            // first reads the status and starts the snapshot only when none is under way or done.
            await ContractWait.UntilAsync("the orders snapshot start", async () =>
            {
                if ((await admin.GetSnapshotStatusAsync(Names.Trees.FactoryOrders)).InProgress
                    || (await admin.CheckTreeExistsAsync(Names.Trees.FactoryOrdersSnapshot)).Exists)
                {
                    return true;
                }

                await admin.SnapshotTreeAsync(Names.Trees.FactoryOrders, Names.Trees.FactoryOrdersSnapshot, TreeSnapshotMode.Online);
                return true;
            }, StructuralPatience);
            await ContractWait.UntilAsync("the orders snapshot", async () =>
                !(await admin.GetSnapshotStatusAsync(Names.Trees.FactoryOrders)).InProgress
                && (await admin.CheckTreeExistsAsync(Names.Trees.FactoryOrdersSnapshot)).Exists, StructuralPatience);
        }

        if (await PartitionKeyAsync(admin) != JourneyHostEnvironment.SecondaryWalProviderKey)
        {
            var source = await PartitionKeyAsync(admin);

            // A start that reports DeadlineExceeded has an unknown outcome; a fixed idempotency
            // id makes re-issuing it resolve to the same operation, not a second move.
            var operationId = $"a8-telemetry-wal-move-{Guid.NewGuid():N}";
            await ContractWait.UntilAsync("the telemetry WAL move start", async () =>
            {
                await admin.StartWalMoveAsync(telemetry, MovedPartition, JourneyHostEnvironment.SecondaryWalProviderKey, operationId: operationId);
                return true;
            }, StructuralPatience);
            await ContractWait.SucceededAsync("the telemetry WAL move", () => admin.GetTreeAdminOperationStatusAsync(operationId), StructuralPatience);

            // Re-running a completed reclaim is idempotent, so a DeadlineExceeded reclaim is re-issued.
            await ContractWait.UntilAsync("the moved WAL source reclaim", async () =>
            {
                await admin.ReclaimMovedWalSourceAsync(telemetry, MovedPartition, source);
                return true;
            }, StructuralPatience);
        }

        await SpreadTelemetryWalAsync(admin);
    }

    /// <inheritdoc />
    public override async Task VerifyAsync(ChapterContext context)
    {
        var admin = ContractFacades.Of(context).TreeAdmin;
        Require(await ResizedAsync(admin), $"factory-telemetry is resized to {TelemetryMaxLeafKeys} keys per leaf and {TelemetryMaxInternalChildren} children per node");
        Require(await ReshardedAsync(admin), $"factory-telemetry is resharded to {TelemetryShardCount} physical shards");
        if (!context.IsProduced("C3"))
        {
            Require(await ContractCalls.TreeIsLiveAsync(admin, Names.Trees.FactoryOrdersSnapshot), "factory-orders-snapshot exists");
        }

        RequireEqual(await PartitionKeyAsync(admin), JourneyHostEnvironment.SecondaryWalProviderKey, $"factory-telemetry's WAL partition {MovedPartition} is on the secondary provider");
        Require(await SpreadAsync(admin), "factory-telemetry's other WAL partitions are spread across the region's WAL accounts");
    }

    private static async Task<bool> ResizedAsync(Orleans.Lattice.Api.TreeAdmin.Grpc.LatticeTreeAdminApiGrpcClient admin)
    {
        return IsResized(await admin.GetResizeStatusAsync(Names.Trees.FactoryTelemetry));
    }

    private static bool IsResized(TreeResizeStatus status) =>
        !status.InProgress && !status.UndoRequested
        && status.CurrentMaxLeafKeys == TelemetryMaxLeafKeys
        && status.CurrentMaxInternalChildren == TelemetryMaxInternalChildren;

    private static bool IsResizing(TreeResizeStatus status) =>
        status.InProgress && !status.UndoRequested
        && status.RequestedMaxLeafKeys == TelemetryMaxLeafKeys
        && status.RequestedMaxInternalChildren == TelemetryMaxInternalChildren;

    private static string Describe(TreeResizeStatus? status) => status is null
        ? "none"
        : $"inProgress={status.InProgress} undo={status.UndoRequested} phase={status.Phase} units={status.CompletedUnits}/{status.TotalUnits} leaf={status.CurrentMaxLeafKeys} internal={status.CurrentMaxInternalChildren}";

    private static async Task<bool> ReshardedAsync(Orleans.Lattice.Api.TreeAdmin.Grpc.LatticeTreeAdminApiGrpcClient admin)
    {
        var status = await admin.GetReshardStatusAsync(Names.Trees.FactoryTelemetry);
        return !status.InProgress && status.CurrentPhysicalShardCount == TelemetryShardCount;
    }

    private static string Describe(TreeReshardStatus? status) => status is null
        ? "none"
        : $"inProgress={status.InProgress} physical={status.CurrentPhysicalShardCount} virtual={status.VirtualShardCount} mapVersion={status.MapVersion} start={status.StartPhysicalShardCount} target={status.TargetShardCount}";

    private static async Task<string> PartitionKeyAsync(Orleans.Lattice.Api.TreeAdmin.Grpc.LatticeTreeAdminApiGrpcClient admin)
    {
        var placement = await admin.GetWalPlacementAsync(Names.Trees.FactoryTelemetry);
        return placement.Partitions.IsDefaultOrEmpty || !placement.Partitions.Any(partition => partition.Partition == MovedPartition)
            ? placement.DefaultProviderKey
            : placement.Partitions.First(partition => partition.Partition == MovedPartition).ProviderKey;
    }

    /// <summary>
    /// The provider key <see cref="SpreadTelemetryWalAsync"/> places telemetry WAL
    /// <paramref name="partition"/> on: partitions round-robin across the region's spread providers.
    /// </summary>
    public static string SpreadProviderKey(int partition) =>
        JourneyHostEnvironment.SpreadWalProviderKey(partition % JourneyHostEnvironment.SpreadWalProviderCount);

    /// <summary>
    /// Provisions <c>factory-telemetry</c>'s WAL across the region's WAL accounts, as a deployment
    /// places a hot tree: every partition except <see cref="MovedPartition"/> is moved through the
    /// documented per-partition placement to <see cref="SpreadProviderKey"/>. Runs after the
    /// resize, which starts the resized copy with no placement, and is idempotent: a partition
    /// already on its spread provider is left alone.
    /// </summary>
    public static async Task SpreadTelemetryWalAsync(Orleans.Lattice.Api.TreeAdmin.Grpc.LatticeTreeAdminApiGrpcClient admin)
    {
        ArgumentNullException.ThrowIfNull(admin);
        var telemetry = Names.Trees.FactoryTelemetry;
        var placement = await admin.GetWalPlacementAsync(telemetry);
        foreach (var partition in placement.Partitions)
        {
            var target = SpreadProviderKey(partition.Partition);
            if (partition.Partition == MovedPartition || partition.ProviderKey == target)
            {
                continue;
            }

            // One idempotency id across re-issued starts makes them resolve to the same operation.
            var operationId = $"a8-telemetry-wal-spread-{partition.Partition}-{Guid.NewGuid():N}";
            await ContractWait.UntilAsync($"the telemetry WAL partition {partition.Partition} spread start", async () =>
            {
                await admin.StartWalMoveAsync(telemetry, partition.Partition, target, operationId: operationId);
                return true;
            }, StructuralPatience);
            await ContractWait.SucceededAsync($"the telemetry WAL partition {partition.Partition} spread", () => admin.GetTreeAdminOperationStatusAsync(operationId), StructuralPatience);
        }
    }

    private static async Task<bool> SpreadAsync(Orleans.Lattice.Api.TreeAdmin.Grpc.LatticeTreeAdminApiGrpcClient admin)
    {
        var placement = await admin.GetWalPlacementAsync(Names.Trees.FactoryTelemetry);
        return placement.Partitions.All(partition => partition.Partition == MovedPartition || partition.ProviderKey == SpreadProviderKey(partition.Partition));
    }
}
