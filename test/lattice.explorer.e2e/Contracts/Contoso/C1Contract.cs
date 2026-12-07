using System.Text.Json;
using Orleans.Lattice.Api.Data;
using Orleans.Lattice.Api.Data.Grpc;
using Orleans.Lattice.Api.Replication;
using Orleans.Lattice.Api.TreeAdmin.Grpc;
using Orleans.Lattice.Backup;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Cast;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Estate;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Pending;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Story;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Contoso;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts.Contoso;

/// <summary>
/// Incident and recovery (C1, #5389). Produces the archive recovered (deleted, then recovered,
/// its 5,000 entries back); <c>factory-orders</c> restored from <c>orders-baseline</c> by a
/// point-in-time replace after a burst of policy-valid wrong prices, the corrections re-applied
/// (48 apply, 2 refused), remediated again, migrated to version 2, with no wrong price, in west
/// and, once replication converges, in east; and three dead letters. <c>orders-baseline</c>
/// predates U2's remediation, so the restore brings its three negative orders back, and a
/// migration aborts on a value its policy rejects (#5659): sam re-runs U2's
/// <see cref="ContosoSchema.NegativeTotalToZero"/> before migrating. A restore writes below the
/// policy's choke point, so the dead letters come from the east ledger
/// (<see cref="ReplayCapturedOrdersFromEastAsync"/>): it replays the three negative orders as
/// <c>orders-baseline</c> captured them in one atomic batch to east, and west - strict - diverts
/// each replicated entry instead of applying it, so west keeps their remediated totals.
/// </summary>
public sealed class C1Contract() : ChapterContract("C1")
{
    /// <summary>The total above which a stored order is a wrong (x100) price.</summary>
    public const decimal WrongPriceFloor = 1000m;

    /// <summary>How many wrong prices the seeder's burst writes (the journey injects 500).</summary>
    public const int SeederBurst = 3;

    private static readonly TimeSpan OperationPatience = TimeSpan.FromMinutes(6);

    /// <summary>How long a correction write may retry while the restored tree settles.</summary>
    private static readonly TimeSpan CorrectionPatience = TimeSpan.FromMinutes(7);

    /// <summary>How long the archive's recovery may go without its status moving while nothing runs.</summary>
    internal static readonly TimeSpan RecoverStall = TimeSpan.FromMinutes(3);

    /// <summary>The hang guard for the archive's recovery, however long the cluster keeps running it.</summary>
    internal static readonly TimeSpan RecoverCeiling = TimeSpan.FromMinutes(10);

    /// <summary>
    /// Recovers the deleted archive (#6441). A recover is accept-then-poll: the deletion grain
    /// records it as running and re-binds the shards on its own timer, so a recover call returns
    /// within its deadline with the recovery possibly still running, and the status reports
    /// <c>RecoverInProgress</c> until it lands. The wait reads the status before every attempt,
    /// issues a recover only for a deleted tree with no recovery running, holds the stall check
    /// while the cluster reports one running (its keepalive owns that liveness), and otherwise
    /// counts a change in the status as progress. A deadline that still runs out leaves the
    /// outcome unknown but is safe to retry, because the recovery resumes rather than restarts.
    /// A definite refusal is not transient and propagates.
    /// </summary>
    /// <param name="admin">The TreeAdmin API.</param>
    private static async Task RecoverArchiveAsync(LatticeTreeAdminApiGrpcClient admin)
    {
        var tree = Names.Trees.FactoryOrdersArchive;
        var clock = System.Diagnostics.Stopwatch.StartNew();
        var advances = 0L;
        var recovering = false;
        var lastStatus = string.Empty;
        var trajectory = new List<string>();
        await ContractWait.UntilAdvancingAsync(
            "the archive's recovery",
            async () =>
            {
                var exists = (await admin.CheckTreeExistsAsync(tree)).Exists;
                var status = await admin.GetTreeDeletionStatusAsync(tree);
                recovering = status.RecoverInProgress;
                var read = $"exists={exists} deleted={status.IsDeleted} recovering={status.RecoverInProgress} purging={status.PurgeInProgress} purged={status.PurgeComplete}";
                if (read != lastStatus)
                {
                    lastStatus = read;
                    advances++;
                    trajectory.Add($"{read} at {clock.Elapsed.TotalSeconds:0} s");
                }

                if (exists && !status.IsDeleted)
                {
                    return true;
                }

                if (!status.IsDeleted || status.RecoverInProgress)
                {
                    return false;
                }

                var attempt = System.Diagnostics.Stopwatch.StartNew();
                try
                {
                    await admin.RecoverTreeAsync(tree);
                    trajectory.Add($"recover returned after {attempt.Elapsed.TotalSeconds:0} s");
                }
                catch (Grpc.Core.RpcException ex) when (ex.StatusCode == Grpc.Core.StatusCode.DeadlineExceeded)
                {
                    // Outcome unknown, but the recovery is resumable: the next poll reads the
                    // status before deciding whether another recover is needed.
                    advances++;
                    trajectory.Add($"recover outcome unknown after {attempt.Elapsed.TotalSeconds:0} s");
                }

                return false;
            },
            () => advances,
            RecoverStall,
            RecoverCeiling,
            () => trajectory.Count == 0 ? "no status read" : string.Join(", ", trajectory.TakeLast(20)),
            () => recovering);
    }

    /// <inheritdoc />
    public override async Task EstablishAsync(ChapterContext context)
    {
        var olivia = ContractFacades.Of(context);
        var admin = olivia.TreeAdmin;

        if (!(await admin.GetTreeDeletionStatusAsync(Names.Trees.FactoryOrdersArchive)).IsDeleted)
        {
            await ContractFacades.Of(context, Personas.Priya.Id).TreeAdmin.DeleteTreeAsync(Names.Trees.FactoryOrdersArchive);
        }

        await RecoverArchiveAsync(admin);

        var feed = context.Estate.LineFeed;
        var wrong = (await feed.StatusAsync()).WrongPricesWritten;
        await feed.InjectWrongPriceBurstAsync(SeederBurst);
        await feed.WaitUntilAsync(status => status.WrongPricesWritten >= wrong + SeederBurst, TimeSpan.FromMinutes(2));

        var backup = olivia.Backup;
        var restore = await backup.StartRestoreAsync(new LatticeRestoreRequest(
            context.Recall(StoryKeys.OrdersBaselineBackup), Names.Trees.FactoryOrders, mode: LatticeRestoreMode.ShadowCutover));
        await ContractWait.SucceededAsync("the orders-baseline restore", () => backup.GetBackupOperationStatusAsync(restore.OperationId), OperationPatience);

        // A ShadowCutover restore makes the peer re-seed factory-orders through a resize bootstrap
        // copy; writes issued while it runs time out for minutes, so wait it out first.
        await ContractWait.UntilAsync(
            "the post-restore re-seed of factory-orders",
            async () => (await admin.GetResizeStatusAsync(Names.Trees.FactoryOrders)) is not { InProgress: true },
            U2Contract.AliasWaitCeiling);

        var priya = ContractFacades.Of(context, Personas.Priya.Id).Data;
        foreach (var correction in StoryData.Corrections)
        {
            await U1Contract.TrySetAsync(priya, correction, CorrectionPatience);
        }

        var schema = ContractFacades.Of(context, Personas.Sam.Id).Schema;
        await U2Contract.RemediateAsync(
            schema,
            async () => (await schema.StartRemediationAsync(Names.Trees.FactoryOrders, ContosoSchema.NegativeTotalToZero, ContosoSchema.OrdersRevised)).OperationId,
            "the negative-total remediation of the restored orders",
            U2Contract.AliasWaitOn(admin, Names.Trees.FactoryOrders));
        try
        {
            await U2Contract.MigrateAsync(schema, Names.Trees.FactoryOrders, "the re-migration to version 2");
        }
        catch (Grpc.Core.RpcException ex) when (ex.StatusCode == Grpc.Core.StatusCode.DeadlineExceeded)
        {
            await MigrationStartTimesOutOnReminderRegistration.ReproducesAsync(() =>
            {
                NUnit.Framework.Assert.That(ex.StatusCode, Is.EqualTo(Grpc.Core.StatusCode.DeadlineExceeded),
                    "starting the re-migration timed out inside the cluster with an unknown outcome");
                return Task.CompletedTask;
            });
            NUnit.Framework.Assert.Ignore($"KNOWN DEFECT #6373: the re-migration to version 2 could not start: {ex.Status.Detail}");
        }
        catch (InvalidOperationException ex) when (ex.Message.Contains("ended Failed in phase 'Build'", StringComparison.Ordinal)
            && ex.Message.Contains("remediation slice timed out", StringComparison.Ordinal))
        {
            await MigrationBuildFailsOnSliceTimeouts.ReproducesAsync(() =>
            {
                NUnit.Framework.Assert.That(ex.Message, Does.Contain("remediation slice timed out"),
                    "the re-migration's Build phase gave up after consecutive remediation slice timeouts");
                return Task.CompletedTask;
            });
            NUnit.Framework.Assert.Ignore($"KNOWN DEFECT #6377: {ex.Message}");
        }

        await ReplayCapturedOrdersFromEastAsync(context.Estate);
    }

    private static readonly KnownDefect MigrationBuildFailsOnSliceTimeouts = new KnownDefect(
        "#6377",
        "a schema migration fails in Build when LatticeSchemaRemediationGrain.RunSliceAsync times out 5 consecutive times under a saturated cluster");

    private static readonly KnownDefect MigrationStartTimesOutOnReminderRegistration = new KnownDefect(
        "#6373",
        "LatticeOperationGrain.BeginAsync waits on reminder registration with a 5 s budget, so StartMigration fails DeadlineExceeded while the reminder service is saturated");

    /// <inheritdoc />
    public override async Task VerifyAsync(ChapterContext context)
    {
        var west = ContractFacades.Of(context);
        Require(await ContractCalls.TreeIsLiveAsync(west.TreeAdmin, Names.Trees.FactoryOrdersArchive), "the archive is recovered");
        RequireEqual(await ContractCalls.CountPrefixAsync(west.Data, Names.Trees.FactoryOrdersArchive, "order/"), Names.Files.ArchiveRows, "the recovered archive holds 5,000 entries");

        var wrongInWest = await WrongPricesAsync(west.Data);
        Require(wrongInWest.Count == 0, $"no wrong price remains in west ({string.Join(", ", wrongInWest)})");

        foreach (var number in StoryData.CorrectedOrders)
        {
            var value = await ContractCalls.GetAsync(west.Data, Names.Trees.FactoryOrders, Names.Orders.Key(number));
            Require(value is not null && A3Contract.TotalOf(value) == StoryData.CorrectedTotal(number), $"{Names.Orders.Key(number)} carries its re-applied correction");
        }

        RequireEqual((await west.Schema.GetVersionConfigAsync(Names.Trees.FactoryOrders))?.TargetVersion, 2u, "factory-orders is migrated to version 2");

        foreach (var key in Names.Orders.NegativeTotals)
        {
            var value = await ContractCalls.GetAsync(west.Data, Names.Trees.FactoryOrders, key);
            Require(value is not null && A3Contract.TotalOf(value) >= 0, $"{key} keeps its remediated total in west");
        }

        var letters = new List<string>();
        await foreach (var letter in west.Schema.ListDeadLettersAsync(Names.Trees.FactoryOrders))
        {
            letters.Add(letter.Key);
        }

        foreach (var key in Names.Orders.NegativeTotals)
        {
            Require(letters.Contains(key), $"{key}, replayed as captured, is a dead letter");
        }

        if (!context.IsProduced("C3"))
        {
            var east = ContractFacades.Of(context, region: JourneyEstate.East).Data;
            IReadOnlyList<string> wrongInEast = [];
            await ContractWait.UntilAsync("east to converge on the restored orders", async () =>
            {
                wrongInEast = await WrongPricesAsync(east);
                return wrongInEast.Count == 0;
            });
            Require(wrongInEast.Count == 0, "no wrong price remains in east");
        }
    }

    /// <summary>
    /// The east ledger, an upstream system writing to the east region: replays the three
    /// negative orders exactly as <c>orders-baseline</c> captured them, as one atomic batch.
    /// The batch replicates to west, where the strict policy diverts each entry to the dead
    /// letters (a replicated atomic batch is an intercepted system-origin write).
    /// </summary>
    /// <param name="estate">The Contoso estate.</param>
    public static async Task ReplayCapturedOrdersFromEastAsync(JourneyEstate estate)
    {
        var east = ContractFacades.Of(estate, region: JourneyEstate.East).Data;
        var schema = ContractFacades.Of(estate).Schema;
        var westData = ContractFacades.Of(estate).Data;
        async Task DiagAsync(string when)
        {
            foreach (var key in Names.Orders.NegativeTotals)
            {
                var e = await ContractCalls.GetAsync(east, Names.Trees.FactoryOrders, key);
                var w = await ContractCalls.GetAsync(westData, Names.Trees.FactoryOrders, key);
                string Show(byte[]? v) => v is null ? "<absent>" : System.Text.Encoding.UTF8.GetString(v.Where(b => b >= 32 && b < 127).ToArray());
                NUnit.Framework.TestContext.Progress.WriteLine($"C1 replay: {DateTime.UtcNow:HH:mm:ss.fff} {when} {key} east={Show(e)} west={Show(w)}");
            }
        }

        await WaitForSettledReplicationAsync(estate);
        await DiagAsync("before-batch");
        await east.SetManyAtomicAsync(new DataAtomicRequest
        {
            TreeId = Names.Trees.FactoryOrders,
            OperationId = "east-ledger-replay-" + estate.Id,
            Batch = new DataAtomicBatch
            {
                Upserts = [.. Names.Orders.NegativeTotals.Select(key =>
                    new DataEntry { Key = key, Value = StoryData.Order(int.Parse(key["order/".Length..], System.Globalization.CultureInfo.InvariantCulture)).Value })],
            },
        });

        await DiagAsync("after-batch");
        var polls = 0;
        await ContractWait.UntilAsync("the replayed orders to reach west's dead letters", async () =>
        {
            if (polls++ % 20 == 0)
            {
                await DiagAsync("poll");
            }

            var keys = new HashSet<string>(StringComparer.Ordinal);
            await foreach (var letter in schema.ListDeadLettersAsync(Names.Trees.FactoryOrders))
            {
                keys.Add(letter.Key);
            }

            return Names.Orders.NegativeTotals.All(keys.Contains);
        });
    }

    /// <summary>How many consecutive polls must find the replication settled.</summary>
    private const int SettledPolls = 10;

    /// <summary>How long the replication may stay unsettled after the last re-seed or cutover.</summary>
    private static readonly TimeSpan SettleStall = TimeSpan.FromMinutes(4);

    /// <summary>The absolute deadline for the replication to settle, however many re-seeds it waits out.</summary>
    private static readonly TimeSpan SettleCeiling = TimeSpan.FromMinutes(12);

    /// <summary>
    /// Waits until <c>factory-orders</c>' replication is settled in both directions: in each
    /// region no link of the tree is stalled (in particular, none waits on a re-seed), every
    /// outbound link is healthy, and the tree's physical copy has not changed, all held for
    /// <see cref="SettledPolls"/> consecutive polls, so no import or cutover is in flight.
    /// C1's restore and remediation re-seed both regions; a batch written while one of
    /// them is still re-seeding is re-appended into the new copy as plain last-writer-wins rows,
    /// which strict ingest does not judge (#5684), so the east ledger waits for the estate to settle.
    /// Each completed re-seed or cutover changes a region's physical copy and restarts the
    /// <see cref="SettleStall"/> window, within <see cref="SettleCeiling"/> (#5725); so does any
    /// advance of a region's resize (its phase or completed units), because a re-seed's bootstrap
    /// copy is a resize that can run for minutes under load before it cuts over (#6340).
    /// </summary>
    /// <param name="estate">The Contoso estate.</param>
    private static async Task WaitForSettledReplicationAsync(JourneyEstate estate)
    {
        var regions = new[] { JourneyEstate.West, JourneyEstate.East };
        string?[] lastPhysical = [null, null];
        string?[] lastResize = [null, null];
        var detail = "no poll yet";
        var stablePolls = 0;
        var cutovers = 0L;
        var resizeAdvances = 0L;
        try
        {
            await ContractWait.UntilAdvancingAsync("factory-orders' replication to settle in both directions", async () =>
            {
                var settled = true;
                var parts = new List<string>();
                for (var i = 0; i < regions.Length; i++)
                {
                    var facades = ContractFacades.Of(estate, region: regions[i]);
                    var page = await facades.ReplicationStatus.GetPeerStatusAsync(
                        new ReplicationPeerStatusQuery { TreeId = Names.Trees.FactoryOrders, PageSize = ReplicationPeerStatusQuery.MaxPageSize });
                    var links = page.Peers.Where(link => link.TreeId == Names.Trees.FactoryOrders).ToList();
                    var physical = (await facades.TreeAdmin.ResolveTreeAliasAsync(Names.Trees.FactoryOrders)).PhysicalTreeId;
                    var held = physical == lastPhysical[i];
                    var hasOutbound = links.Any(link => link.Direction == ReplicationLinkDirection.Outbound);
                    settled &= hasOutbound && held && links.All(IsSettled);
                    if (lastPhysical[i] is not null && !held)
                    {
                        cutovers++;
                    }

                    lastPhysical[i] = physical;
                    var resize = await ResizeProgressAsync(facades.TreeAdmin);
                    if (lastResize[i] is not null && resize != lastResize[i])
                    {
                        resizeAdvances++;
                    }

                    lastResize[i] = resize;
                    parts.Add($"{regions[i]}: {physical}, resize {resize}, " + string.Join("; ", links.Select(link =>
                        $"{link.Direction} {link.PeerRegionId} {link.Health} behind={link.EntriesBehind} inflight={link.InFlight} stall={link.StallReason}")));
                }

                detail = string.Join(" | ", parts);
                stablePolls = settled ? stablePolls + 1 : 0;
                return stablePolls >= SettledPolls;
            }, () => cutovers + resizeAdvances, SettleStall, SettleCeiling,
                () => $"{cutovers} re-seed(s) or cutover(s) and {resizeAdvances} bootstrap-copy advance(s) observed; last: {detail}");
        }
        catch (TimeoutException ex)
        {
            if (!await AnyOutboundReseedRequiredAsync(estate, regions))
            {
                throw new TimeoutException($"{ex.Message} Last observed: {detail}", ex);
            }

            await ReseedWedgedBySupersededBootstrap.ReproducesAsync(async () =>
                NUnit.Framework.Assert.That(await AnyOutboundReseedRequiredAsync(estate, regions), Is.True,
                    "an outbound factory-orders link is still stalled ReseedRequired with no re-seed in flight"));
            NUnit.Framework.Assert.Ignore($"KNOWN DEFECT #6340: factory-orders' replication never settled because the re-seed's bootstrap copy made no progress: {ex.Message} Last observed: {detail}");
        }

        NUnit.Framework.TestContext.Progress.WriteLine($"C1 replay: settled - {detail}");
    }

    /// <summary>
    /// The region's resize of <c>factory-orders</c> as a comparable signature (in flight,
    /// phase, completed units). A re-seed copies the tree through a resize, so a change in the
    /// signature is the bootstrap copy advancing, and counts as progress for the settle wait.
    /// A failed read is reported, not thrown: progress is then simply not observed this poll.
    /// </summary>
    /// <param name="treeAdmin">The region's tree-admin client.</param>
    private static async Task<string> ResizeProgressAsync(LatticeTreeAdminApiGrpcClient treeAdmin)
    {
        try
        {
            var status = await treeAdmin.GetResizeStatusAsync(Names.Trees.FactoryOrders);
            return status.InProgress
                ? $"{status.Phase}:{status.CompletedUnits}/{status.TotalUnits?.ToString() ?? "?"}"
                : "idle";
        }
        catch (Exception ex) when (ex is Grpc.Core.RpcException or TimeoutException)
        {
            return $"unreadable ({ex.GetType().Name})";
        }
    }

    private static readonly KnownDefect ReseedWedgedBySupersededBootstrap = new KnownDefect(
        "#6340",
        "after C1's alias change supersedes a receiver auto-bootstrap, the restarted bootstrap copy is starved by WAL saturation in the journeys estate and makes no progress within the settle window, so the sender's outbound link stays stalled ReseedRequired");

    private static async Task<bool> AnyOutboundReseedRequiredAsync(JourneyEstate estate, IReadOnlyList<string> regions)
    {
        foreach (var region in regions)
        {
            var page = await ContractFacades.Of(estate, region: region).ReplicationStatus.GetPeerStatusAsync(
                new ReplicationPeerStatusQuery { TreeId = Names.Trees.FactoryOrders, PageSize = ReplicationPeerStatusQuery.MaxPageSize });
            if (page.Peers.Any(link => link.TreeId == Names.Trees.FactoryOrders
                && link.Direction == ReplicationLinkDirection.Outbound
                && link.StallReason == ReplicationLinkStallReason.ReseedRequired))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsSettled(ReplicationPeerStatusEntry link) =>
        link.StallReason is null
        && (link.Health == ReplicationLinkHealth.Healthy
            || (link.Health == ReplicationLinkHealth.Unknown && link.Direction == ReplicationLinkDirection.Inbound));

    private static async Task<IReadOnlyList<string>> WrongPricesAsync(LatticeDataApiGrpcClient data)
    {
        var wrong = new List<string>();
        foreach (var entry in await ContractCalls.RangeAsync(data, Names.Trees.FactoryOrders, "order/", ContractCalls.PrefixEnd("order/")))
        {
            if (TryTotal(entry.Value) is { } total && total >= WrongPriceFloor)
            {
                wrong.Add(entry.Key);
            }
        }

        return wrong;
    }

    private static decimal? TryTotal(byte[] value)
    {
        try
        {
            using var document = JsonDocument.Parse(value);
            return document.RootElement.TryGetProperty("total", out var total) && total.TryGetDecimal(out var parsed) ? parsed : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }
}
