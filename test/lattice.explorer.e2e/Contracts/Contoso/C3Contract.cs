using Grpc.Core;
using Orleans.Lattice.Api.Apps;
using Orleans.Lattice.Api.Auth;
using Orleans.Lattice.Api.Auth.Grpc;
using Orleans.Lattice.Api.TreeAdmin.Grpc;
using Orleans.Lattice.Auth;
using Orleans.Lattice.Backup;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Cast;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Estate;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Story;
using Orleans.Lattice.Membership;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Contoso;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts.Contoso;

/// <summary>
/// Offboarding and lifecycle (C3, #5391). Produces: priya in no group and named by no rule;
/// every <c>stewards-factory</c> record and the <c>data-stewards</c> group gone; the task board
/// uninstalled; <c>factory-orders</c>' replication disabled in both regions; no backup schedule
/// on <c>factory-telemetry</c> or <c>factory-lines</c>; no <c>orders-baseline</c>; no orphan
/// catalogue row (the row <c>lines-full</c> left when its manifest was deleted from storage is
/// pruned); the three snapshot trees purged; and the <c>orders-by-status</c> view dropped.
/// </summary>
public sealed class C3Contract() : ChapterContract("C3")
{
    private static readonly string[] SnapshotTrees =
        [Names.Trees.FactoryOrdersSnapshot, Names.Trees.TelemetrySnapOnline, Names.Trees.LinesSnapOffline];

    private static readonly TimeSpan OperationPatience = TimeSpan.FromMinutes(5);

    /// <summary>How long the teardown may go without the cluster answering any of its calls.</summary>
    private static readonly TimeSpan TeardownStall = TimeSpan.FromMinutes(3);

    /// <summary>The absolute deadline for retrying the teardown, however often the cluster answers.</summary>
    private static readonly TimeSpan TeardownCeiling = TimeSpan.FromMinutes(25);

    /// <inheritdoc />
    public override Task EstablishAsync(ChapterContext context) =>
        // Late in the story the estate is loaded enough that a teardown call can outlast the
        // grain call timeout after it took effect, and the backup store can refuse calls with
        // storage back-pressure (ResourceExhausted) for minutes at a time (#6655). Every step
        // below checks state before it acts, so the whole teardown is run again on a transient
        // failure for as long as the cluster keeps answering its calls, rather than a fixed
        // number of times.
        ContractWait.WhileAnsweringAsync(
            "C3's teardown",
            answered => EstablishOnceAsync(context, answered),
            TeardownStall,
            TeardownCeiling);

    private static async Task EstablishOnceAsync(ChapterContext context, Action answered)
    {
        var facades = ContractFacades.Of(context);
        var auth = facades.Auth;

        if (await ContractCalls.GroupExistsAsync(auth, Names.Groups.DataStewards))
        {
            var members = await ContractCalls.MembersAsync(auth, Names.Groups.DataStewards);
            answered();
            if (members.Contains(Personas.Priya.Id))
            {
                await auth.RemoveMemberAsync(new AuthMemberEdge { GroupId = Names.Groups.DataStewards, MemberId = Personas.Priya.Id, MemberKind = MembershipMemberKind.User });
                answered();
            }
        }

        answered();

        // A lifecycle run that outlasts the facade's accept window returns Pending and keeps
        // running, owned rules still in place, so each step is taken only once no run is in
        // flight and the teardown ends only when the task board has left the installed list.
        var apps = facades.Apps;
        await ContractWait.UntilAsync("the task board's uninstall", async () =>
        {
            if (await A5Contract.InstalledAsync(apps) is not { } app)
            {
                return true;
            }

            if (app.PendingState is not null)
            {
                return false;
            }

            if (app.State == AppLifecycleState.Enabled)
            {
                await apps.DisableAsync(Names.Apps.TaskBoard);
                return false;
            }

            await apps.UninstallAsync(Names.Apps.TaskBoard);
            return await A5Contract.InstalledAsync(apps) is null;
        }, OperationPatience);
        answered();

        foreach (var rule in ContosoAccess.A2RulesNamed(Names.Rules.StewardsFactory))
        {
            await auth.RemoveRuleAsync(new AuthRuleRef { TreeId = rule.TreeId, RuleId = rule.RuleId });
            answered();
        }

        if (await ContractCalls.GroupExistsAsync(auth, Names.Groups.DataStewards))
        {
            await auth.RemoveGroupAsync(new AuthGroupRef { GroupId = Names.Groups.DataStewards });
        }

        answered();

        foreach (var region in new[] { JourneyEstate.West, JourneyEstate.East })
        {
            await ContractFacades.Of(context, region: region).Replication.DisableReplicationAsync(Names.Trees.FactoryOrders);
            answered();
        }

        var backup = facades.Backup;
        await backup.CancelScheduleAsync(A6Contract.TelemetryScope, incremental: false);
        answered();
        await backup.CancelScheduleAsync(A10Contract.LinesScope, incremental: true);
        answered();
        if (await ContractCalls.FindBackupAsync(backup, Names.Backups.OrdersBaseline, Names.Trees.FactoryOrders) is { } baseline)
        {
            answered();

            // The delete reports false when the backup is already gone; a NotFound is the same
            // outcome, for a delete an earlier pass made whose answer was lost.
            try
            {
                await backup.DeleteBackupAsync(baseline.Id);
            }
            catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound)
            {
            }
        }

        answered();

        if (await ContractCalls.FindBackupAsync(backup, Names.Backups.LinesFull, Names.Trees.FactoryLines) is { } linesFull)
        {
            answered();
            await context.Estate.DeleteBackupArtifactAsync(linesFull.Id);
        }

        answered();

        var scrub = await backup.StartCatalogScrubAsync(pruneOrphans: true);
        answered();
        await ContractWait.SucceededAsync("the catalogue scrub", () => backup.GetBackupOperationStatusAsync(scrub.OperationId), OperationPatience);
        answered();

        // Each purge walks its tree's shards one after another, telemetry-snap-online's at least
        // 32 of them, so all three are started before any is awaited and their walks overlap.
        foreach (var tree in SnapshotTrees)
        {
            await ContractCalls.BeginDeleteAndPurgeAsync(facades.TreeAdmin, tree);
            answered();
        }

        foreach (var tree in SnapshotTrees)
        {
            await ContractCalls.WaitForPurgeAsync(facades.TreeAdmin, tree);
            answered();
        }

        foreach (var view in new[] { Names.Views.OrdersByStatus, Names.Views.OrdersHistory })
        {
            await DropViewAsync(facades.TreeAdmin, view);
            answered();
        }
    }

    /// <summary>How long a view drop is retried while the view is still listed.</summary>
    private static readonly TimeSpan DropPatience = TimeSpan.FromMinutes(3);

    /// <summary>Drops <paramref name="view"/> if it is still listed; a drop that keeps timing out fails the contract.</summary>
    private static async Task DropViewAsync(LatticeTreeAdminApiGrpcClient admin, string view)
    {
        async Task<bool> ListedAsync() => (await admin.ListViewsAsync()).Views.Any(existing => existing.ViewName == view);
        await ContractWait.UntilAsync($"the drop of {view}", async () =>
        {
            if (await ListedAsync())
            {
                await admin.DropViewAsync(view);
            }

            return true;
        }, DropPatience);
    }

    /// <inheritdoc />
    public override async Task VerifyAsync(ChapterContext context)
    {
        var facades = ContractFacades.Of(context);
        var auth = facades.Auth;

        Require(!await ContractCalls.GroupExistsAsync(auth, Names.Groups.DataStewards), "data-stewards is gone");
        var priyasGroups = (await auth.ListSubjectGroupsAsync(new AuthMemberRef { MemberId = Personas.Priya.Id })).Values;
        Require(priyasGroups.Count == 0, $"priya is in no group ({string.Join(", ", priyasGroups)})");
        var rules = await ContractCalls.AllRulesAsync(auth);
        Require(!rules.Any(rule => rule.RuleId == Names.Rules.StewardsFactory), "stewards-factory is gone");
        var naming = rules.Where(rule => rule.Subject == LatticeSubjectSelector.User(Personas.Priya.Id) || rule.Subject == LatticeSubjectSelector.Group(Names.Groups.DataStewards)).ToList();
        Require(naming.Count == 0, $"no rule names priya or her group ({string.Join(", ", naming.Select(rule => $"{rule.Scope.TreeId}/{rule.RuleId}"))})");

        var app = await A5Contract.InstalledAsync(facades.Apps);
        Require(app is null, $"the task board is uninstalled ({app?.State})");

        foreach (var region in new[] { JourneyEstate.West, JourneyEstate.East })
        {
            var config = await ContractFacades.Of(context, region: region).Replication.GetReplicationConfigAsync();
            Require(!config.Trees.Any(tree => tree.TreeId == Names.Trees.FactoryOrders && tree.Enabled), $"factory-orders' replication is off in {region}");
        }

        var backup = facades.Backup;
        var telemetry = await ContractWait.ReadWhileAnsweringAsync("C3's telemetry scope status", () => backup.GetScopeStatusAsync(A6Contract.TelemetryScope));
        Require(telemetry is null or { FullScheduleRegistered: false, IncrementalScheduleRegistered: false }, "factory-telemetry has no schedule");
        var lines = await ContractWait.ReadWhileAnsweringAsync("C3's lines scope status", () => backup.GetScopeStatusAsync(A10Contract.LinesScope));
        Require(lines is null or { FullScheduleRegistered: false, IncrementalScheduleRegistered: false }, "factory-lines has no schedule");
        Require(await ContractCalls.FindBackupAsync(backup, Names.Backups.OrdersBaseline) is null, "orders-baseline is deleted");

        var check = await backup.StartCatalogScrubAsync(pruneOrphans: false);
        var checkStatus = await ContractWait.SucceededAsync("the catalogue check", () => backup.GetBackupOperationStatusAsync(check.OperationId), OperationPatience);
        RequireEqual(checkStatus.Result.GetValueOrDefault(BackupOperationResultKeys.OrphanCount, "0"), "0", "no orphan catalogue row remains");

        foreach (var tree in SnapshotTrees)
        {
            Require(await ContractCalls.TreeIsPurgedAsync(facades.TreeAdmin, tree), $"{tree} is purged");
        }

        Require(!(await facades.TreeAdmin.ListViewsAsync()).Views.Any(view => view.ViewName == Names.Views.OrdersByStatus), "orders-by-status is dropped");
        Require(!(await facades.TreeAdmin.ListViewsAsync()).Views.Any(view => view.ViewName == Names.Views.OrdersHistory), "orders-history is dropped");
    }
}
