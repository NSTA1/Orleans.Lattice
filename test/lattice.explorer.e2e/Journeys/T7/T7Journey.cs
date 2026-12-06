using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Cast;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts.Fabrikam;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Estate;
using Orleans.Lattice.Explorer.EndToEnd.Tests.FeatureCoverage;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.A4;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.A5;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.A6;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.A7;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Story;
using static Microsoft.Playwright.Assertions;
using Apps = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Contoso.Apps;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Fabrikam;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T7;

/// <summary>
/// T7, the tenant-rooted walk (#5395): hal raises acme's tree quota to six and installs the
/// task board into acme, binding its roles to <c>acme-analysts</c>. ada then walks every area
/// under <c>/t/acme</c> - Apps, Schema, Replication, Backups (where she captures
/// <c>acme-inv-1</c>), Telemetry, Data and Cluster - and each one is confined to acme.
/// </summary>
/// <remarks>
/// The run produces exactly the state <see cref="T7Contract"/> verifies. Every step is
/// idempotent: the install and the capture are skipped when the contract already made them.
/// </remarks>
[JourneyChapter("T7", After = new[] { "T2" })]
public sealed class T7Journey : JourneyChapter
{
    /// <summary>The task board's display name.</summary>
    private const string TaskBoard = "Task board";

    /// <summary>How long a tenant-rooted page may take to read its data.</summary>
    private const float LoadMs = 60_000;

    /// <summary>The merge mode acme-inventory is enrolled with.</summary>
    private const string ReplicationMergeMode = "LWW register";

    /// <inheritdoc />
    public override async Task RunAsync(ChapterContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        var acme = Names.Tenants.Acme;
        var inventory = Names.Trees.AcmeInventory;
        var root = $"/t/{acme}";

        await using var hal = await context.Estate.SignInAsAsync(Personas.Hal);
        await using var ada = await context.Estate.SignInAsAsync(Personas.Ada);
        var steps = new T7Steps(ada);
        var shell = ada.Shell;
        var content = shell.Content;

        await steps.RunAsync(1, "hal installs the task board into acme and walks its tenant-rooted app pages", async () =>
        {
            var quota = new TenantQuotaPage(hal.Shell);
            var quotas = FabrikamAccess.AcmeQuotasAfterT7;
            await quota.OpenAsync(acme);
            await quota.FillAsync(acme, quotas.MaxBytes, quotas.MaxTreeCount, quotas.BurstPercent);
            await quota.SaveAsync(acme);
            await steps.ShotAsync(hal, "quota", "hal raises acme's tree quota to six, room for the task board's tree");

            var review = new AppReviewFlowPage(hal.Shell);
            await hal.Shell.GotoAsync($"{root}/apps/catalogue/{Apps.SamplesSource}/{Apps.TaskBoard}");
            await hal.Shell.ExpectHeadingAsync(TaskBoard);
            await review.ExpectReviewAsync();
            await steps.ShotAsync(hal, "review", "hal reviews the task board at /t/acme/apps/catalogue/samples/task-board");

            if (!Regex.IsMatch(await review.Lede.InnerTextAsync(), @"^v\S+ is installed"))
            {
                await review.ClickAsync("Install...");
                await review.ExpectBindingStepAsync("Bind roles to groups");
                await review.BindAsync(Apps.EditorRole, Names.Groups.AcmeAnalysts);
                await review.BindAsync(Apps.ViewerRole, Names.Groups.AcmeAnalysts);
                await steps.ShotAsync(hal, "bind", "Both roles bound to the tenant group acme-analysts");
                await review.ClickAsync("Continue");
                await review.ExpectCeilingStepAsync();
                await review.ClickAsync("Install v1.0.0");
                await review.ExpectStatusAsync(AppReviewFlowPage.Tenanted("Task board v1.0.0 is installed", " and not enabled yet."));
                await review.ClickAsync("Enable now");
                await review.ExpectStatusAsync(AppReviewFlowPage.Tenanted("Task board v1.0.0 is enabled", "."), AppReviewFlowPage.EnableTimeout);
            }
            else
            {
                var lifecycle = hal.Shell.Content.GetByRole(AriaRole.Region, new() { Name = "Lifecycle in this tenant", Exact = true });
                await Expect(lifecycle).ToBeVisibleAsync(new() { Timeout = LoadMs });
                var enable = lifecycle.GetByRole(AriaRole.Button, new() { Name = "Enable", Exact = true });
                if (await enable.CountAsync() > 0)
                {
                    await enable.ClickAsync();
                    await hal.Page.GetByRole(AriaRole.Dialog).GetByRole(AriaRole.Button, new() { Name = "Enable", Exact = true }).ClickAsync();
                }

                await Expect(lifecycle).ToContainTextAsync("Enabled", new() { Timeout = AppReviewFlowPage.EnableTimeout });
            }

            await steps.ShotAsync(hal, "enabled", "The task board is installed and enabled in acme");
            Coverage.Hit("use-case:apps/tenant-install");

            await hal.Shell.GotoAsync($"{root}/apps");
            await hal.Shell.ExpectHeadingAsync("Apps");
            var installed = hal.Shell.Content.GetByRole(AriaRole.Region, new() { Name = $"Installed in tenant {acme}", Exact = true });
            await Expect(installed.Locator($"[data-lt-installed-app='{Apps.TaskBoard}']")).ToHaveTextAsync(TaskBoard, new() { Timeout = LoadMs });
            await steps.ShotAsync(hal, "apps", "hal's /t/acme/apps lists what is installed in tenant acme: the task board");
            Coverage.Hit("route:/t/{tenant}/apps");

            await hal.Shell.GotoAsync($"{root}/apps/catalogue");
            await Expect(hal.Page).ToHaveURLAsync(new Regex($"/t/{acme}/apps/catalogue(\\?|$)"));
            await Expect(hal.Shell.Content.GetByRole(AriaRole.Status).Filter(new() { HasTextRegex = new Regex(@"\d+ sources?, \d+\+? apps?") })).ToBeVisibleAsync(new() { Timeout = LoadMs });
            await steps.ShotAsync(hal, "catalogue", "The catalogue, rooted in acme");
            Coverage.Hit("route:/t/{tenant}/apps/catalogue");

            var halReview = new AppReviewFlowPage(hal.Shell);
            await hal.Shell.GotoAsync($"{root}/apps/catalogue/{Apps.SamplesSource}/{Apps.TaskBoard}");
            await hal.Shell.ExpectHeadingAsync(TaskBoard);
            await halReview.ExpectReviewAsync();
            await Expect(halReview.Lede).ToContainTextAsync(AppReviewFlowPage.Tenanted("v1.0.0 is installed", ", from "));
            await steps.ShotAsync(hal, "review", "The review page says v1.0.0 is installed in tenant acme");
            Coverage.Hit("route:/t/{tenant}/apps/catalogue/{p2}/{p3}");

            var halSections = new AppSectionsPage(hal.Shell);
            await hal.Shell.GotoAsync($"{root}/apps/{Apps.TaskBoard}/overview");
            await halSections.ExpectSectionAsync(Apps.TaskBoard, TaskBoard, "overview");
            await steps.ShotAsync(hal, "overview", "The task board's Overview under /t/acme");
            foreach (var tab in new[] { "Trees", "Consent", "Tools", "Subscriptions", "Replication" })
            {
                await halSections.ChooseTabAsync(Apps.TaskBoard, TaskBoard, tab);
                await Expect(hal.Page).ToHaveURLAsync(new Regex($"/t/{acme}/apps/{Apps.TaskBoard}/{tab.ToLowerInvariant()}$"));
                await steps.ShotAsync(tab.ToLowerInvariant(), $"The task board's {tab} tab, still rooted in acme");
            }

            Coverage.Hit("route:/t/{tenant}/apps/{p1}/{p2?}/{p3?}/{p4?}/{p5?}/{p6?}");
        });

        await steps.RunAsync(2, "Schema: acme's directory and its inventory's workspace", async () =>
        {
            var schema = new SchemaAreaPage(shell);
            await shell.GotoAsync($"{root}/schema");
            await shell.ExpectHeadingAsync("Schema");
            await schema.ShowAllTreesAsync(inventory);
            await Expect(schema.DirectoryRow(inventory)).ToHaveCountAsync(1, new() { Timeout = LoadMs });
            await steps.ShotAsync("directory", "/t/acme/schema lists acme's trees by acme's names");
            Coverage.Hit("route:/t/{tenant}/schema");

            await schema.OpenTreeFromDirectoryAsync(inventory);
            await Expect(ada.Page).ToHaveURLAsync(new Regex($"/t/{acme}/schema/{inventory}(\\?|$)"));
            await steps.ShotAsync("policy", "acme-inventory's schema workspace on its Policy tab");
            foreach (var (title, query) in new[] { ("Versions", "versions"), ("Compliance", "compliance"), ("Remediation", "remediation"), ("Dead letters", "dead-letters") })
            {
                await schema.SelectTabAsync(title, query);
                await steps.ShotAsync(query, $"The {title} tab of acme-inventory");
            }

            Coverage.Hit("route:/t/{tenant}/schema/{p1}/{p2?}/{p3?}/{p4?}/{p5?}/{p6?}");
        });

        await steps.RunAsync(3, "Replication: acme's area, its enrolled trees and one tree", async () =>
        {
            await shell.GotoAsync($"{root}/replication");
            await shell.ExpectHeadingAsync("Replication");
            await steps.ShotAsync("area", "/t/acme/replication: the links ada may see");
            Coverage.Hit("route:/t/{tenant}/replication");

            await shell.GotoAsync($"{root}/replication/trees");
            var trees = new ReplicationTreesScreen(shell);
            await trees.ExpectLoadedAsync();
            await Expect(ada.Page).ToHaveURLAsync(new Regex($"/t/{acme}/replication/trees(\\?|$)"));
            Coverage.Hit("route:/t/{tenant}/replication/trees");

            // Enrolling a tree nobody has enrolled needs Replication over every acme tree,
            // which only the platform holds (ada's grant names trees), so hal enrols it.
            // Enrolling is idempotent server-side: a repeat reports "already enabled", so the
            // walk needs no racy pre-check of the table before it opens the dialog.
            await hal.Shell.GotoAsync($"{root}/replication/trees");
            var halTrees = new ReplicationTreesScreen(hal.Shell);
            await halTrees.ExpectLoadedAsync();
            await halTrees.OpenEnableAsync();
            Assert.That(await halTrees.NameTreeAsync(inventory), Is.True, "acme's tree picker offers acme-inventory by acme's name");
            await halTrees.ChooseMergeModeAsync(ReplicationMergeMode);
            await steps.ShotAsync(hal, "enable", "hal enrols acme-inventory under /t/acme, named as acme names it");
            await halTrees.EnableButton.ClickAsync();
            await Expect(halTrees.EnableDialog).ToBeHiddenAsync(new() { Timeout = LoadMs });
            await Expect(hal.Shell.Toasts.Filter(new() { HasTextRegex = new Regex($"^Replication (was already )?enabled for {Regex.Escape(inventory)} \\({Regex.Escape(ReplicationMergeMode)}\\)\\.") })).ToBeVisibleAsync();

            await shell.GotoAsync($"{root}/replication/trees");
            await trees.ExpectLoadedAsync();
            var row = trees.Row(inventory, await shell.IsCompactAsync());
            await Expect(row).ToContainTextAsync("Enabled", new() { Timeout = LoadMs });
            await steps.ShotAsync("trees", "The enrolled trees, confined to acme and named by acme's names");
            Coverage.Hit("use-case:replication/enrol");

            await shell.GotoAsync($"{root}/replication/trees/{inventory}");
            await new ReplicationTreeScreen(shell).ExpectLoadedAsync(inventory);
            await steps.ShotAsync("tree", "acme-inventory's replication page, by acme's name");
            Coverage.Hit("route:/t/{tenant}/replication/trees/{p1}/{p2?}/{p3?}/{p4?}/{p5?}/{p6?}");
        });

        await steps.RunAsync(4, "Backups: ada captures acme-inv-1, and sees only acme's backups", async () =>
        {
            var backups = new BackupsAreaPage(ada);
            await shell.GotoAsync($"{root}/backups");
            await backups.ExpectCatalogueAsync();
            Coverage.Hit("route:/t/{tenant}/backups");

            string id;
            await shell.GotoAsync($"{root}/backups?name={Uri.EscapeDataString(Names.Backups.AcmeInv1)}");
            await backups.ExpectCatalogueAsync();
            var existing = backups.Row(Names.Backups.AcmeInv1);
            var listed = content.Locator("tr.lt-table__row, li.lt-table-list__row").Or(backups.NoBackupsYet).Or(content.GetByText("No backup matches", new() { Exact = false }));
            await Expect(listed.First).ToBeVisibleAsync(new() { Timeout = LoadMs });
            if (await existing.CountAsync() == 0)
            {
                await shell.GotoAsync($"{root}/backups/new");
                await Expect(ada.Page).ToHaveURLAsync(new Regex($"/t/{acme}/backups/new(\\?|$)"));
                await steps.ShotAsync("new", "/t/acme/backups/new: the capture form");
                Coverage.Hit("route:/t/{tenant}/backups/new");
                await backups.FillCaptureAsync("Full", Names.Backups.AcmeInv1, inventory);
                await backups.SubmitCaptureAsync(inventory);
                await Expect(ada.Page).ToHaveURLAsync(new Regex($"/t/{acme}/backups/operations/[^/?]+$"));
                Coverage.Hit("route:/t/{tenant}/backups/operations/{p1}");
                id = await backups.CapturedBackupIdAsync();
                await steps.ShotAsync("captured", "The capture of acme-inventory succeeded");
            }
            else
            {
                await backups.OpenBackupFromCatalogueAsync(Names.Backups.AcmeInv1);
                id = Uri.UnescapeDataString(new Uri(ada.Page.Url).AbsolutePath.TrimEnd('/').Split('/')[^1]);
            }

            await shell.GotoAsync($"{root}/backups");
            await backups.ExpectCatalogueAsync();
            await Expect(backups.Row(Names.Backups.AcmeInv1)).ToHaveCountAsync(1, new() { Timeout = LoadMs });
            var rows = content.Locator("tr.lt-table__row, li.lt-table-list__row");
            foreach (var text in await rows.AllInnerTextsAsync())
            {
                Assert.That(text, Does.Contain("acme-"), "the catalogue under /t/acme lists only acme's backups");
            }

            await steps.ShotAsync("catalogue", "/t/acme/backups lists acme's backups and no other tenant's");
            Coverage.Hit("use-case:tenancy/what-is-scoped");

            await backups.OpenBackupFromCatalogueAsync(Names.Backups.AcmeInv1);
            await Expect(ada.Page).ToHaveURLAsync(new Regex($"/t/{acme}/backups/{Regex.Escape(Uri.EscapeDataString(id))}(\\?|$)"));
            await steps.ShotAsync("backup", "acme-inv-1, opened from the catalogue");
            Coverage.Hit("route:/t/{tenant}/backups/{p1}");

            await shell.GotoAsync($"{root}/backups");
            await backups.ExpectCatalogueAsync();
            await backups.GoToAsync("Schedules", "Schedules");
            await Expect(ada.Page).ToHaveURLAsync(new Regex($"/t/{acme}/backups/schedules"));
            await steps.ShotAsync("schedules", "Backup schedules under /t/acme");
            Coverage.Hit("route:/t/{tenant}/backups/schedules");

            await backups.GoToAsync("Health", "Health");
            await Expect(ada.Page).ToHaveURLAsync(new Regex($"/t/{acme}/backups/health"));
            await steps.ShotAsync("health", "Backup health under /t/acme");
            Coverage.Hit("route:/t/{tenant}/backups/health");

            await backups.GoToAsync("Maintenance", "Maintenance");
            await Expect(ada.Page).ToHaveURLAsync(new Regex($"/t/{acme}/backups/maintenance"));
            await steps.ShotAsync("maintenance", "Backup maintenance under /t/acme");
            Coverage.Hit("route:/t/{tenant}/backups/maintenance");

            context.Record(StoryKeys.Backup(Names.Backups.AcmeInv1), id);
        });

        await steps.RunAsync(5, "Telemetry: for tenant acme, through ada's tenant-scoped grant", async () =>
        {
            await shell.GotoAsync($"{root}/telemetry");
            await Expect(shell.Heading).ToHaveTextAsync("Telemetry");
            await Expect(content).ToContainTextAsync($"For tenant {acme}", new() { Timeout = LoadMs });
            await steps.ShotAsync("boards", "/t/acme/telemetry: the boards, for tenant acme");
            Coverage.Hit("route:/t/{tenant}/telemetry");
            Coverage.Hit("use-case:access/tenant-telemetry-rule");

            await content.GetByRole(AriaRole.Link, new() { Name = "Throughput", Exact = true }).ClickAsync();
            await Expect(shell.Heading).ToHaveTextAsync("Throughput");
            await Expect(ada.Page).ToHaveURLAsync(new Regex($"/t/{acme}/telemetry/throughput(\\?|$)"));
            await Expect(content.Locator(".lt-telemetry-board").First).ToBeVisibleAsync(new() { Timeout = LoadMs });
            await steps.ShotAsync("throughput", "The Throughput board, drawn from acme's telemetry only");
            Coverage.Hit("route:/t/{tenant}/telemetry/{p1}");
        });

        await steps.RunAsync(6, "Data and Cluster: acme-inventory's tabs, tools and lifecycle", async () =>
        {
            await shell.GotoAsync($"{root}/data/{inventory}");
            await Expect(shell.Heading).ToHaveTextAsync(inventory, new() { Timeout = LoadMs });
            await steps.ShotAsync("data", "/t/acme/data/acme-inventory: the tree by acme's name");

            await shell.GotoAsync($"{root}/data/{inventory}?tab=views");
            await Expect(content.GetByRole(AriaRole.Tab, new() { Name = "Views", Selected = true })).ToHaveCountAsync(1, new() { Timeout = LoadMs });
            await steps.ShotAsync("views", "Its Views tab");
            Coverage.Hit("route:/t/{tenant}/data/{p1}/{p2?}/{p3?}/{p4?}/{p5?}/{p6?}");

            foreach (var tab in new[] { "configuration", "lifecycle" })
            {
                await shell.GotoAsync($"{root}/cluster/trees/{inventory}?tab={tab}");
                await Expect(shell.Heading).ToHaveTextAsync(inventory, new() { Timeout = LoadMs });
                var title = char.ToUpperInvariant(tab[0]) + tab[1..];
                await Expect(content.GetByRole(AriaRole.Tab, new() { Name = title, Selected = true })).ToHaveCountAsync(1);
                await steps.ShotAsync(tab, $"The tree's {title} tab under /t/acme/cluster");
            }

            await shell.GotoAsync($"{root}/cluster/trees/{inventory}/tools");
            await Expect(shell.Heading).ToHaveTextAsync($"Admin tools {inventory}", new() { Timeout = LoadMs });
            await steps.ShotAsync("tools", "The tree's admin tools under /t/acme/cluster");
            Coverage.Hit("route:/t/{tenant}/cluster/{p1}/{p2?}/{p3?}/{p4?}/{p5?}/{p6?}/{p7?}/{p8?}");
            Coverage.Hit("use-case:tenancy/every-call-carries-the-tenant");
            Coverage.Hit("use-case:shell/route-inventory");
        });
    }
}
