using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Cast;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Estate;
using Orleans.Lattice.Explorer.EndToEnd.Tests.FeatureCoverage;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.A7;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Story;
using static Microsoft.Playwright.Assertions;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Contoso;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.C3;

/// <summary>C3.5 to C3.7: replication, schedules, the baseline and a storage-side deletion.</summary>
public sealed partial class OffboardingJourney
{
    /// <summary>
    /// C3.5: olivia disables <c>factory-orders</c>' replication from the west console, then checks
    /// the east console. A runtime enrolment change is authored into the replicated
    /// replication-config tree, so the west disable converges to east without a second disable.
    /// </summary>
    private static async Task DisableReplicationAsync(ChapterContext context, PersonaSession olivia)
    {
        using var step = C3Step.Begin(5, "olivia disables factory-orders' replication and sees it converge to east");
        await DisableReplicationOnAsync(step, olivia, JourneyEstate.West);
        Coverage.Hit("use-case:replication/disable");

        await using var oliviaEast = await context.Estate.SignInAsAsync(Personas.Olivia, region: JourneyEstate.East);
        var tree = Names.Trees.FactoryOrders;
        // The trees page reads the replication config once when it loads and never re-queries, so
        // a page that loaded before west's disable shipped stays on "Disable" however long it is
        // watched. Reload until east shows the converged state, within the panel bound overall.
        var eastCompact = await oliviaEast.Shell.IsCompactAsync();
        var convergedBy = DateTime.UtcNow + PanelSettled.Bound;
        while (true)
        {
            await oliviaEast.Shell.GotoAsync("/replication/trees");
            try
            {
                var enable = await ReplicationActionAsync(oliviaEast, eastCompact, $"Enable replication for {tree}");
                await enable.WaitForAsync(new() { Timeout = 15_000 });
                break;
            }
            catch (TimeoutException)
            {
                Assert.That(DateTime.UtcNow, Is.LessThan(convergedBy), $"east's replication trees page shows {tree} disabled once west's disable converges");
            }
        }
        await step.ShotAsync(oliviaEast, $"{JourneyEstate.East}-disabled", "factory-orders' replication is disabled in east too: the change converged from west");
        step.Complete();
    }

    private static async Task DisableReplicationOnAsync(C3Step step, PersonaSession olivia, string region)
    {
        var tree = Names.Trees.FactoryOrders;
        await olivia.Shell.GotoAsync("/replication/trees");
        var compact = await olivia.Shell.IsCompactAsync();
        var disable = await ReplicationActionAsync(olivia, compact, $"Disable replication for {tree}");
        await Expect(disable).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(olivia, $"{region}-replicated", $"Replication in {region}: factory-orders is enrolled and enabled");

        await disable.ClickAsync();
        var confirm = new ConfirmDialog(olivia.Page, "Disable replication");
        await confirm.TypeAsync(tree);
        await step.ShotAsync(olivia, $"{region}-confirm-disable", $"Disable replication in {region}: new changes stop shipping; data on peers is kept; olivia types factory-orders");
        await confirm.ConfirmAsync("Disable replication");
        await Expect(olivia.Shell.Toasts.Filter(new() { HasTextRegex = new Regex($"^Replication (was already )?disabled for {Regex.Escape(tree)}\\.$") })).ToHaveCountAsync(1, new() { Timeout = PanelSettled.BoundMs });
        if (compact)
        {
            // The detail sheet the Disable came from may still be open over the list.
            var sheets = olivia.Page.GetByRole(AriaRole.Dialog);
            if (await sheets.CountAsync() > 0)
            {
                await ReplicationTables.CloseDetailAsync(sheets.First);
            }

            await Expect(ReplicationTables.CompactRow(olivia.Shell.Content, tree)).ToContainTextAsync("Disabled", new() { Timeout = PanelSettled.BoundMs });
        }

        var enable = await ReplicationActionAsync(olivia, compact, $"Enable replication for {tree}");
        await Expect(enable).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(olivia, $"{region}-disabled", $"factory-orders' replication is disabled in {region}");
    }

    /// <summary>
    /// The replication trees page's action button for <c>factory-orders</c>: in the table row at
    /// the desktop width, or in the compact row's detail sheet, which this opens.
    /// </summary>
    private static async Task<ILocator> ReplicationActionAsync(PersonaSession persona, bool compact, string name)
    {
        if (!compact)
        {
            return persona.Shell.Content.GetByRole(AriaRole.Button, new() { Name = name, Exact = true });
        }

        var row = ReplicationTables.CompactRow(persona.Shell.Content, Names.Trees.FactoryOrders);
        await Expect(row).ToHaveCountAsync(1, new() { Timeout = PanelSettled.BoundMs });
        var sheet = await ReplicationTables.OpenDetailAsync(row);
        return sheet.GetByRole(AriaRole.Button, new() { Name = name, Exact = true }).First;
    }

    /// <summary>
    /// C3.6: olivia cancels every schedule on <c>factory-telemetry</c> and <c>factory-lines</c>,
    /// then deletes <c>orders-baseline</c>, typing its name.
    /// </summary>
    private static async Task CancelSchedulesAndDeleteBaselineAsync(PersonaSession olivia)
    {
        using var step = C3Step.Begin(6, "olivia cancels the telemetry and lines schedules and deletes orders-baseline");
        await CancelSchedulesAsync(step, olivia, Names.Trees.FactoryTelemetry, "telemetry");
        await CancelSchedulesAsync(step, olivia, Names.Trees.FactoryLines, "lines");
        Coverage.Hit("use-case:backups/schedule-cancel");

        var baseline = Names.Backups.OrdersBaseline;
        await olivia.Shell.GotoAsync($"/backups?tree={Names.Trees.FactoryOrders}&name={baseline}");
        var compact = await olivia.Shell.IsCompactAsync();
        var link = CatalogueEntry(olivia, baseline, compact);
        await Expect(link.First).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        if (compact)
        {
            await Journeys.A7.ReplicationTables.FollowAsync(link, "Open backup");
        }
        else
        {
            await link.ClickAsync();
        }

        await olivia.Shell.ExpectHeadingAsync(baseline);
        await olivia.Shell.Content.GetByRole(AriaRole.Button, new() { Name = "Delete backup...", Exact = true }).ClickAsync();
        var confirm = new ConfirmDialog(olivia.Page, "Delete this backup?");
        await confirm.TypeAsync(baseline);
        await step.ShotAsync(olivia, "confirm-delete-baseline", "Delete this backup?: it leaves the catalogue and the store; olivia types orders-baseline");
        await confirm.ConfirmAsync("Delete");
        await Expect(olivia.Shell.Toasts.Filter(new() { HasText = $"Deleted backup {baseline}." })).ToHaveCountAsync(1, new() { Timeout = PanelSettled.BoundMs });
        await olivia.Shell.GotoAsync($"/backups?tree={Names.Trees.FactoryOrders}&name={baseline}");
        await Expect(olivia.Shell.Heading).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await Expect(CatalogueEntry(olivia, baseline, compact)).ToHaveCountAsync(0, new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(olivia, "baseline-deleted", "orders-baseline is no longer in the catalogue");
        Coverage.Hit("use-case:backups/delete");
        step.Complete();
    }

    private static async Task CancelSchedulesAsync(C3Step step, PersonaSession olivia, string tree, string label)
    {
        await olivia.Shell.GotoAsync($"/backups/schedules?tree={tree}");
        var compact = await olivia.Shell.IsCompactAsync();
        var table = compact
            ? olivia.Shell.Content.GetByRole(AriaRole.Region, new() { Name = "The tree's schedules" }).And(olivia.Page.Locator(".lt-table-list"))
            : olivia.Shell.Content.GetByRole(AriaRole.Table, new() { Name = "The tree's schedules" });
        await Expect(table).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });

        // At compact width a registered schedule's Cancel is its detail sheet's action, so the
        // registered rows are counted by their status pill instead.
        var cancel = compact
            ? table.Locator("li.lt-table-list__row").Filter(new() { Has = olivia.Page.GetByText("Registered", new() { Exact = true }) })
            : table.GetByRole(AriaRole.Button, new() { NameRegex = new Regex("^Cancel schedule, (full|incremental)$") });
        await Expect(cancel.First).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(olivia, $"{label}-schedules", $"Schedules of {tree}: a schedule is registered");

        var first = true;
        while (await cancel.CountAsync() > 0)
        {
            var registered = await cancel.CountAsync();
            ILocator? sheet = null;
            if (compact)
            {
                sheet = await Journeys.A7.ReplicationTables.OpenDetailAsync(cancel.First);
                await sheet.Locator(".lt-dialog__actions").GetByRole(AriaRole.Button, new() { Name = "Cancel schedule", Exact = true }).First.ClickAsync();
            }
            else
            {
                await cancel.First.ClickAsync();
            }

            var dialog = olivia.Page.GetByRole(AriaRole.Alertdialog, new() { Name = "Cancel this schedule?" });
            await Expect(dialog).ToContainTextAsync(tree);
            if (first)
            {
                await step.ShotAsync(olivia, $"{label}-confirm-cancel", $"Cancel this schedule?: the schedule of {tree} stops; its backups are kept");
                first = false;
            }

            await dialog.GetByRole(AriaRole.Button, new() { Name = "Cancel schedule", Exact = true }).ClickAsync();
            await Expect(olivia.Shell.Content.GetByRole(AriaRole.Status).Filter(new() { HasTextRegex = new Regex("^Cancelled the (full|incremental) schedule\\.$") })).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
            if (sheet is not null && await sheet.IsVisibleAsync())
            {
                await Journeys.A7.ReplicationTables.CloseDetailAsync(sheet);
            }

            await Expect(cancel).ToHaveCountAsync(registered - 1, new() { Timeout = PanelSettled.BoundMs });
        }

        await Expect(table.GetByText("Registered", new() { Exact = true })).ToHaveCountAsync(0, new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(olivia, $"{label}-no-schedule", $"{tree} has no schedule left");
    }

    /// <summary>
    /// C3.7: off-UI, the backup store loses <c>lines-full</c>'s manifest (the harness, as the
    /// storage incident). olivia's catalogue check finds the orphan row, she removes it, and a
    /// re-check is clean.
    /// </summary>
    private static async Task ReconcileStorageDeletionAsync(ChapterContext context, PersonaSession olivia)
    {
        using var step = C3Step.Begin(7, "A storage-side deletion is found by the catalogue check, removed, and re-checked clean");
        var linesFull = await ContractCalls.FindBackupAsync(ContractFacades.Of(context).Backup, Names.Backups.LinesFull, Names.Trees.FactoryLines)
            ?? throw new InvalidOperationException($"{Names.Backups.LinesFull} is not catalogued: C3 consumes A10's produces.");
        await context.Estate.DeleteBackupArtifactAsync(linesFull.Id);

        // Check catalogue and Remove orphan rows each open the scrub's operation page
        // (/backups/operations/{id}); the maintenance page's last-run link is read after
        // the scrub has finished and olivia is back on /backups/maintenance.
        var lastRun = olivia.Shell.Content.Locator("section[aria-labelledby=lt-backups-scrub-title] .lt-backups-last-run a.lt-backups-link");
        var check = olivia.Shell.Content.GetByRole(AriaRole.Button, new() { Name = "Check catalogue", Exact = true });

        await OpenMaintenanceAsync(olivia);
        await check.ClickAsync();
        await AwaitScrubAsync(olivia);
        await OpenMaintenanceAsync(olivia);
        await Expect(lastRun).ToHaveTextAsync(new Regex(@"^Found \d+ orphan rows?\."), new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(olivia, "orphan-found", "Check catalogue finds the orphan row lines-full left behind");

        await olivia.Shell.Content.GetByRole(AriaRole.Button, new() { Name = "Remove orphan rows...", Exact = true }).ClickAsync();
        var confirm = new ConfirmDialog(olivia.Page, "Remove orphan rows?");
        await confirm.TypeAsync("backup catalogue");
        await step.ShotAsync(olivia, "confirm-remove-orphans", "Remove orphan rows?: the store is untouched; olivia types backup catalogue");
        await confirm.ConfirmAsync("Remove");
        await AwaitScrubAsync(olivia);
        await OpenMaintenanceAsync(olivia);
        await Expect(lastRun).ToHaveTextAsync(new Regex(@"^Removed \d+ orphan rows? from the catalogue\.$"), new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(olivia, "orphans-removed", "The orphan row is removed from the catalogue");

        await check.ClickAsync();
        await AwaitScrubAsync(olivia);
        await OpenMaintenanceAsync(olivia);
        await Expect(lastRun).ToHaveTextAsync("Every catalogue row has its backup in the store.", new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(olivia, "recheck-clean", "A re-check is clean: every catalogue row has its backup in the store");
        step.Complete();
    }

    private static async Task OpenMaintenanceAsync(PersonaSession olivia)
    {
        await olivia.Shell.GotoAsync("/backups/maintenance");
        await olivia.Shell.ExpectHeadingAsync("Maintenance");
    }

    private static async Task AwaitScrubAsync(PersonaSession olivia)
    {
        // The button first opens the circuit's staged operation (a numeric id), which
        // succeeds as soon as the scrub is handed to the cluster and then redirects to
        // the cluster's operation. Only the cluster operation's Succeeded means the
        // scrub has finished, so wait for the redirect before reading the state.
        await Expect(olivia.Page).ToHaveURLAsync(new Regex(@"/backups/operations/(?!\d+$)[^/?#]+$"), new() { Timeout = PanelSettled.BoundMs });
        await Expect(olivia.Shell.Content.Locator(".lt-operation-progress").First)
            .ToHaveAttributeAsync("data-lt-operation-state", "Succeeded", new() { Timeout = (float)OperationPatience.TotalMilliseconds });
    }

    /// <summary>A listed entry named <paramref name="name"/>: its row link, or its compact row, which carries no link.</summary>
    private static ILocator CatalogueEntry(PersonaSession olivia, string name, bool compact) => compact
        ? Journeys.A7.ReplicationTables.CompactRow(olivia.Shell.Content, name)
        : olivia.Shell.Content.GetByRole(AriaRole.Link, new() { Name = name, Exact = true });
}
