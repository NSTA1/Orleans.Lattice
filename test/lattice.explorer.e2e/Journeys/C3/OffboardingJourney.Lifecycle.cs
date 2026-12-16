using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.FeatureCoverage;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;
using static Microsoft.Playwright.Assertions;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Contoso;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.C3;

/// <summary>C3.8 and C3.9: the snapshot trees are purged, and the status view is rebuilt, stopped and dropped.</summary>
public sealed partial class OffboardingJourney
{
    private static readonly string[] SnapshotTrees =
        [Names.Trees.FactoryOrdersSnapshot, Names.Trees.TelemetrySnapOnline, Names.Trees.LinesSnapOffline];

    /// <summary>
    /// C3.8: from each snapshot tree's Lifecycle tab olivia deletes it and then purges it at
    /// once; the purge's progress reaches every shard, and the trees leave Data.
    /// </summary>
    private static async Task PurgeSnapshotTreesAsync(PersonaSession olivia)
    {
        using var step = C3Step.Begin(8, "olivia deletes and purges the three snapshot trees");
        var content = olivia.Shell.Content;
        var first = true;
        foreach (var tree in SnapshotTrees)
        {
            await olivia.Shell.GotoAsync($"/cluster/trees/{tree}");
            await olivia.Shell.ExpectHeadingAsync(tree);
            await content.GetByRole(AriaRole.Tab, new() { Name = "Lifecycle", Exact = true }).ClickAsync();
            var delete = content.GetByRole(AriaRole.Button, new() { Name = "Delete tree...", Exact = true });
            await Expect(delete).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
            if (first)
            {
                await step.ShotAsync(olivia, "lifecycle", $"{tree}'s Lifecycle tab: the tree is live");
            }

            await delete.ClickAsync();
            var confirmDelete = new ConfirmDialog(olivia.Page, "Delete tree");
            await confirmDelete.TypeAsync(tree);
            if (first)
            {
                await step.ShotAsync(olivia, "confirm-delete", $"Delete {tree}: olivia types its name");
            }

            await confirmDelete.ConfirmAsync("Delete");
            await Expect(olivia.Shell.Toasts.Filter(new() { HasText = "Tree deleted." }).First).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
            var purge = content.GetByRole(AriaRole.Button, new() { Name = "Purge now...", Exact = true });
            await Expect(purge).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
            if (first)
            {
                await step.ShotAsync(olivia, "deleted", $"{tree} is soft-deleted and still recoverable; Purge now... is offered");
            }

            await purge.ClickAsync();
            var confirmPurge = new ConfirmDialog(olivia.Page, "Purge tree");
            await confirmPurge.TypeAsync(tree);
            if (first)
            {
                await step.ShotAsync(olivia, "confirm-purge", $"Purge {tree}: irreversible; olivia types its name");
            }

            await confirmPurge.ConfirmAsync("Purge");
            var bar = content.GetByRole(AriaRole.Progressbar, new() { Name = "Purge progress" });
            await Expect(bar).ToHaveAttributeAsync("aria-valuenow", "100", new() { Timeout = (float)OperationPatience.TotalMilliseconds });
            await Expect(content.Locator(".lt-progress__detail")).ToHaveTextAsync(new Regex(@"^(\d+) of \1 shards? purged\.$"), new() { Timeout = PanelSettled.BoundMs });
            await Expect(purge).ToHaveCountAsync(0, new() { Timeout = PanelSettled.BoundMs });

            // The bar reaches 100 when the shard walk ends, but the purge is not final until its
            // registry entry is removed; until then State reads "Purging" and Data still lists it.
            var state = content.Locator(".lt-dl__row").Filter(new() { Has = olivia.Page.Locator("dt.lt-dl__term", new() { HasTextRegex = new Regex("^State$") }) }).Locator("dd");
            await Expect(state).ToHaveTextAsync("Purged", new() { Timeout = (float)OperationPatience.TotalMilliseconds });
            await step.ShotAsync(olivia, $"purged-{tree}", $"{tree} is purged: every shard accounted for, and it cannot be recovered");
            first = false;
        }

        await olivia.Shell.GotoAsync("/data");
        await Expect(olivia.Shell.Content.GetByRole(AriaRole.Link, new() { Name = Names.Trees.FactoryOrders, Exact = true }).First).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        foreach (var tree in SnapshotTrees)
        {
            await Expect(olivia.Shell.Content.GetByRole(AriaRole.Link, new() { Name = tree, Exact = true })).ToHaveCountAsync(0, new() { Timeout = PanelSettled.BoundMs });
        }

        await step.ShotAsync(olivia, "data-without-snapshots", "Data lists none of the purged snapshot trees");
        Coverage.Hit("use-case:cluster/purge");
        step.Complete();
    }

    /// <summary>
    /// C3.9: on <c>factory-orders</c>' Views tab olivia rebuilds <c>orders-by-status</c>, stops the
    /// rebuild while it runs, and then drops it and <c>orders-history</c> (G5, #5369).
    /// </summary>
    private static async Task RebuildStopAndDropViewAsync(PersonaSession olivia)
    {
        using var step = C3Step.Begin(9, "olivia rebuilds orders-by-status, stops the rebuild, and drops both views");
        var view = Names.Views.OrdersByStatus;
        var content = olivia.Shell.Content;
        await olivia.Shell.GotoAsync($"/data/{Names.Trees.FactoryOrders}?tab=views");
        var compact = await olivia.Shell.IsCompactAsync();
        ILocator ViewRow(string name) => compact
            ? Journeys.A7.ReplicationTables.CompactRow(content, name)
            : content.Locator("tbody tr").Filter(new() { HasText = name });

        // At compact width a view's actions are its detail sheet's: the sheet is opened for the
        // action and closed again once the confirmation it raises has been answered.
        ILocator? sheet = null;
        async Task<ILocator> ActionAsync(string name, string action)
        {
            if (!compact)
            {
                return ViewRow(name).GetByRole(AriaRole.Button, new() { Name = action, Exact = true });
            }

            sheet = await Journeys.A7.ReplicationTables.OpenDetailAsync(ViewRow(name));
            return sheet.Locator(".lt-dialog__actions").GetByRole(AriaRole.Button, new() { Name = action, Exact = true }).First;
        }

        async Task CloseSheetAsync()
        {
            if (sheet is not null && await sheet.IsVisibleAsync())
            {
                await Journeys.A7.ReplicationTables.CloseDetailAsync(sheet);
            }

            sheet = null;
        }

        var row = ViewRow(view);
        await Expect(row).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(olivia, "views-tab", "factory-orders' Views tab lists orders-by-status");

        await (await ActionAsync(view, "Rebuild")).ClickAsync();
        var confirmRebuild = new ConfirmDialog(olivia.Page, "Rebuild this view?");
        await confirmRebuild.TypeAsync(view);
        await step.ShotAsync(olivia, "confirm-rebuild", "Rebuild this view?: a new generation is built from every source key; olivia types its name");
        await confirmRebuild.ConfirmAsync("Rebuild");
        await CloseSheetAsync();

        var progress = content.Locator("[data-lt-data-operation]");
        var stop = progress.GetByRole(AriaRole.Button, new() { Name = "Stop", Exact = true });
        await Expect(progress).ToContainTextAsync($"Rebuilding {view}", new() { Timeout = PanelSettled.BoundMs });
        await Expect(stop).ToBeEnabledAsync(new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(olivia, "rebuilding", "The rebuild runs on the cluster as a tracked operation, with Stop");
        await stop.ClickAsync();
        await Expect(olivia.Shell.Toasts.Filter(new() { HasText = $"Stopped the rebuild of {view}." })).ToHaveCountAsync(1, new() { Timeout = (float)OperationPatience.TotalMilliseconds });
        await step.ShotAsync(olivia, "rebuild-stopped", "olivia stops the rebuild; the view keeps its current generation");

        var drop = await ActionAsync(view, "Drop view...");
        await Expect(drop).ToBeEnabledAsync(new() { Timeout = PanelSettled.BoundMs });
        await drop.ClickAsync();
        var confirmDrop = new ConfirmDialog(olivia.Page, "Drop this view?");
        await confirmDrop.TypeAsync(view);
        await step.ShotAsync(olivia, "confirm-drop", "Drop this view?: its maintenance stops and every generation is deleted; the source is untouched");
        await confirmDrop.ConfirmAsync("Drop view");
        await Expect(olivia.Shell.Toasts.Filter(new() { HasText = $"Dropped view {view}." })).ToHaveCountAsync(1, new() { Timeout = PanelSettled.BoundMs });
        await CloseSheetAsync();
        await Expect(ViewRow(view)).ToHaveCountAsync(0, new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(olivia, "view-dropped", "orders-by-status is dropped: only orders-history remains over factory-orders");

        // The C3 outcome (C3Contract) drops orders-history too, so no view outlives the offboarding.
        var history = Names.Views.OrdersHistory;
        var historyRow = ViewRow(history);
        var dropHistory = await ActionAsync(history, "Drop view...");
        await Expect(dropHistory).ToBeEnabledAsync(new() { Timeout = PanelSettled.BoundMs });
        await dropHistory.ClickAsync();
        var confirmHistory = new ConfirmDialog(olivia.Page, "Drop this view?");
        await confirmHistory.TypeAsync(history);
        await confirmHistory.ConfirmAsync("Drop view");
        await Expect(olivia.Shell.Toasts.Filter(new() { HasText = $"Dropped view {history}." })).ToHaveCountAsync(1, new() { Timeout = PanelSettled.BoundMs });
        await CloseSheetAsync();
        await Expect(historyRow).ToHaveCountAsync(0, new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(olivia, "history-dropped", "orders-history is dropped: factory-orders has no view");
        Coverage.Hit("use-case:data/view-rebuild-stop-drop");
        step.Complete();
    }
}
