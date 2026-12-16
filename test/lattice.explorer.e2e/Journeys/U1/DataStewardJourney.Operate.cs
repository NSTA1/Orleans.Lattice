using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Api.TreeAdmin.Grpc;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;
using Orleans.Lattice.Explorer.EndToEnd.Tests.FeatureCoverage;
using static Microsoft.Playwright.Assertions;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Contoso;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.U1;

/// <summary>Steps 12 and 13: the view and the tag index over the orders, the metrics, and what is not hers to do.</summary>
public sealed partial class DataStewardJourney
{
    /// <summary>The status a tag index's keys are shown for.</summary>
    private const string ShippedTag = "shipped";

    /// <summary>
    /// Starts a tree-administration operation of <paramref name="kind"/> from the panel with
    /// <paramref name="start"/> and waits for the operation it created (one not listed before) to
    /// succeed, while it advances: it fails when the operation stalls for three minutes, ends other
    /// than Succeeded, or runs past fifteen minutes. A start the panel reports timed out under load
    /// is retried. The panel reports the outcome once the operation ends.
    /// </summary>
    private async Task StartAndWaitForOperationAsync(string kind, string what, Func<Task> start)
    {
        var admin = ContractFacades.Of(_context, Cast.Personas.Priya.Id).TreeAdmin;
        HashSet<string>? before = null;
        await ContractWait.UntilAsync($"priya's earlier {what} operations to be listed", async () => (before = await ListOperationIdsAsync(admin, kind)) is not null, PanelSettled.Bound);
        var timedOut = _priya.Shell.Toasts.Filter(new() { HasText = "did not answer in time" });
        string? operationId = null;
        const int attempts = 3;
        for (var attempt = 1; operationId is null; attempt++)
        {
            await start();

            // Under story load the start request itself can time out: the panel then toasts
            // "The cluster did not answer in time ... Try again" and no operation is listed. The
            // start may still have landed, so a newly listed operation is accepted either way.
            var deadline = DateTime.UtcNow + PanelSettled.Bound;
            var refused = false;
            while (operationId is null && DateTime.UtcNow < deadline)
            {
                operationId = (await ListOperationIdsAsync(admin, kind))?.FirstOrDefault(id => !before!.Contains(id));
                if (operationId is not null)
                {
                    break;
                }

                if (await timedOut.CountAsync() > 0)
                {
                    refused = true;
                    var text = (await timedOut.First.InnerTextAsync()).ReplaceLineEndings(" ");
                    TestContext.Progress.WriteLine($"[U1] Starting {what} timed out (attempt {attempt}): {text}");
                    await timedOut.First.GetByRole(AriaRole.Button, new() { Name = "Dismiss", Exact = true }).ClickAsync();
                    await Task.Delay(TimeSpan.FromSeconds(5));
                    operationId = (await ListOperationIdsAsync(admin, kind))?.FirstOrDefault(id => !before!.Contains(id));
                    break;
                }

                await Task.Delay(TimeSpan.FromSeconds(2));
            }

            if (operationId is null && (!refused || attempt >= attempts))
            {
                Assert.Fail(refused
                    ? $"Starting {what} timed out {attempts} times and no operation was listed."
                    : $"No {kind} operation was listed within {PanelSettled.Bound} of starting {what}, and the panel reported no failure.");
            }
        }

        await ContractWait.SucceededWhileAdvancingAsync(
            what,
            () => admin.GetTreeAdminOperationStatusAsync(operationId!),
            stall: TimeSpan.FromMinutes(3),
            ceiling: TimeSpan.FromMinutes(15));
    }

    private static async Task<HashSet<string>?> ListOperationIdsAsync(LatticeTreeAdminApiGrpcClient admin, string kind)
    {
        try
        {
            var page = await admin.ListTreeAdminOperationsAsync(new Api.Operations.LatticeOperationListRequest { PageSize = 100 });
            return page.Operations.Where(operation => operation.Kind == kind).Select(operation => operation.OperationId).ToHashSet(StringComparer.Ordinal);
        }
        catch (Exception exception) when (exception is not AssertionException)
        {
            TestContext.Progress.WriteLine($"[U1] Listing operations failed, retrying: {exception.Message}");
            return null;
        }
    }

    /// <summary>
    /// Waits for the open view entry to contain <paramref name="text"/>. The view materialises its
    /// source asynchronously, so when the panel does not show it the server decides: once the
    /// view's own tree holds it, the page is reloaded and the panel must show it; a view that still
    /// lacks it after <see cref="PanelSettled.Bound"/> fails the step.
    /// </summary>
    private async Task ViewEntryReflectsAsync(string view, string key, string text)
    {
        try
        {
            await Expect(_tree.EntryValue).ToContainTextAsync(text, new() { Timeout = 60_000 });
            return;
        }
        catch (PlaywrightException)
        {
        }

        var admin = ContractFacades.Of(_context);
        await ContractWait.UntilAsync($"the {view} view to hold {text} at {key}", async () =>
        {
            var status = await admin.TreeAdmin.GetViewStatusAsync(view);
            var value = await ContractCalls.GetAsync(admin.Data, status.ActiveTreeId, key);
            return value is not null && System.Text.Encoding.UTF8.GetString(value).Contains(text, StringComparison.Ordinal);
        }, PanelSettled.Bound);

        await _priya.Page.ReloadAsync();
        await _tree.ExpectEntryAsync(key);
        await Expect(_tree.EntryValue).ToContainTextAsync(text);
    }

    private async Task CheckViewsTagIndexesAndMetricsAsync()
    {
        var orders = Names.Trees.FactoryOrders;
        var view = Names.Views.OrdersByStatus;
        var content = _priya.Shell.Content;

        // The view over the orders reflects her fixes: order 50 shipped, order 101 never lost.
        await OpenViewEntryAsync(view, Names.Orders.Order50);
        await ViewEntryReflectsAsync(view, Names.Orders.Order50, "shipped");
        await OpenViewEntryAsync(view, Names.Orders.Order101);
        await Expect(_tree.EntryValue).ToContainTextAsync(StoryData.SeededStatus(101));
        await Expect(_tree.EntryValue).Not.ToContainTextAsync(StoryData.InvalidStatus);
        await CheckpointAsync("12", "view-reflects-fixes", "orders-by-status reflects her edits, and not the refused one");

        await _priya.Shell.GotoAsync($"/data/{orders}?tab=views");
        // A full navigation draws the tabs only once the tree's read ends, which a loaded estate holds past 5 s.
        await Expect(_tree.Tab("Views")).ToHaveAttributeAsync("aria-selected", "true", new() { Timeout = PanelSettled.BoundMs });
        var compact = await _priya.Shell.IsCompactAsync();
        var row = content.Locator("tbody tr.lt-table__row, li.lt-table-list__row").Filter(new() { HasText = view });

        // The reconcile runs on the cluster; the panel toasts once it ends. It can run for minutes,
        // so the wait follows the operation itself while it advances.
        ILocator? rowDialog = null;
        await StartAndWaitForOperationAsync(Api.TreeAdmin.TreeAdminOperationKinds.ViewReconcile, $"the reconcile of {view}", async () =>
        {
            // At compact widths a row carries no actions: they sit in the row's detail dialog.
            // The dialog's definition list repeats the Actions column, so act from its footer.
            rowDialog = compact ? await OpenCompactRowAsync(row, view) : null;
            var actions = rowDialog?.Locator(".lt-dialog__actions") ?? row;
            await actions.GetByRole(AriaRole.Button, new() { Name = "Reconcile", Exact = true }).ClickAsync();
            var confirm = await _tree.TypeConfirmationAsync("Reconcile this view?", view);
            await confirm.GetByRole(AriaRole.Button, new() { Name = "Reconcile", Exact = true }).ClickAsync();
        });
        await Expect(_priya.Shell.Toasts.Filter(new() { HasTextRegex = new Regex("^\\s*Reconciled " + Regex.Escape(view)) }))
            .Not.ToHaveCountAsync(0, new() { Timeout = PanelSettled.BoundMs });
        Coverage.Hit("tab:data/views");
        Coverage.Hit("use-case:data/view-reconcile");
        await CheckpointAsync("12", "view-reconciled", "Reconcile... runs on the cluster and reports its outcome");

        // The row's detail sheet outlives the confirmation and covers the tab strip; close it first.
        // The modal sheet sits above the toast layer, so the toasts are dismissed only once it is gone.
        if (rowDialog is not null && await rowDialog.IsVisibleAsync())
        {
            await rowDialog.GetByRole(AriaRole.Button, new() { Name = "Close", Exact = true }).First.ClickAsync();
            await Expect(rowDialog).ToBeHiddenAsync();
            await _priya.Shell.DismissToastsAsync();
        }

        // The tag index the line feed owns: the shipped orders, a page at a time.
        await _tree.OpenTabAsync("Tag indexes", "tag-indexes");
        if (compact)
        {
            var indexRow = content.Locator("li.lt-table-list__row").Filter(new() { HasText = Names.TagIndexes.OrderStatus });
            var detail = await OpenCompactRowAsync(indexRow, Names.TagIndexes.OrderStatus);
            await detail.GetByRole(AriaRole.Link, new() { Name = "Open " + Names.TagIndexes.OrderStatus, Exact = true }).ClickAsync();

            // The link only changes the panel's query, so the sheet stays mounted over the index; close it.
            await Expect(_priya.Page).ToHaveURLAsync(new Regex("[?&]index=" + Regex.Escape(Names.TagIndexes.OrderStatus) + "(&|$)"));
            if (await detail.IsVisibleAsync())
            {
                await detail.GetByRole(AriaRole.Button, new() { Name = "Close", Exact = true }).First.ClickAsync();
                await Expect(detail).ToBeHiddenAsync();
            }
        }
        else
        {
            await content.GetByRole(AriaRole.Link, new() { Name = Names.TagIndexes.OrderStatus, Exact = true }).First.ClickAsync();
        }
        await Expect(_priya.Page).ToHaveURLAsync(new Regex("[?&]index=" + Regex.Escape(Names.TagIndexes.OrderStatus) + "(&|$)"));
        Coverage.Hit("query:data.index");
        var tag = content.Locator("a.lt-data-tag", new() { HasTextRegex = Exactly(ShippedTag) });
        await tag.ClickAsync();
        await Expect(_priya.Page).ToHaveURLAsync(new Regex("[?&]tag=" + ShippedTag + "(&|$)"));
        Coverage.Hit("query:data.tag");
        var members = content.GetByRole(AriaRole.Region, new() { Name = "Keys tagged " + ShippedTag }).Locator("tbody tr.lt-table__row, li.lt-table-list__row");
        await PanelSettled.ExpectDrawnAsync(members.Nth(49), _tree.PanelFailed, $"the keys tagged {ShippedTag}");
        await Expect(members).ToHaveCountAsync(50);
        var loadMore = content.GetByRole(AriaRole.Button, new() { Name = "Load more keys", Exact = true });
        await loadMore.ClickAsync();
        await PanelSettled.ExpectDrawnAsync(members.Nth(50), _tree.PanelFailed, $"the next keys tagged {ShippedTag}");
        Coverage.Hit("use-case:data/tag-index-keys");
        await CheckpointAsync("12", "tag-members", "order-status: the shipped orders, and Load more keys");

        // Admin on the index tree admits the reconcile end to end: its repairs are index
        // maintenance under system origin, whatever repair work the estate presents (#5613).
        await StartAndWaitForOperationAsync(Api.TreeAdmin.TreeAdminOperationKinds.TagIndexReconcile, $"the reconcile of {Names.TagIndexes.OrderStatus}", async () =>
        {
            await content.GetByRole(AriaRole.Button, new() { Name = "Reconcile", Exact = true }).ClickAsync();
            var confirm = await _tree.TypeConfirmationAsync("Reconcile this tag index?", Names.TagIndexes.OrderStatus);
            await confirm.GetByRole(AriaRole.Button, new() { Name = "Reconcile", Exact = true }).ClickAsync();
        });
        var reconciled = _priya.Shell.Toasts.Filter(new() { HasTextRegex = new Regex("^Reconciled " + Regex.Escape(Names.TagIndexes.OrderStatus) + ": scanned ") });
        // The panel follows the operation on its own reads, which back off to 30 s while the
        // saturated estate refuses them, so its toast can trail the server's Succeeded.
        await Expect(reconciled.First).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        Coverage.Hit("use-case:data/tag-index-reconcile");
        await CheckpointAsync("12", "reconciled", "The tag-index reconcile runs on the cluster and reports what it scanned and removed");

        await _tree.OpenTabAsync("Metrics", "metrics");
        var hotness = content.GetByRole(AriaRole.Region, new() { Name = "Shard hotness" });
        await PanelSettled.ExpectDrawnAsync(hotness, _tree.PanelFailed, "the metrics");
        if (compact)
        {
            // The compact list names each figure beside its value rather than in a column header.
            var shard = hotness.Locator("li.lt-table-list__row").First;
            await Expect(shard).ToBeVisibleAsync();
            await Expect(shard).ToContainTextAsync("Live keys");
            await Expect(shard).ToContainTextAsync("Operations per second");
        }
        else
        {
            await Expect(hotness.GetByRole(AriaRole.Columnheader, new() { Name = "Live keys" })).ToBeVisibleAsync();
            await Expect(hotness.GetByRole(AriaRole.Columnheader, new() { Name = "Operations per second" })).ToBeVisibleAsync();
            await Expect(hotness.Locator("tbody tr").First).ToBeVisibleAsync();
        }
        Coverage.Hit("use-case:data/metrics");
        await CheckpointAsync("12", "metrics", "Metrics: each shard's live keys and operations per second");
    }

    private async Task SeeWhatIsNotOfferedAsync()
    {
        // Cluster admits her on her archive lifecycle grant (#5588), but she holds no tree
        // lifecycle on the orders, so their resize page explains why and offers no Resize.
        await _priya.Shell.GotoAsync($"/cluster/trees/{Names.Trees.FactoryOrders}/resize");
        await Expect(_priya.Shell.Content.GetByText("Resizing needs the TreeLifecycle grant, which your identity does not hold over this tree."))
            .ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await Expect(_priya.Shell.Content.GetByRole(AriaRole.Button, new() { NameRegex = new Regex("^Resize") })).ToHaveCountAsync(0);
        await CheckpointAsync("13", "no-resize", "Cluster offers her no resize of the orders");

        // Backups: whatever she may see there, nothing offers her a restore.
        await _priya.Shell.GotoAsync("/backups");
        await Expect(_priya.Shell.Heading).ToBeVisibleAsync();
        await Expect(_priya.Shell.Content.GetByRole(AriaRole.Button, new() { NameRegex = new Regex("^Restore") })).ToHaveCountAsync(0);
        await Expect(_priya.Shell.Content.GetByRole(AriaRole.Link, new() { NameRegex = new Regex("^Restore") })).ToHaveCountAsync(0);
        await CheckpointAsync("13", "no-restore", "Backups offers her no restore");
    }

    /// <summary>Opens a compact list row's detail dialog, titled <paramref name="title"/>, and returns it.</summary>
    private async Task<ILocator> OpenCompactRowAsync(ILocator row, string title)
    {
        await _priya.Shell.DismissToastsAsync();
        await row.Locator("button.lt-table-list__open").ClickAsync();
        var dialog = _priya.Page.GetByRole(AriaRole.Dialog, new() { Name = title, Exact = true });
        await Expect(dialog).ToBeVisibleAsync();
        return dialog;
    }

    /// <summary>Opens <paramref name="key"/> in the view <paramref name="view"/>'s workspace.</summary>
    private async Task OpenViewEntryAsync(string view, string key)
    {
        await _priya.Shell.GotoAsync($"/data/view-{view}?key={Uri.EscapeDataString(key)}");
        await _tree.ExpectOpenAsync(view);
        await _tree.ExpectEntryAsync(key);
    }
}
