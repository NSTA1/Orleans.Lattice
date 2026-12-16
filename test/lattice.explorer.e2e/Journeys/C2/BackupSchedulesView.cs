using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.C2;

/// <summary>The Backups area's Schedules page as C2 drives it: one tree's Full schedule, read and changed.</summary>
/// <param name="session">The persona's session.</param>
internal sealed class BackupSchedulesView(PersonaSession session)
{
    private IPage Page => session.Page;

    private ILocator Content => session.Shell.Content;

    /// <summary>The Full schedule's row: a table row at the desktop width, or a compact list item whose primary line is <c>Full</c>.</summary>
    public ILocator FullRow => Content.Locator("table tbody tr").Filter(new() { Has = Page.Locator("th, td").GetByText("Full", new() { Exact = true }) })
        .Or(Journeys.A7.ReplicationTables.CompactRow(Content, "Full"));

    /// <summary>Opens the Schedules page for <paramref name="tree"/>: Backups, then <b>Schedules</b>, then the tree.</summary>
    /// <param name="tree">The tree id.</param>
    public async Task OpenAsync(string tree)
    {
        await session.Shell.GoToAreaAsync("backups");
        await Content.GetByRole(AriaRole.Link, new() { Name = "Schedules", Exact = true }).First.ClickAsync();
        await session.Shell.ExpectHeadingAsync("Schedules");
        await ShowAsync(tree);
    }

    /// <summary>Shows <paramref name="tree"/>'s schedules again, which reads their status afresh.</summary>
    /// <param name="tree">The tree id.</param>
    public async Task ShowAsync(string tree)
    {
        var box = Content.GetByLabel("Tree", new() { Exact = true });
        await box.FillAsync(tree);
        var option = Page.GetByRole(AriaRole.Option, new() { Name = tree, Exact = true });
        if (await WaitVisibleAsync(option, TimeSpan.FromSeconds(5)))
        {
            await option.First.ClickAsync();
        }

        // At compact width the suggestion list can still be open over Show schedules; Tab closes it and keeps the text.
        if (await Page.GetByRole(AriaRole.Listbox).IsVisibleAsync())
        {
            await box.PressAsync("Tab");
        }

        // Straight after a silo is lost the backup store can refuse the read with a retryable
        // back-pressure alert; the page asks the reader to retry after a short backoff, so olivia
        // presses Show schedules again until the rows come back or the budget runs out.
        var show = Content.GetByRole(AriaRole.Button, new() { Name = "Show schedules", Exact = true });
        var retryable = Content.Locator(".lt-backups-error[role=alert]").Filter(new() { HasTextString = "Retry after" });
        var deadline = DateTimeOffset.UtcNow + RetryBudget;
        while (true)
        {
            await show.ClickAsync();
            await Expect(Content.GetByRole(AriaRole.Heading, new() { Name = "Schedules of" })).ToContainTextAsync(tree, new() { Timeout = 30_000 });
            await Expect(FullRow.Or(retryable).First).ToBeVisibleAsync(new() { Timeout = 30_000 });
            if (await FullRow.CountAsync() > 0 || DateTimeOffset.UtcNow >= deadline)
            {
                break;
            }

            await Task.Delay(RetryBackoff);
        }

        await Expect(FullRow).ToBeVisibleAsync(new() { Timeout = 30_000 });
    }

    private static readonly TimeSpan RetryBudget = TimeSpan.FromMinutes(3);

    private static readonly TimeSpan RetryBackoff = TimeSpan.FromSeconds(5);

    /// <summary>
    /// The Full row's cells, by column: Kind, Schedule, Interval, Last run, Last success. A compact
    /// row has no cells: its primary line is the kind, and its secondary line, which carries the
    /// interval and the last success, stands in for every other column.
    /// </summary>
    public async Task<IReadOnlyList<string>> FullCellsAsync()
    {
        var row = FullRow.First;
        if (await row.Locator("th, td").CountAsync() > 0)
        {
            return [.. (await row.Locator("th, td").AllInnerTextsAsync()).Select(text => text.Trim())];
        }

        var secondary = (await row.Locator(".lt-compact-row__secondary").InnerTextAsync()).Trim();
        return ["Full", secondary, secondary, secondary, secondary];
    }

    /// <summary>Registers the Full schedule at <paramref name="every"/> through the form, and waits for its confirmation.</summary>
    /// <param name="every">The interval, in whole minutes.</param>
    public async Task ScheduleFullAsync(TimeSpan every)
    {
        await Content.GetByLabel("Kind", new() { Exact = true }).SelectOptionAsync(new SelectOptionValue { Label = "Full" });
        await Content.GetByLabel("Every, hours", new() { Exact = true }).FillAsync(((int)every.TotalHours).ToString(System.Globalization.CultureInfo.InvariantCulture));
        await Content.GetByLabel("Every, minutes", new() { Exact = true }).FillAsync(every.Minutes.ToString(System.Globalization.CultureInfo.InvariantCulture));
        await Content.GetByRole(AriaRole.Button, new() { Name = "Save schedule", Exact = true }).ClickAsync();
        await Expect(Content.GetByRole(AriaRole.Status).Filter(new() { HasTextString = "Scheduled a full backup every" })).ToBeVisibleAsync(new() { Timeout = 30_000 });
    }

    private static async Task<bool> WaitVisibleAsync(ILocator locator, TimeSpan timeout)
    {
        try
        {
            await locator.First.WaitForAsync(new() { State = WaitForSelectorState.Visible, Timeout = (float)timeout.TotalMilliseconds });
            return true;
        }
        catch (System.TimeoutException)
        {
            return false;
        }
    }
}
