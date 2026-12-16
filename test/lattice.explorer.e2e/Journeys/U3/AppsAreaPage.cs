using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.U3;

/// <summary>
/// The Apps area as an end user meets it: <c>/apps</c>, whose Your apps table lists the
/// enabled apps the caller holds a role in, with the roles they hold; and an app's own page.
/// </summary>
/// <param name="session">The persona's session.</param>
internal sealed class AppsAreaPage(PersonaSession session)
{
    /// <summary>The task board's name, as its manifest presents it.</summary>
    public const string TaskBoard = "Task board";

    /// <summary>The Your apps table, or below the compact breakpoint the Your apps list region.</summary>
    public ILocator YourApps => session.Shell.Content.GetByRole(AriaRole.Table, new() { Name = "Your apps" })
        .Or(session.Shell.Content.GetByRole(AriaRole.Region, new() { Name = "Your apps" }).Locator(".lt-table-list__rows"));

    /// <summary>The task board's row in Your apps: a table row, or a compact list row.</summary>
    public ILocator TaskBoardRow => session.Shell.Content.GetByRole(AriaRole.Table, new() { Name = "Your apps" }).GetByRole(AriaRole.Row).Filter(new() { HasText = TaskBoard })
        .Or(session.Shell.Content.GetByRole(AriaRole.Region, new() { Name = "Your apps" }).Locator("li.lt-table-list__row").Filter(new() { HasText = TaskBoard }));

    /// <summary>The Your roles cell of the task board's row: after the App row header, the Version cell, then Your roles.</summary>
    public ILocator TaskBoardRoles => TaskBoardRow.Locator("td").Nth(1);

    /// <summary>The details dialog a compact Your apps row opens for the task board.</summary>
    private ILocator TaskBoardDialog => session.Page.GetByRole(AriaRole.Dialog, new() { Name = TaskBoard, Exact = true });

    /// <summary>The Open control's accessible name.</summary>
    private const string OpenTaskBoardName = $"Open {TaskBoard} in a new window";

    /// <summary>Opens the task board row's details dialog at compact widths.</summary>
    private async Task<ILocator> OpenTaskBoardDetailAsync()
    {
        await session.Shell.DismissToastsAsync();
        await TaskBoardRow.GetByRole(AriaRole.Button).First.ClickAsync();
        await Expect(TaskBoardDialog).ToBeVisibleAsync();
        return TaskBoardDialog;
    }

    /// <summary>
    /// Follows the task board's Open control in Your apps, which opens its window in a new browser
    /// window. At compact widths the control sits in the row's details dialog.
    /// </summary>
    public async Task OpenTaskBoardAsync()
    {
        if (await session.Shell.IsCompactAsync())
        {
            var dialog = await OpenTaskBoardDetailAsync();
            await dialog.Locator(".lt-dialog__actions").GetByRole(AriaRole.Link, new() { Name = OpenTaskBoardName, Exact = true }).ClickAsync();

            // The board opens in a new window, so the row's sheet stays open here; close it so it
            // does not cover the page when the persona comes back.
            await dialog.GetByRole(AriaRole.Button, new() { Name = "Close", Exact = true }).First.ClickAsync();
            await Expect(dialog).ToBeHiddenAsync();
            return;
        }

        await TaskBoardRow.GetByRole(AriaRole.Link, new() { Name = OpenTaskBoardName, Exact = true }).ClickAsync();
    }

    /// <summary>
    /// Opens <c>/apps</c> through the directory spine. A role grant reaches the workspace a moment
    /// after a binding changes, so when <paramref name="expectTaskBoard"/> is set and Your apps
    /// does not list the task board yet, the page is loaded again, a bounded number of times, as
    /// a user would reload it.
    /// </summary>
    /// <param name="expectTaskBoard">Whether the caller holds a role in the task board.</param>
    /// <param name="viaSpine">Whether to follow the directory spine's Apps stop, or else type the address.</param>
    public async Task OpenAsync(bool expectTaskBoard, bool viaSpine = true)
    {
        if (viaSpine)
        {
            await session.Shell.GoToAreaAsync("apps");
        }
        else
        {
            await session.Shell.GotoAsync("/apps");
        }

        // The area draws its heading once its catalogue read ends, which a loaded estate holds past 5 s.
        await Expect(session.Shell.Heading).ToHaveTextAsync("Apps", new() { Timeout = PanelSettled.BoundMs });
        if (!expectTaskBoard)
        {
            return;
        }

        for (var attempt = 0; ; attempt++)
        {
            await Expect(YourApps.Or(session.Shell.Content.GetByRole(AriaRole.Heading, new() { Name = "No apps yet" })).Or(PanelSettled.Failure(session.Shell.Content)).First).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
            if (await TaskBoardRow.IsVisibleAsync() || attempt >= 10)
            {
                break;
            }

            await Task.Delay(TimeSpan.FromSeconds(2));
            await session.Shell.GotoAsync("/apps");
        }

        await Expect(TaskBoardRow).ToBeVisibleAsync();
    }

    /// <summary>Asserts the task board is listed in Your apps with exactly <paramref name="roles"/> as the caller's roles.</summary>
    /// <param name="roles">The roles, as the column writes them.</param>
    public async Task ExpectTaskBoardRolesAsync(string roles)
    {
        if (await session.Shell.IsCompactAsync())
        {
            // A compact row has no columns: its details dialog lists each column as a term.
            var dialog = await OpenTaskBoardDetailAsync();
            var term = dialog.Locator(".lt-dl__row").Filter(new() { Has = session.Page.Locator("dt", new() { HasTextRegex = new Regex("^\\s*Your roles\\s*$") }) });
            await Expect(term.Locator("dd")).ToHaveTextAsync(roles);
            await dialog.GetByRole(AriaRole.Button, new() { Name = "Close", Exact = true }).ClickAsync();
            await Expect(TaskBoardDialog).ToBeHiddenAsync();
            return;
        }

        await Expect(YourApps.GetByRole(AriaRole.Columnheader, new() { Name = "Your roles", Exact = true })).ToBeVisibleAsync();
        await Expect(TaskBoardRoles).ToHaveTextAsync(roles);
    }

    /// <summary>Asserts Your apps lists nothing: no enabled app grants the caller a role.</summary>
    public async Task ExpectNoAppsAsync()
    {
        await PanelSettled.ExpectDrawnAsync(session.Shell.Content.GetByRole(AriaRole.Heading, new() { Name = "No apps yet", Exact = true }), PanelSettled.Failure(session.Shell.Content), "the caller's apps");
        await Expect(session.Shell.Content.GetByText(TaskBoard)).ToHaveCountAsync(0);
    }

    /// <summary>Asserts the page is the task board's own overview, in the full console.</summary>
    public async Task ExpectTaskBoardOverviewAsync()
    {
        await Expect(session.Page).ToHaveURLAsync(new Regex("/apps/task-board(/overview)?$"));
        await session.Shell.ExpectHeadingAsync(TaskBoard);
        await Expect(session.Shell.Banner).ToBeVisibleAsync();
        await Expect(session.Shell.Content.GetByRole(AriaRole.Tab, new() { Name = "Overview", Exact = true })).ToHaveAttributeAsync("aria-selected", "true");
    }
}
