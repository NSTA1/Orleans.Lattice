using Microsoft.Playwright;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.A7;

/// <summary>
/// Reads the Replication area's tables the way an operator does: a row by the tree (or peer)
/// that heads it, and a cell by its column's title. At the desktop width a table is a
/// booktabs table; below the compact width it is a list of two-line rows, so the row is the
/// list item that names the same thing.
/// </summary>
internal static class ReplicationTables
{
    /// <summary>The desktop rows, or the compact list items, in <paramref name="scope"/> headed by <paramref name="name"/>.</summary>
    /// <param name="scope">The area's content.</param>
    /// <param name="name">The row header's text: a tree id, or a peer region on a tree's page.</param>
    /// <param name="compact">Whether the page draws its compact chrome.</param>
    public static ILocator Rows(ILocator scope, string name, bool compact)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentNullException.ThrowIfNull(name);
        return compact
            ? scope.GetByRole(AriaRole.Listitem).Filter(new() { Has = scope.Page.GetByText(name, new() { Exact = true }) })
            : scope.Locator("tbody tr").Filter(new() { Has = scope.Page.GetByRole(AriaRole.Rowheader, new() { Name = name, Exact = true }) });
    }

    /// <summary>Opens a compact row's detail sheet and returns it.</summary>
    /// <param name="row">A compact list item.</param>
    public static async Task<ILocator> OpenDetailAsync(ILocator row)
    {
        ArgumentNullException.ThrowIfNull(row);
        // A toast (Replication enabled for ...) sits over the compact list's lower rows at this
        // width and takes the click, so it is dismissed first, as ShellPage.DismissToastsAsync does.
        var dismiss = row.Page.Locator(".lt-toasts .lt-toast").GetByRole(AriaRole.Button);
        for (var count = await dismiss.CountAsync(); count > 0; count = await dismiss.CountAsync())
        {
            try
            {
                await dismiss.First.ClickAsync(new() { Timeout = 5_000 });
            }
            catch (PlaywrightException)
            {
                // The toast expired on its own between the count and the click.
            }
        }

        await row.GetByRole(AriaRole.Button).First.ClickAsync();
        var sheet = row.Page.GetByRole(AriaRole.Dialog);
        await Assertions.Expect(sheet).ToBeVisibleAsync();
        return sheet;
    }

    /// <summary>The compact list items in <paramref name="scope"/> whose primary line is exactly <paramref name="primary"/>.</summary>
    /// <param name="scope">The content holding the list.</param>
    /// <param name="primary">The row's primary text.</param>
    public static ILocator CompactRow(ILocator scope, string primary)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentNullException.ThrowIfNull(primary);
        return scope.Locator("li.lt-table-list__row").Filter(new()
        {
            Has = scope.Page.Locator(".lt-compact-row__primary", new() { HasTextRegex = new System.Text.RegularExpressions.Regex("^\\s*" + System.Text.RegularExpressions.Regex.Escape(primary) + "\\s*$") }),
        });
    }

    /// <summary>Opens a compact row's detail sheet and follows the sheet action link named <paramref name="action"/>.</summary>
    /// <param name="row">A compact list item.</param>
    /// <param name="action">The link's accessible name.</param>
    public static async Task FollowAsync(ILocator row, string action)
    {
        var sheet = await OpenDetailAsync(row.First);
        await sheet.Locator(".lt-dialog__actions").GetByRole(AriaRole.Link, new() { Name = action, Exact = true }).First.ClickAsync();
    }

    /// <summary>Closes an open detail sheet.</summary>
    /// <param name="sheet">The sheet <see cref="OpenDetailAsync"/> returned.</param>
    public static async Task CloseDetailAsync(ILocator sheet)
    {
        ArgumentNullException.ThrowIfNull(sheet);
        await sheet.GetByRole(AriaRole.Button, new() { Name = "Close", Exact = true }).ClickAsync();
        await Assertions.Expect(sheet).ToBeHiddenAsync();
    }

    /// <summary>The text of <paramref name="row"/>'s cell under the column titled <paramref name="column"/> (desktop only).</summary>
    /// <param name="row">A desktop table row.</param>
    /// <param name="column">The column's title.</param>
    public static async Task<string> CellAsync(ILocator row, string column)
    {
        ArgumentNullException.ThrowIfNull(row);
        var table = row.Locator("xpath=ancestor::table[1]");
        var titles = await table.Locator("thead th").AllInnerTextsAsync();
        var index = titles.Select(title => title.Trim()).ToList().IndexOf(column);
        if (index < 0)
        {
            throw new InvalidOperationException($"The table has no column titled '{column}'; its columns are {string.Join(", ", titles.Select(title => $"'{title.Trim()}'"))}.");
        }

        return (await row.Locator("th, td").Nth(index).InnerTextAsync()).Trim();
    }
}
