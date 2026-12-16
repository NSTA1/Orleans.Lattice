using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.U3;

/// <summary>
/// The Data area as dana watches the task board's tree: the directory, whose App column names
/// the app that owns a tree, and the tree's Keys tab with live updates on.
/// </summary>
/// <param name="session">The persona's session.</param>
/// <param name="tree">The task board's tree, <c>a/task-board/tasks</c>.</param>
internal sealed class DataTaskTreePage(PersonaSession session, string tree)
{
    private const string Marker = "window.__u3KeysDocument";

    /// <summary>The directory table.</summary>
    public ILocator Directory => session.Shell.Content.GetByRole(AriaRole.Table, new() { Name = "Trees and views" });

    /// <summary>The directory's row for the tree: the row whose App column names the task board.</summary>
    public ILocator DirectoryRow => Directory.GetByRole(AriaRole.Row)
        .Filter(new() { Has = session.Page.GetByRole(AriaRole.Link, new() { Name = "task-board", Exact = true }) });

    /// <summary>The tree's own link, in the row header of <see cref="DirectoryRow"/>.</summary>
    public ILocator TreeLink => DirectoryRow.Locator("th a");

    /// <summary>The compact directory's row for the tree: the list item whose summary names the task board's app.</summary>
    public ILocator CompactDirectoryRow => session.Shell.Content.Locator("li.lt-table-list__row")
        .Filter(new() { Has = session.Page.Locator(".lt-compact-row__secondary", new() { HasTextRegex = new Regex(@"\bapp task-board\b") }) });

    private async Task<ILocator> OpenCompactDetailAsync()
    {
        await session.Shell.DismissToastsAsync();
        await CompactDirectoryRow.Locator("button.lt-table-list__open").ClickAsync();
        var sheet = session.Page.GetByRole(AriaRole.Dialog);
        await Expect(sheet).ToBeVisibleAsync();
        return sheet;
    }

    /// <summary>
    /// The keys the Keys tab lists: links whose title is the full key, or, below the compact width,
    /// the list rows' primary lines. Only a key link carries a title: the tree header's owner link
    /// shares the lt-data-key class (#5509) and is not a key.
    /// </summary>
    public ILocator Keys => session.Shell.Content.Locator("a.lt-data-key[title], li.lt-table-list__row .lt-compact-row__primary");

    /// <summary>
    /// The Keys tab's entry for <paramref name="key"/>: its titled link in the table, or, below the
    /// compact width, the list row's primary line, which is the key itself (task keys are far
    /// shorter than the panel's clip length).
    /// </summary>
    /// <param name="key">The key.</param>
    private ILocator Key(string key) => session.Shell.Content.Locator($"a.lt-data-key[title=\"{key}\"]")
        .Or(session.Shell.Content.Locator("li.lt-table-list__row .lt-compact-row__primary").GetByText(key, new() { Exact = true }));

    /// <summary>The Keys tab's live-updates switch.</summary>
    public ILocator LiveUpdates => session.Shell.Content.GetByRole(AriaRole.Switch, new() { Name = "Live updates" });

    /// <summary>Opens the Data directory through the spine and filters it to the task board's trees.</summary>
    public async Task OpenDirectoryAsync()
    {
        await session.Shell.GoToAreaAsync("data");
        await session.Shell.ExpectHeadingAsync("Data");
        await session.Shell.Content.GetByLabel("Filter trees and views").FillAsync("task-board");
        var row = await session.Shell.IsCompactAsync() ? CompactDirectoryRow : DirectoryRow;
        await PanelSettled.ExpectDrawnAsync(row, PanelSettled.Failure(session.Shell.Content), "the task board's tree in the Data directory");
        await Expect(row).ToHaveCountAsync(1);
    }

    /// <summary>Asserts the directory's App column names the task board for the tree, linking to the app.</summary>
    public async Task ExpectAppColumnAsync()
    {
        if (await session.Shell.IsCompactAsync())
        {
            // Below the compact width the App column is the row's "app task-board" summary, and
            // its link sits in the row's detail sheet, which repeats every column.
            await Expect(CompactDirectoryRow.Locator(".lt-compact-row__primary")).ToHaveTextAsync(new Regex(Regex.Escape(tree) + "$|^tasks$"));
            var sheet = await OpenCompactDetailAsync();
            await Expect(sheet.GetByRole(AriaRole.Link, new() { Name = "task-board", Exact = true }).First)
                .ToHaveAttributeAsync("href", new Regex("(^|/)apps/task-board$"));
            await sheet.GetByRole(AriaRole.Button, new() { Name = "Close", Exact = true }).First.ClickAsync();
            await Expect(sheet).ToBeHiddenAsync();
            return;
        }

        await Expect(Directory.GetByRole(AriaRole.Columnheader, new() { Name = "App" })).ToBeVisibleAsync();
        await Expect(TreeLink).ToHaveTextAsync(new Regex(Regex.Escape(tree) + "$|^tasks$"));
        var app = DirectoryRow.GetByRole(AriaRole.Link, new() { Name = "task-board", Exact = true });
        await Expect(app).ToHaveAttributeAsync("href", new Regex("(^|/)apps/task-board$"));
    }

    /// <summary>
    /// Opens the tree from the directory on its Keys tab, with live updates following a live
    /// scan, and marks the document, so <see cref="ExpectSameDocumentAsync"/> can prove that
    /// later rows arrived without a reload.
    /// </summary>
    public async Task OpenKeysAsync()
    {
        if (await session.Shell.IsCompactAsync())
        {
            var sheet = await OpenCompactDetailAsync();
            await sheet.Locator(".lt-dialog__actions").GetByRole(AriaRole.Link, new() { NameRegex = new Regex("^Open ") }).First.ClickAsync();
        }
        else
        {
            await TreeLink.ClickAsync();
        }

        await Expect(session.Page).ToHaveURLAsync(new Regex("/data/" + Regex.Escape(tree) + @"(\?|$)"));
        await Expect(session.Shell.Content.GetByRole(AriaRole.Tab, new() { Name = "Keys", Exact = true })).ToHaveAttributeAsync("aria-selected", "true");
        await Expect(LiveUpdates).ToHaveAttributeAsync("aria-checked", "true");
        await PanelSettled.ExpectDrawnAsync(Keys.Or(session.Shell.Content.Locator(".lt-table-empty .lt-table__empty")).First, PanelSettled.Failure(session.Shell.Content), "the task board tree's keys");
        await session.Page.EvaluateAsync($"() => {{ {Marker} = true; }}");
    }

    /// <summary>Asserts the page is still the document <see cref="OpenKeysAsync"/> marked: nothing reloaded it.</summary>
    public async Task ExpectSameDocumentAsync() =>
        Assert.That(await session.Page.EvaluateAsync<bool>($"() => {Marker} === true"), Is.True, "The Keys tab was reloaded: its rows did not arrive live.");

    /// <summary>Asserts the Keys tab lists exactly <paramref name="keys"/>, waiting for live updates to bring them in.</summary>
    /// <param name="keys">The keys, in any order.</param>
    public async Task ExpectKeysAsync(IReadOnlyCollection<string> keys)
    {
        await Expect(Keys).ToHaveCountAsync(keys.Count, new() { Timeout = PanelSettled.BoundMs });
        foreach (var key in keys)
        {
            await Expect(Key(key)).ToHaveCountAsync(1);
        }
    }
}
