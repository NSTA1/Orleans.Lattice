using System.Text.RegularExpressions;
using Microsoft.Playwright;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;

/// <summary>
/// How the T1 page objects drive the Explorer's pickers, multi-value pickers, responsive
/// tables, destructive confirmations and toasts.
/// </summary>
internal static class T1Pickers
{
    private static readonly TimeSpan SuggestionPatience = TimeSpan.FromSeconds(3);

    /// <summary>The open suggestion list of whichever picker has focus.</summary>
    /// <param name="page">The page.</param>
    public static ILocator Options(IPage page) => page.Locator(".lt-combobox__list [role=option]");

    /// <summary>The suggestion whose value is exactly <paramref name="value"/>.</summary>
    /// <param name="page">The page.</param>
    /// <param name="value">The value.</param>
    public static ILocator Option(IPage page, string value) => Options(page).Filter(new()
    {
        Has = page.Locator(".lt-combobox__value", new() { HasTextRegex = Exactly(value) }),
    });

    /// <summary>A pattern matching exactly <paramref name="text"/>, give or take surrounding white space.</summary>
    /// <param name="text">The text.</param>
    public static Regex Exactly(string text) => new($"^\\s*{Regex.Escape(text)}\\s*$");

    /// <summary>Types <paramref name="value"/> into a picker and chooses the suggestion that names it exactly.</summary>
    /// <param name="page">The page.</param>
    /// <param name="box">The picker's combobox.</param>
    /// <param name="value">The exact value to choose.</param>
    public static async Task ChooseAsync(IPage page, ILocator box, string value)
    {
        await box.FillAsync(value);
        await Option(page, value).First.ClickAsync();
        await Expect(box).ToHaveValueAsync(value);
    }

    /// <summary>
    /// Types <paramref name="value"/> into a picker and leaves it, so the field judges the
    /// typed value: a tree the cluster lists, or one that is not created yet.
    /// </summary>
    /// <param name="box">The picker's combobox.</param>
    /// <param name="value">The value.</param>
    public static async Task NameAsync(ILocator box, string value)
    {
        await box.FillAsync(value);
        await Expect(box).ToHaveValueAsync(value);
        await box.PressAsync("Tab");
    }

    /// <summary>
    /// Types <paramref name="value"/> into a picker and chooses its suggestion when one is
    /// offered, else leaves the typed value: a tenant administrator may not search the
    /// directory, and the picker then takes a typed id.
    /// </summary>
    /// <param name="page">The page.</param>
    /// <param name="box">The picker's combobox.</param>
    /// <param name="value">The value.</param>
    public static async Task PickOrTypeAsync(IPage page, ILocator box, string value)
    {
        await box.FillAsync(value);
        var option = Option(page, value).First;
        try
        {
            await option.WaitForAsync(new() { State = WaitForSelectorState.Visible, Timeout = (float)SuggestionPatience.TotalMilliseconds });
            await option.ClickAsync();
        }
        catch (TimeoutException)
        {
            await box.PressAsync("Tab");
        }

        await Expect(box).ToHaveValueAsync(value);
    }

    /// <summary>Adds <paramref name="value"/> to a multi-value picker and expects its chip.</summary>
    /// <param name="scope">The region holding the picker.</param>
    /// <param name="label">The picker's label.</param>
    /// <param name="value">The value to add.</param>
    public static async Task AddValueAsync(ILocator scope, string label, string value)
    {
        var box = scope.GetByRole(AriaRole.Combobox, new() { Name = label, Exact = true });
        await box.FillAsync(value);
        await box.PressAsync("Enter");
        await Expect(Chips(scope, label)).ToContainTextAsync(value);
    }

    /// <summary>The chips a multi-value picker holds.</summary>
    /// <param name="scope">The region holding the picker.</param>
    /// <param name="label">The picker's label.</param>
    public static ILocator Chips(ILocator scope, string label) =>
        scope.GetByRole(AriaRole.List, new() { Name = $"{label}, chosen", Exact = true });

    /// <summary>
    /// Opens the row of <paramref name="table"/> that names <paramref name="text"/>: on a wide
    /// page it clicks the row's link, compact it opens the row's detail sheet and follows its
    /// action.
    /// </summary>
    /// <param name="page">The page.</param>
    /// <param name="table">The region holding the table.</param>
    /// <param name="text">The row's primary text, which its link also names.</param>
    /// <param name="compact">Whether the page is compact.</param>
    /// <param name="detailAction">The detail sheet's link that opens the row's page.</param>
    public static async Task FollowRowAsync(IPage page, ILocator table, string text, bool compact, string detailAction)
    {
        if (!compact)
        {
            await table.GetByRole(AriaRole.Link, new() { Name = text, Exact = true }).First.ClickAsync();
            return;
        }

        await table.GetByRole(AriaRole.Button).Filter(new() { HasText = text }).First.ClickAsync();
        var sheet = page.GetByRole(AriaRole.Dialog, new() { Name = text, Exact = true });
        await Expect(sheet).ToBeVisibleAsync();
        await sheet.GetByRole(AriaRole.Link, new() { Name = detailAction, Exact = true }).ClickAsync();
    }

    /// <summary>
    /// The button that removes the row naming <paramref name="text"/>: on a wide page the row's
    /// own <c>Remove {text}</c> button; compact, the <c>Remove</c> action of the row's detail
    /// sheet, which this opens.
    /// </summary>
    /// <param name="page">The page.</param>
    /// <param name="table">The region holding the table.</param>
    /// <param name="text">The row's primary text.</param>
    /// <param name="compact">Whether the page is compact.</param>
    /// <param name="detailAction">The detail sheet's remove action.</param>
    public static async Task<ILocator> RemoveButtonAsync(IPage page, ILocator table, string text, bool compact, string detailAction)
    {
        if (!compact)
        {
            return table.GetByRole(AriaRole.Button, new() { Name = $"Remove {text}", Exact = true });
        }

        await table.GetByRole(AriaRole.Button).Filter(new() { HasText = text }).First.ClickAsync();
        var sheet = page.GetByRole(AriaRole.Dialog, new() { Name = text, Exact = true });
        await Expect(sheet).ToBeVisibleAsync();
        return sheet.GetByRole(AriaRole.Button, new() { Name = detailAction, Exact = true });
    }

    /// <summary>Types the object's name into a destructive confirmation, captures it armed, and confirms it.</summary>
    /// <param name="page">The page.</param>
    /// <param name="title">The confirmation's title.</param>
    /// <param name="field">The name field's label.</param>
    /// <param name="name">The object's name.</param>
    /// <param name="confirm">The confirming button's text.</param>
    /// <param name="armed">Runs once the name is typed and the confirmation is armed: its screenshot.</param>
    public static async Task ConfirmDestructiveAsync(IPage page, string title, string field, string name, string confirm, Func<Task> armed)
    {
        ArgumentNullException.ThrowIfNull(armed);
        var dialog = page.GetByRole(AriaRole.Alertdialog, new() { Name = title });
        await Expect(dialog).ToBeVisibleAsync();
        var button = dialog.GetByRole(AriaRole.Button, new() { Name = confirm, Exact = true });
        await Expect(button).ToBeDisabledAsync();
        await dialog.GetByRole(AriaRole.Textbox, new() { Name = field, Exact = true }).FillAsync(name);
        await Expect(button).ToBeEnabledAsync();
        await armed();
        await button.ClickAsync();
        await Expect(dialog).ToBeHiddenAsync();
    }

    /// <summary>Waits for a toast that says <paramref name="text"/>, then dismisses every copy of it.</summary>
    /// <param name="toasts">The shell's toast messages.</param>
    /// <param name="text">What the toast says.</param>
    public static async Task ExpectToastAsync(ILocator toasts, string text)
    {
        await Expect(toasts.Filter(new() { HasText = text }).Last).ToBeVisibleAsync();
        var dismiss = toasts.Page.GetByRole(AriaRole.Button, new() { Name = $"Dismiss: {text}" });
        for (var remaining = await dismiss.CountAsync(); remaining > 0; remaining--)
        {
            await dismiss.First.ClickAsync();
        }

        await Expect(dismiss).ToHaveCountAsync(0);
    }

    /// <summary>The value of the definition whose term is exactly <paramref name="term"/>.</summary>
    /// <param name="scope">The region holding the definition list.</param>
    /// <param name="term">The term.</param>
    public static ILocator Definition(ILocator scope, string term) =>
        scope.Locator(".lt-dl__row").Filter(new() { Has = scope.Page.Locator("dt", new() { HasTextRegex = Exactly(term) }) }).Locator("dd");
}
