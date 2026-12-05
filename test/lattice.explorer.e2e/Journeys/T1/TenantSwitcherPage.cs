using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Shell;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;

/// <summary>
/// The tenant switcher's type-ahead: in the expanded header, or in the <b>Directory</b> sheet
/// when compact.
/// </summary>
/// <param name="shell">The shell of the session driving the switcher.</param>
internal sealed class TenantSwitcherPage(ShellPage shell)
{
    /// <summary>The switcher's offered tenant named <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    public ILocator Option(string tenant) =>
        shell.Page.GetByRole(AriaRole.Option, new() { Name = tenant, Exact = true });

    /// <summary>Opens the switcher and focuses its type-ahead field, which lists every reachable tenant.</summary>
    /// <returns>The type-ahead field.</returns>
    public async Task<ILocator> OpenAsync()
    {
        ILocator field;
        if (await shell.IsCompactAsync())
        {
            await shell.OpenDirectoryAsync();
            field = shell.DirectorySheet.GetByRole(AriaRole.Combobox, new() { Name = "Switch tenant" });
        }
        else
        {
            await Expect(shell.TenantSwitcher).ToBeVisibleAsync();
            await shell.TenantSwitcher.ClickAsync();
            field = shell.Banner.GetByRole(AriaRole.Group, new() { Name = "Switch tenant" }).GetByRole(AriaRole.Combobox, new() { Name = "Switch to tenant" });
        }

        await Expect(field).ToBeVisibleAsync();
        await field.FocusAsync();
        return field;
    }

    /// <summary>Closes the switcher without switching.</summary>
    public async Task CloseAsync()
    {
        if (await shell.IsCompactAsync())
        {
            await shell.CloseDirectoryAsync();
            return;
        }

        await shell.Page.Keyboard.PressAsync("Escape");
    }
}
