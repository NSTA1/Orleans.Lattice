using System.Globalization;
using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Shell;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;

/// <summary>
/// One tenant's quota page (<c>/tenancy/{tenant}/quota</c>): its gauges and the
/// <b>Edit quotas</b> dialog.
/// </summary>
/// <param name="shell">The shell of the session driving the page.</param>
internal sealed class TenantQuotaPage(ShellPage shell)
{
    /// <summary>The <b>Quotas of tenant {tenant}</b> dialog.</summary>
    /// <param name="tenant">The tenant id.</param>
    public ILocator Dialog(string tenant) =>
        shell.Page.GetByRole(AriaRole.Dialog, new() { Name = $"Quotas of tenant {tenant}", Exact = true });

    /// <summary>Opens the quota page of <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    public async Task OpenAsync(string tenant)
    {
        await shell.GotoAsync($"/tenancy/{tenant}/quota");
        await Expect(shell.Page).ToHaveURLAsync(new Regex($"/tenancy/{Regex.Escape(tenant)}/quota$"));
        await Expect(shell.Content.GetByRole(AriaRole.Button, new() { Name = "Edit quotas", Exact = true })).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
    }

    /// <summary>Opens <b>Edit quotas</b> and fills its ceilings; a <see langword="null"/> ceiling is left blank.</summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="bytes">The stored-bytes ceiling.</param>
    /// <param name="trees">The tree-count ceiling.</param>
    /// <param name="burstPercent">The burst allowance, in percent.</param>
    public async Task FillAsync(string tenant, long? bytes, long? trees, int? burstPercent)
    {
        await shell.Content.GetByRole(AriaRole.Button, new() { Name = "Edit quotas", Exact = true }).ClickAsync();
        var dialog = Dialog(tenant);
        await Expect(dialog).ToBeVisibleAsync();
        await FieldAsync(dialog, "Stored bytes", bytes);
        await FieldAsync(dialog, "Trees", trees);
        await FieldAsync(dialog, "Burst allowance (percent)", burstPercent);
    }

    /// <summary>Saves the open dialog and waits for its toast.</summary>
    /// <param name="tenant">The tenant id.</param>
    public async Task SaveAsync(string tenant)
    {
        var dialog = Dialog(tenant);
        await dialog.GetByRole(AriaRole.Button, new() { Name = "Save quotas", Exact = true }).ClickAsync();
        await Expect(dialog).ToBeHiddenAsync();
        await T1Pickers.ExpectToastAsync(shell.Toasts, $"Quotas of tenant {tenant} saved.");
    }

    private static async Task FieldAsync(ILocator dialog, string label, long? value)
    {
        var box = dialog.GetByRole(AriaRole.Textbox, new() { Name = label, Exact = true });
        var text = value?.ToString(CultureInfo.InvariantCulture) ?? string.Empty;
        await box.FillAsync(text);
        await Expect(box).ToHaveValueAsync(text);
    }
}
