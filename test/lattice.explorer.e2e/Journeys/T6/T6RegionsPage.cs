using System.Text.RegularExpressions;
using Microsoft.Playwright;
using NUnit.Framework;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T5;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Shell;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T6;

/// <summary>
/// The parts of a tenant's regions page that T6 drives beyond T5's: a stalled backfill and its
/// operator override, the stop-serving guard, and resetting a staged residency edit.
/// </summary>
/// <param name="shell">The shell of the session driving the page.</param>
internal sealed class T6RegionsPage(ShellPage shell)
{
    private readonly T5RegionsPage _lifecycle = new(shell);

    private IPage Page => shell.Page;

    /// <summary>T5's view of the same page.</summary>
    public T5RegionsPage Lifecycle => _lifecycle;

    /// <summary>T1's view of the same page.</summary>
    public TenantRegionsPage Regions => _lifecycle.Regions;

    /// <summary>The backfill progress block of <paramref name="region"/>.</summary>
    /// <param name="region">The region.</param>
    public ILocator Progress(string region) =>
        shell.Content.Locator("div.lt-tenancy-backfill-progress").And(Page.GetByLabel($"Backfill progress in {region}", new() { Exact = true }));

    /// <summary>The Apply residency button.</summary>
    public ILocator Apply => shell.Content.GetByRole(AriaRole.Button, new() { Name = "Apply residency", Exact = true });

    /// <summary>The Reset button, which reverts a staged residency edit.</summary>
    public ILocator Reset => shell.Content.GetByRole(AriaRole.Button, new() { Name = "Reset", Exact = true });

    /// <summary>The preview of what applying the staged residency would do.</summary>
    public ILocator Preview => shell.Content.Locator("ul.lt-tenancy-preview__list");

    /// <summary>
    /// Expects <paramref name="region"/>'s backfill to show as stalled: not complete, with the
    /// reason it cannot finish on its own.
    /// </summary>
    /// <param name="region">The region.</param>
    /// <returns>The stall reason the page shows.</returns>
    /// <remarks>
    /// The held trees never reach live replication, so the backfill cannot complete. Whether the
    /// page calls that Running (waiting for the trees) or Blocked (for example, tenant-offline
    /// dead letters from the region's earlier absence still replaying) depends on replication
    /// state outside the journey's control, so both are a stall here and neither is asserted alone.
    /// </remarks>
    public async Task<string> ExpectStalledAsync(string region)
    {
        var progress = Progress(region);
        await Expect(progress).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await Expect(progress.Locator("strong")).ToHaveTextAsync(new Regex("^Backfill: (Running|Blocked)$"));
        var reason = progress.GetByRole(AriaRole.Status);
        await Expect(reason).ToBeVisibleAsync();
        var text = (await reason.InnerTextAsync()).Trim();
        Assert.That(text, Is.Not.Empty, $"{region}'s stalled backfill shows no reason");
        return text;
    }

    /// <summary>
    /// Advances <paramref name="region"/> past its backfill by operator acknowledgement: opens the
    /// override, acknowledges the data is in place, and confirms.
    /// </summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="region">The region.</param>
    /// <param name="confirming">Runs while the acknowledgement is open and checked: its screenshot.</param>
    public async Task OverrideAsync(string tenant, string region, Func<Task> confirming)
    {
        ArgumentNullException.ThrowIfNull(confirming);
        var open = shell.Content.GetByRole(AriaRole.Button, new() { Name = $"Override backfill for {region}...", Exact = true });
        await Expect(open).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await open.ClickAsync();

        var dialog = Page.GetByRole(AriaRole.Alertdialog, new() { Name = $"Acknowledge data in place for {region}" });
        await Expect(dialog).ToBeVisibleAsync();
        var advance = dialog.GetByRole(AriaRole.Button, new() { Name = "Acknowledge and advance", Exact = true });
        await Expect(advance).ToBeDisabledAsync();
        await dialog.GetByRole(AriaRole.Checkbox, new() { Name = "I confirm the tenant's complete data is already in this region.", Exact = true }).SetCheckedAsync(true);
        await Expect(advance).ToBeEnabledAsync();
        await confirming();
        await advance.ClickAsync();
        await Expect(dialog).ToBeHiddenAsync();
        await T1Pickers.ExpectToastAsync(shell.Toasts, $"Tenant {tenant} region {region} was advanced by operator acknowledgement.");
    }

    /// <summary>
    /// Stages swapping <paramref name="region"/>, the tenant's only serving region, for
    /// <paramref name="replacement"/>, which is not Online yet, and expects the page to refuse a
    /// plain apply and offer only to stop serving. The replacement is staged first because the
    /// page never lets the last resident region go on its own.
    /// </summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="region">The serving region taken out.</param>
    /// <param name="replacement">An allowed region outside the residency, staged in its place.</param>
    /// <param name="confirming">Runs while the stop-serving confirmation is open: its screenshot.</param>
    public async Task DeclineStopServingAsync(string tenant, string region, string replacement, Func<Task> confirming)
    {
        ArgumentNullException.ThrowIfNull(confirming);
        await StageResidentAsync(replacement);
        await SetResidentAsync(region, resident: false);
        await Expect(Apply).ToBeDisabledAsync();
        var anyway = shell.Content.GetByRole(AriaRole.Button, new() { Name = $"Apply anyway and stop serving {tenant}...", Exact = true });
        await Expect(anyway).ToBeVisibleAsync();
        await anyway.ClickAsync();

        var dialog = Page.GetByRole(AriaRole.Alertdialog, new() { Name = $"Stop serving tenant {tenant}?" });
        await Expect(dialog).ToBeVisibleAsync();
        await Expect(dialog.GetByRole(AriaRole.Button, new() { Name = $"Stop serving {tenant}", Exact = true })).ToBeVisibleAsync();
        await confirming();
        await dialog.GetByRole(AriaRole.Button, new() { Name = $"Keep serving {tenant}", Exact = true }).ClickAsync();
        await Expect(dialog).ToBeHiddenAsync();
    }

    /// <summary>Stages <paramref name="region"/> into the residency without applying it.</summary>
    /// <param name="region">The region.</param>
    public async Task StageResidentAsync(string region)
    {
        await SetResidentAsync(region, resident: true);
        await Expect(Preview).ToContainTextAsync(region);
    }

    /// <summary>Reverts every staged residency edit, and expects nothing left to apply.</summary>
    public async Task ResetAsync()
    {
        await Expect(Reset).ToBeEnabledAsync();
        await Reset.ClickAsync();
        await Expect(Reset).ToBeDisabledAsync();
        await Expect(Apply).ToBeDisabledAsync();
    }

    /// <summary>Whether the residency checkbox of <paramref name="region"/> is checked.</summary>
    /// <param name="region">The region.</param>
    public async Task<bool> IsResidentAsync(string region)
    {
        var compact = await shell.IsCompactAsync();
        if (compact)
        {
            await OpenSheetAsync(region);
        }

        var resident = await Page.GetByRole(AriaRole.Checkbox, new() { Name = $"Resident in {region}", Exact = true }).IsCheckedAsync();
        await CloseSheetAsync(region);
        return resident;
    }

    private async Task SetResidentAsync(string region, bool resident)
    {
        if (await shell.IsCompactAsync())
        {
            await OpenSheetAsync(region);
        }

        await Page.GetByRole(AriaRole.Checkbox, new() { Name = $"Resident in {region}", Exact = true }).SetCheckedAsync(resident);
        await CloseSheetAsync(region);
    }

    private async Task OpenSheetAsync(string region)
    {
        await Regions.Table.GetByRole(AriaRole.Button).Filter(new() { HasText = region }).First.ClickAsync();
        await Expect(Page.GetByRole(AriaRole.Dialog, new() { Name = region, Exact = true })).ToBeVisibleAsync();
    }

    private async Task CloseSheetAsync(string region)
    {
        var sheet = Page.GetByRole(AriaRole.Dialog, new() { Name = region, Exact = true });
        if (await sheet.CountAsync() > 0 && await sheet.IsVisibleAsync())
        {
            await Page.Keyboard.PressAsync("Escape");
            await Expect(sheet).ToBeHiddenAsync();
        }
    }
}
