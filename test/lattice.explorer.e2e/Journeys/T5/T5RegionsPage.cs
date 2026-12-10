using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Shell;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T5;

/// <summary>
/// The parts of a tenant's regions page that T5 drives beyond T1's: draining a region out of the
/// residency, and revoking an allowed region.
/// </summary>
/// <param name="shell">The shell of the session driving the page.</param>
internal sealed class T5RegionsPage(ShellPage shell)
{
    /// <summary>How long a drained region may take to step through Offline to Removed.</summary>
    private static readonly float RemovedPatience = 360_000;

    /// <summary>How long a newly resident region may take to backfill and come Online.</summary>
    private static readonly float OnlinePatience = 240_000;

    private readonly TenantRegionsPage _regions = new(shell);

    private IPage Page => shell.Page;

    /// <summary>T1's view of the same page.</summary>
    public TenantRegionsPage Regions => _regions;

    /// <summary>The status pill of <paramref name="region"/>'s row.</summary>
    /// <param name="region">The region.</param>
    public ILocator Pill(string region) =>
        _regions.Table.Locator("tr, li").Filter(new() { HasText = region }).First.Locator(".lt-pill__text");

    /// <summary>The status <paramref name="region"/>'s row reads now.</summary>
    /// <param name="region">The region.</param>
    public async Task<string> StatusAsync(string region)
    {
        await Expect(Pill(region)).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        return (await Pill(region).InnerTextAsync()).Trim();
    }

    /// <summary>Expects <paramref name="region"/> to come Online.</summary>
    /// <param name="region">The region.</param>
    public Task ExpectOnlineAsync(string region) =>
        Expect(Pill(region)).ToHaveTextAsync("Online", new() { Timeout = OnlinePatience });

    /// <summary>Expects <paramref name="region"/> to finish draining: Removed, or no longer listed in the residency.</summary>
    /// <param name="region">The region.</param>
    public Task ExpectRemovedAsync(string region) =>
        Expect(Pill(region)).ToHaveTextAsync(new Regex("^(Removed|Not in residency)$"), new() { Timeout = RemovedPatience });

    /// <summary>
    /// Takes <paramref name="region"/> out of the residency and applies it, confirming the drain.
    /// </summary>
    /// <param name="region">The region.</param>
    /// <param name="confirming">Runs while the drain confirmation is open: its screenshot.</param>
    public async Task UnresideAsync(string region, Func<Task> confirming)
    {
        ArgumentNullException.ThrowIfNull(confirming);
        await SetResidentAsync(region, resident: false);
        var apply = shell.Content.GetByRole(AriaRole.Button, new() { Name = "Apply residency", Exact = true });
        await Expect(apply).ToBeEnabledAsync();
        await apply.ClickAsync();

        var dialog = Page.GetByRole(AriaRole.Alertdialog, new() { Name = "Remove regions from the residency?" });
        await Expect(dialog).ToBeVisibleAsync();
        await Expect(dialog).ToContainTextAsync(region);
        await confirming();
        await dialog.GetByRole(AriaRole.Button, new() { Name = "Drain and apply", Exact = true }).ClickAsync();
        await Expect(dialog).ToBeHiddenAsync();
        await Expect(apply).ToBeDisabledAsync();
    }

    /// <summary>
    /// Takes <paramref name="region"/> out of the residency when the drain would strand
    /// <paramref name="strandedTree"/>: the cluster refuses the drain and names the tree, and the
    /// operator then drains anyway through the explicit override (#6411).
    /// </summary>
    /// <param name="region">The region.</param>
    /// <param name="strandedTree">The tree the refusal must name.</param>
    /// <param name="refused">Runs while the refusal is shown: its screenshot.</param>
    public async Task UnresideStrandingAsync(string region, string strandedTree, Func<Task> refused)
    {
        ArgumentNullException.ThrowIfNull(refused);
        await SetResidentAsync(region, resident: false);
        var apply = shell.Content.GetByRole(AriaRole.Button, new() { Name = "Apply residency", Exact = true });
        await Expect(apply).ToBeEnabledAsync();
        await apply.ClickAsync();

        var dialog = Page.GetByRole(AriaRole.Alertdialog, new() { Name = "Remove regions from the residency?" });
        await Expect(dialog).ToBeVisibleAsync();
        await dialog.GetByRole(AriaRole.Button, new() { Name = "Drain and apply", Exact = true }).ClickAsync();

        var refusal = Page.GetByRole(AriaRole.Alertdialog, new() { Name = "Drain would strand trees" });
        await Expect(refusal).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await Expect(refusal).ToContainTextAsync("not enrolled for replication");
        await Expect(refusal).ToContainTextAsync(strandedTree);
        await refused();
        await refusal.GetByRole(AriaRole.Button, new() { Name = "Drain anyway and strand these trees", Exact = true }).ClickAsync();
        await Expect(refusal).ToBeHiddenAsync();
        await Expect(apply).ToBeDisabledAsync();
    }

    /// <summary>
    /// Revokes <paramref name="region"/> from <paramref name="tenant"/>'s allowed regions: removes its
    /// chip, saves, and confirms the revocation.
    /// </summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="region">The region to revoke.</param>
    /// <param name="confirming">Runs while the revoke confirmation is open: its screenshot.</param>
    public async Task RevokeAsync(string tenant, string region, Func<Task> confirming)
    {
        ArgumentNullException.ThrowIfNull(confirming);
        var form = _regions.AllowedForm;
        await form.GetByRole(AriaRole.Button, new() { Name = $"Remove {region}", Exact = true }).ClickAsync();
        await form.GetByRole(AriaRole.Button, new() { Name = "Save allowed regions", Exact = true }).ClickAsync();

        var dialog = Page.GetByRole(AriaRole.Alertdialog, new() { Name = "Revoke allowed regions?" });
        await Expect(dialog).ToBeVisibleAsync();
        await Expect(dialog).ToContainTextAsync(region);
        await confirming();
        await dialog.GetByRole(AriaRole.Button, new() { Name = "Revoke and save", Exact = true }).ClickAsync();
        await Expect(dialog).ToBeHiddenAsync();
        await T1Pickers.ExpectToastAsync(shell.Toasts, $"Tenant {tenant} is allowed");
    }

    /// <summary>Whether <paramref name="region"/> is still one of the tenant's allowed regions.</summary>
    /// <param name="region">The region.</param>
    public async Task<bool> AllowsAsync(string region)
    {
        var allowed = T1Pickers.Definition(shell.Content, "Allowed");
        await Expect(allowed).ToBeVisibleAsync();
        return Regex.IsMatch(await allowed.InnerTextAsync(), $@"\b{Regex.Escape(region)}\b");
    }

    private async Task SetResidentAsync(string region, bool resident)
    {
        if (await shell.IsCompactAsync())
        {
            await _regions.Table.GetByRole(AriaRole.Button).Filter(new() { HasText = region }).First.ClickAsync();
            await Expect(Page.GetByRole(AriaRole.Dialog, new() { Name = region, Exact = true })).ToBeVisibleAsync();
        }

        var box = Page.GetByRole(AriaRole.Checkbox, new() { Name = $"Resident in {region}", Exact = true });
        await box.SetCheckedAsync(resident);

        var sheet = Page.GetByRole(AriaRole.Dialog, new() { Name = region, Exact = true });
        if (await sheet.CountAsync() > 0 && await sheet.IsVisibleAsync())
        {
            await Page.Keyboard.PressAsync("Escape");
            await Expect(sheet).ToBeHiddenAsync();
        }
    }
}
