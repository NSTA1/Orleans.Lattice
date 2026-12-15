using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Shell;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;

/// <summary>
/// One tenant's regions (<c>/tenancy/{tenant}/regions</c>): the allowed regions a platform
/// operator authorizes, and the residency chosen from them.
/// </summary>
/// <param name="shell">The shell of the session driving the page.</param>
internal sealed class TenantRegionsPage(ShellPage shell)
{
    /// <summary>How long a newly resident region may take to backfill and come Online.</summary>
    private static readonly float OnlinePatience = 120_000;

    private IPage Page => shell.Page;

    /// <summary>The allowed-regions form.</summary>
    public ILocator AllowedForm => shell.Content.Locator("form.lt-tenancy-allowed");

    /// <summary>The per-region table.</summary>
    public ILocator Table => shell.Content.Locator(".lt-table-frame, .lt-table-list").First;

    /// <summary>Opens the regions of <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    public async Task OpenAsync(string tenant)
    {
        await shell.GotoAsync($"/tenancy/{tenant}/regions");
        await ExpectOpenAsync(tenant);
    }

    /// <summary>Expects the regions of <paramref name="tenant"/> to be open, however they were reached.</summary>
    /// <param name="tenant">The tenant id.</param>
    public async Task ExpectOpenAsync(string tenant)
    {
        await Expect(Page).ToHaveURLAsync(new Regex($"/tenancy/{Regex.Escape(tenant)}/regions$"));
        await Expect(AllowedForm).ToBeVisibleAsync();
        await Expect(T1Pickers.Definition(shell.Content, "Resident in")).ToBeVisibleAsync();
    }

    /// <summary>
    /// Authorizes exactly <paramref name="regions"/> for <paramref name="tenant"/>: adds each one the
    /// picker does not already hold, then saves. Only additions are made, so nothing is revoked.
    /// </summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="regions">The regions the tenant may use.</param>
    public async Task AllowAsync(string tenant, IReadOnlyList<string> regions)
    {
        ArgumentNullException.ThrowIfNull(regions);
        var chips = T1Pickers.Chips(AllowedForm, "Allowed region ids");
        foreach (var region in regions)
        {
            if (await chips.CountAsync() == 0 || !(await chips.InnerTextAsync()).Contains(region, StringComparison.Ordinal))
            {
                await T1Pickers.AddValueAsync(AllowedForm, "Allowed region ids", region);
            }
        }

        await AllowedForm.GetByRole(AriaRole.Button, new() { Name = "Save allowed regions", Exact = true }).ClickAsync();
        await T1Pickers.ExpectToastAsync(shell.Toasts, $"Tenant {tenant} is allowed");
        var allowed = T1Pickers.Definition(shell.Content, "Allowed");
        foreach (var region in regions)
        {
            await Expect(allowed).ToContainTextAsync(region);
        }
    }

    /// <summary>
    /// Makes <paramref name="region"/> resident when it is not already, and applies the residency.
    /// </summary>
    /// <param name="region">The region.</param>
    public async Task ResideAsync(string region)
    {
        if (await shell.IsCompactAsync())
        {
            await Table.GetByRole(AriaRole.Button).Filter(new() { HasText = region }).First.ClickAsync();
            await Expect(Page.GetByRole(AriaRole.Dialog, new() { Name = region, Exact = true })).ToBeVisibleAsync();
        }

        var box = Page.GetByRole(AriaRole.Checkbox, new() { Name = $"Resident in {region}", Exact = true });
        if (!await box.IsCheckedAsync())
        {
            await box.CheckAsync();
        }

        var sheet = Page.GetByRole(AriaRole.Dialog, new() { Name = region, Exact = true });
        if (await sheet.CountAsync() > 0 && await sheet.IsVisibleAsync())
        {
            await Page.Keyboard.PressAsync("Escape");
            await Expect(sheet).ToBeHiddenAsync();
        }

        var apply = shell.Content.GetByRole(AriaRole.Button, new() { Name = "Apply residency", Exact = true });
        if (await apply.IsEnabledAsync())
        {
            await apply.ClickAsync();
            await Expect(apply).ToBeDisabledAsync();
        }
    }

    /// <summary>Expects the tenant to be resident in <paramref name="region"/> and Online there.</summary>
    /// <param name="region">The region.</param>
    public async Task ExpectResidentOnlineAsync(string region)
    {
        await Expect(T1Pickers.Definition(shell.Content, "Resident in")).ToContainTextAsync(region);
        var row = Table.Locator("tr, li").Filter(new() { HasText = region }).First;
        await Expect(row.Locator(".lt-pill__text")).ToHaveTextAsync("Online", new() { Timeout = OnlinePatience });
    }
}
