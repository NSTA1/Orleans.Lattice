using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T2;

/// <summary>
/// The caller's own view of one tenant (<c>/t/{tenant}/tenancy</c>): its state, the caller's
/// standing in it, and its quota use.
/// </summary>
/// <param name="session">The caller's session.</param>
internal sealed class MyTenantPage(PersonaSession session)
{
    /// <summary>Opens the tenancy page of <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    public async Task OpenAsync(string tenant)
    {
        await session.Shell.GotoAsync($"/t/{tenant}/tenancy");
        await Expect(session.Page).ToHaveURLAsync(new Regex($"/t/{Regex.Escape(tenant)}/tenancy"));
        await Expect(session.Shell.Content.GetByRole(AriaRole.Heading, new() { Level = 1, Name = tenant, Exact = true }))
            .ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
    }

    /// <summary>The definition of <paramref name="term"/>.</summary>
    /// <param name="term">The term.</param>
    public ILocator Definition(string term) => T1Pickers.Definition(session.Shell.Content, term);

    /// <summary>The Quota use headline.</summary>
    public async Task<string> QuotaUseAsync()
    {
        var use = Definition("Quota use");
        await Expect(use).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        return (await use.InnerTextAsync()).Trim();
    }
}
