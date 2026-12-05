using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;

/// <summary>
/// The members of one tenant, as its admin sees them (<c>/t/{tenant}/access/members</c>): the
/// member picker and the member table.
/// </summary>
/// <param name="session">The tenant admin's session.</param>
internal sealed class TenantMembersPage(PersonaSession session)
{
    /// <summary>The members view of <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    public ILocator View(string tenant) =>
        session.Shell.Content.Locator($"section[data-lt-tenant-view=members][aria-label=\"Members of tenant {tenant}\"]");

    /// <summary>The member table of <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    public ILocator Table(string tenant) => View(tenant).Locator(".lt-table-frame, .lt-table-list, .lt-table-empty").First;

    /// <summary>Opens the members of <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    public async Task OpenAsync(string tenant)
    {
        await session.Shell.GotoAsync($"/t/{tenant}/access/members");
        await Expect(session.Page).ToHaveURLAsync(new Regex($"/t/{Regex.Escape(tenant)}/access/members"));
        await Expect(View(tenant)).ToBeVisibleAsync();
        await Expect(View(tenant).GetByRole(AriaRole.Button, new() { Name = "Add member", Exact = true })).ToBeVisibleAsync();
    }

    /// <summary>Whether <paramref name="tenant"/>'s member table lists <paramref name="user"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="user">The user id.</param>
    public async Task<bool> ListsAsync(string tenant, string user) =>
        await Table(tenant).GetByText(T1Pickers.Exactly(user)).CountAsync() > 0;

    /// <summary>Adds the cluster user <paramref name="user"/> as a member of <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="user">The user id.</param>
    public async Task AddAsync(string tenant, string user)
    {
        var view = View(tenant);
        await view.GetByRole(AriaRole.Combobox, new() { Name = "Member kind", Exact = true }).SelectOptionAsync("user");
        await T1Pickers.PickOrTypeAsync(session.Page, view.GetByRole(AriaRole.Combobox, new() { Name = "Member", Exact = true }), user);
        await view.GetByRole(AriaRole.Button, new() { Name = "Add member", Exact = true }).ClickAsync();
        await T1Pickers.ExpectToastAsync(session.Shell.Toasts, $"{user} is now a member of tenant {tenant}.");
        await Expect(Table(tenant)).ToContainTextAsync(user);
    }
}
