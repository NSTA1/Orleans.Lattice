using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Estate;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T2;

/// <summary>
/// The tenant's Groups view and a group's detail view, driven the way a tenant
/// administrator uses them: list, create, open, add or remove members, delete.
/// </summary>
internal sealed class TenantGroupsPage(PersonaSession session)
{
    public ILocator View(string tenant) =>
        session.Shell.Content.Locator(
            $"section[data-lt-tenant-view=groups][aria-label=\"Groups of tenant {tenant}\"]");

    public ILocator Detail(string tenant, string group) =>
        session.Shell.Content.Locator($"[aria-label=\"Group {group} of tenant {tenant}\"]");

    public ILocator Table(string tenant) =>
        View(tenant).Locator(".lt-table-frame, .lt-table-list, .lt-table-empty, .lt-empty").First;

    public ILocator DetailTable(string tenant, string group) =>
        Detail(tenant, group).Locator(".lt-table-frame, .lt-table-list, .lt-table-empty, .lt-empty").First;

    public async Task OpenAsync(string tenant)
    {
        await session.Shell.GotoAsync($"/t/{tenant}/access/groups");
        await Expect(View(tenant)).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await Expect(Table(tenant)).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
    }

    public async Task<bool> ListsAsync(string tenant, string group)
    {
        await Expect(Table(tenant)).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        return await Table(tenant).GetByText(group, new() { Exact = true }).CountAsync() > 0;
    }

    public async Task CreateAsync(string tenant, string group)
    {
        await View(tenant).GetByRole(AriaRole.Button, new() { Name = "New group" }).ClickAsync();
        var dialog = session.Page.GetByRole(AriaRole.Dialog, new() { Name = "New group" });
        await Expect(dialog).ToBeVisibleAsync();
        await dialog.GetByLabel("Group name", new() { Exact = true }).FillAsync(group);
        await dialog.GetByRole(AriaRole.Button, new() { Name = "Create group" }).ClickAsync();
        await T1Pickers.ExpectToastAsync(session.Shell.Toasts, $"Group {group} created.");
    }

    public async Task OpenDetailAsync(string tenant, string group)
    {
        await session.Shell.GotoAsync($"/t/{tenant}/access/groups/{group}");
        await Expect(Detail(tenant, group)).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await Expect(DetailTable(tenant, group)).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
    }

    public async Task<bool> HasMemberAsync(string tenant, string group, string member)
    {
        await Expect(DetailTable(tenant, group)).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        return await DetailTable(tenant, group).GetByText(member, new() { Exact = true }).CountAsync() > 0;
    }

    public ILocator AddMe(string tenant, string group) =>
        Detail(tenant, group).Locator("div[data-lt-add-me=true]")
            .GetByRole(AriaRole.Button, new() { Name = "Add me to this group" });

    public async Task AddMemberAsync(string tenant, string group, string member)
    {
        var box = Detail(tenant, group).GetByRole(AriaRole.Combobox, new() { Name = "Member", Exact = true });
        await T1Pickers.PickOrTypeAsync(session.Page, box, member);
        await Detail(tenant, group).GetByRole(AriaRole.Button, new() { Name = "Add member" }).ClickAsync();
        await T1Pickers.ExpectToastAsync(session.Shell.Toasts, $"{member} added to {group}.");
        await Expect(DetailTable(tenant, group).GetByText(member, new() { Exact = true }).First)
            .ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
    }

    public async Task RemoveMemberAsync(string tenant, string group, string member)
    {
        var remove = await T1Pickers.RemoveButtonAsync(
            session.Page, DetailTable(tenant, group), member, await session.Shell.IsCompactAsync(), "Remove member");
        await remove.ClickAsync();
        await T1Pickers.ConfirmDestructiveAsync(
            session.Page, "Remove this member", "Member name", member, "Remove member",
            () => Task.CompletedTask);
        await T1Pickers.ExpectToastAsync(session.Shell.Toasts, $"{member} removed from {group}.");
        await Expect(DetailTable(tenant, group).GetByText(member, new() { Exact = true }))
            .ToHaveCountAsync(0, new() { Timeout = PanelSettled.BoundMs });
    }

    public async Task DeleteAsync(string tenant, string group, Func<Task> armed)
    {
        if (await session.Shell.IsCompactAsync())
        {
            await Table(tenant).GetByRole(AriaRole.Button).Filter(new() { HasText = group }).First.ClickAsync();
            var sheet = session.Page.GetByRole(AriaRole.Dialog, new() { Name = group, Exact = true });
            await Expect(sheet).ToBeVisibleAsync();
            await sheet.GetByRole(AriaRole.Button, new() { Name = "Delete group", Exact = true }).ClickAsync();
        }
        else
        {
            await Table(tenant).GetByRole(AriaRole.Button, new() { Name = $"Delete {group}", Exact = true }).ClickAsync();
        }

        await Expect(session.Page.Locator("div[data-lt-cascade=ready]"))
            .ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await T1Pickers.ConfirmDestructiveAsync(
            session.Page, "Delete this group", "Group name", group, "Delete group", armed);
        await Expect(Table(tenant).GetByText(group, new() { Exact = true }))
            .ToHaveCountAsync(0, new() { Timeout = PanelSettled.BoundMs });
    }

    internal static Regex GroupPath(string tenant, string group) =>
        new($"/t/{Regex.Escape(tenant)}/access/groups/{Regex.Escape(group)}$");
}
