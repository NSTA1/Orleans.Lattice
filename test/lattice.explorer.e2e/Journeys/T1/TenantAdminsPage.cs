using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Shell;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;

/// <summary>
/// One tenant's admin subjects (<c>/tenancy/{tenant}/members</c>, or its alias
/// <c>/tenancy/{tenant}/access</c>): add, the protected last admin subject, and a confirmed
/// remove.
/// </summary>
/// <param name="shell">The shell of the session driving the page.</param>
internal sealed class TenantAdminsPage(ShellPage shell)
{
    private IPage Page => shell.Page;

    /// <summary>The admin subjects section, in either of its modes.</summary>
    public ILocator Section => shell.Content.Locator("section[data-lt-admin-set]");

    /// <summary>The admin subjects table.</summary>
    public ILocator Table => Section.Locator(".lt-table-frame, .lt-table-list").First;

    /// <summary>Opens the admin subjects of <paramref name="tenant"/>, at its members route or its access alias.</summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="alias">Whether to use the <c>/access</c> alias.</param>
    public async Task OpenAsync(string tenant, bool alias)
    {
        var sub = alias ? "access" : "members";
        await shell.GotoAsync($"/tenancy/{tenant}/{sub}");
        await Expect(Page).ToHaveURLAsync(new Regex($"/tenancy/{Regex.Escape(tenant)}/{sub}$"));
        await Expect(Section).ToBeVisibleAsync();
        await Expect(Section.GetByRole(AriaRole.Heading, new() { Name = "Admin subjects", Exact = true })).ToBeVisibleAsync();
        await Expect(Section.GetByRole(AriaRole.Button, new() { Name = "Add admin subject", Exact = true })).ToBeVisibleAsync();
    }

    /// <summary>Whether the table lists <paramref name="subject"/>.</summary>
    /// <param name="subject">The user id.</param>
    public async Task<bool> ListsAsync(string subject) =>
        await Table.GetByText(T1Pickers.Exactly(subject)).CountAsync() > 0;

    /// <summary>Adds the user <paramref name="subject"/> as an admin subject and waits for its toast.</summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="subject">The user id.</param>
    public async Task AddAsync(string tenant, string subject)
    {
        if (await Section.GetAttributeAsync("data-lt-admin-set") == "groups")
        {
            await Section.GetByRole(AriaRole.Combobox, new() { Name = "Admin subject kind", Exact = true }).SelectOptionAsync("user");
            await T1Pickers.PickOrTypeAsync(Page, Section.GetByRole(AriaRole.Combobox, new() { Name = "Admin subject", Exact = true }), subject);
        }
        else
        {
            await T1Pickers.PickOrTypeAsync(Page, Section.GetByRole(AriaRole.Combobox, new() { Name = "Subject id", Exact = true }), subject);
        }

        await Section.GetByRole(AriaRole.Button, new() { Name = "Add admin subject", Exact = true }).ClickAsync();
        await T1Pickers.ExpectToastAsync(shell.Toasts, $"{subject} can now administer tenant {tenant}.");
        await Expect(Table).ToContainTextAsync(subject);
    }

    /// <summary>
    /// Expects the last admin subject <paramref name="subject"/> to be protected: its remove is
    /// disabled and the page says a tenant keeps at least one admin subject.
    /// </summary>
    /// <param name="subject">The tenant's only admin subject.</param>
    public async Task ExpectLastAdminProtectedAsync(string subject)
    {
        await Expect(Section.Locator("p.lt-tenancy-note").Filter(new() { HasText = "A tenant keeps at least one admin subject" })).ToBeVisibleAsync();
        var remove = await T1Pickers.RemoveButtonAsync(Page, Table, subject, await shell.IsCompactAsync(), "Remove");
        await Expect(remove).ToBeDisabledAsync();
    }

    /// <summary>Closes a compact row's detail sheet, if one is open.</summary>
    /// <param name="subject">The row's subject.</param>
    public async Task CloseDetailAsync(string subject)
    {
        var sheet = Page.GetByRole(AriaRole.Dialog, new() { Name = subject, Exact = true });
        if (await sheet.CountAsync() > 0 && await sheet.IsVisibleAsync())
        {
            await Page.Keyboard.PressAsync("Escape");
            await Expect(sheet).ToBeHiddenAsync();
        }
    }

    /// <summary>Removes the admin subject <paramref name="subject"/> through its destructive confirmation.</summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="subject">The user id.</param>
    /// <param name="armed">Runs once the confirmation is armed: its screenshot.</param>
    public async Task RemoveAsync(string tenant, string subject, Func<Task> armed)
    {
        var remove = await T1Pickers.RemoveButtonAsync(Page, Table, subject, await shell.IsCompactAsync(), "Remove");
        await Expect(remove).ToBeEnabledAsync();
        await remove.ClickAsync();
        await T1Pickers.ConfirmDestructiveAsync(Page, "Remove an admin subject", "Subject name", subject, "Remove", armed);
        await T1Pickers.ExpectToastAsync(shell.Toasts, $"{subject} can no longer administer tenant {tenant}.");
        await Expect(Table.GetByText(T1Pickers.Exactly(subject))).ToHaveCountAsync(0);
        await Expect(Section.Locator("p[data-lt-admin-refusal=true]")).ToHaveCountAsync(0);
    }
}
