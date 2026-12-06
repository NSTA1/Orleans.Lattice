using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Shell;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T5;

/// <summary>
/// One tenant's page (<c>/tenancy/{tenant}</c>) as a platform operator sees it: its state, and
/// the lifecycle actions that suspend, resume and delete it.
/// </summary>
/// <param name="shell">The shell of the session driving the page.</param>
internal sealed class TenantLifecyclePage(ShellPage shell)
{
    private IPage Page => shell.Page;

    /// <summary>The tenant's state pill.</summary>
    public ILocator State => T1Pickers.Definition(shell.Content, "State").Locator(".lt-pill__text");

    /// <summary>The page's lifecycle section.</summary>
    public ILocator Lifecycle => shell.Content.Locator("section[aria-labelledby=tenancy-lifecycle-heading]");

    /// <summary>
    /// The tenant's State definition: a pill when the operator holds one of its admin subjects,
    /// otherwise a note that it is not listed for them.
    /// </summary>
    public ILocator StateDefinition => T1Pickers.Definition(shell.Content, "State");

    /// <summary>
    /// Whether <paramref name="tenant"/> exists: its page shows the lifecycle section, or the
    /// not-found page when it has none. The tenancy directory cannot answer this, because it
    /// lists only the tenants whose admin subjects the caller holds.
    /// </summary>
    /// <param name="tenant">The tenant id.</param>
    /// <returns>Whether the tenant exists.</returns>
    public async Task<bool> ExistsAsync(string tenant)
    {
        await shell.GotoAsync($"/tenancy/{tenant}");
        var notFound = shell.Content.GetByText(ShellPage.NotFoundHeading);
        await Expect(Lifecycle.Or(notFound)).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        return await Lifecycle.IsVisibleAsync();
    }

    /// <summary>Opens the page of <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    public async Task OpenAsync(string tenant)
    {
        await shell.GotoAsync($"/tenancy/{tenant}");
        await Expect(Page).ToHaveURLAsync(new Regex($"/tenancy/{Regex.Escape(tenant)}$"));
        await Expect(Lifecycle).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await Expect(StateDefinition).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
    }

    /// <summary>Whether the page offers to suspend the tenant: it is not known to be suspended.</summary>
    public Task<bool> CanSuspendAsync() =>
        Lifecycle.GetByRole(AriaRole.Button, new() { Name = "Suspend tenant", Exact = true }).IsVisibleAsync();

    /// <summary>Suspends <paramref name="tenant"/>, confirming it.</summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="confirming">Runs while the confirmation is open: its screenshot.</param>
    public async Task SuspendAsync(string tenant, Func<Task> confirming)
    {
        ArgumentNullException.ThrowIfNull(confirming);
        await Lifecycle.GetByRole(AriaRole.Button, new() { Name = "Suspend tenant", Exact = true }).ClickAsync();
        var dialog = Page.GetByRole(AriaRole.Alertdialog, new() { Name = $"Suspend tenant {tenant}?" });
        await Expect(dialog).ToBeVisibleAsync();
        await confirming();
        await dialog.GetByRole(AriaRole.Button, new() { Name = "Suspend", Exact = true }).ClickAsync();
        await Expect(dialog).ToBeHiddenAsync();
        await ExpectStatusToastAsync(tenant, "suspended");
        await Expect(State).ToHaveTextAsync("Suspended");
    }

    /// <summary>Resumes <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    public async Task ResumeAsync(string tenant)
    {
        await Lifecycle.GetByRole(AriaRole.Button, new() { Name = "Resume tenant", Exact = true }).ClickAsync();
        await ExpectStatusToastAsync(tenant, "active");
        await Expect(State).ToHaveTextAsync("Active");
    }

    // A tenant whose admin subjects the operator does not hold shows no state until it is
    // changed, so the change may report that the tenant was already in the target state.
    private async Task ExpectStatusToastAsync(string tenant, string state)
    {
        var text = new Regex($"^Tenant {Regex.Escape(tenant)} (is|was already) {state}\\.$");
        await Expect(shell.Toasts.Filter(new() { HasTextRegex = text }).Last).ToBeVisibleAsync();
        var dismiss = Page.GetByRole(AriaRole.Button, new() { NameRegex = new Regex($"^Dismiss: Tenant {Regex.Escape(tenant)} (is|was already) {state}\\.$") });
        for (var remaining = await dismiss.CountAsync(); remaining > 0; remaining--)
        {
            await dismiss.First.ClickAsync();
        }

        await Expect(dismiss).ToHaveCountAsync(0);
    }

    /// <summary>Deletes <paramref name="tenant"/>, typing its name to confirm, and expects the directory.</summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="armed">Runs once the confirmation is armed: its screenshot.</param>
    public async Task DeleteAsync(string tenant, Func<Task> armed)
    {
        await Lifecycle.GetByRole(AriaRole.Button, new() { Name = "Delete tenant", Exact = true }).ClickAsync();
        await T1Pickers.ConfirmDestructiveAsync(Page, "Delete a tenant", "Tenant name", tenant, "Delete tenant", armed);
        await T1Pickers.ExpectToastAsync(shell.Toasts, $"Tenant {tenant} deleted;");
        await Expect(Page).ToHaveURLAsync(new Regex("/tenancy/?$"), new() { Timeout = PanelSettled.BoundMs });
    }
}
