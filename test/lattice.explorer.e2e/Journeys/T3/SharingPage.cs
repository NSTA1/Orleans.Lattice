using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Estate;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T3;

/// <summary>
/// A tenant's Cross-tenant grants section, driven the way its administrators use it:
/// offer a grant, approve or reject an offer, revoke an active grant, read both tables.
/// </summary>
/// <param name="session">The session the section is open in.</param>
internal sealed class SharingPage(PersonaSession session)
{
    /// <summary>The grants section of <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The tenant.</param>
    public ILocator Section(string tenant) =>
        session.Shell.Content.Locator($"section[aria-labelledby=\"tenancy-grants-heading-{tenant}\"]");

    /// <summary>The table of grants offered to <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The tenant.</param>
    public ILocator Received(string tenant) => Tables(tenant).Nth(0);

    /// <summary>The table of grants <paramref name="tenant"/> has offered.</summary>
    /// <param name="tenant">The tenant.</param>
    public ILocator Issued(string tenant) => Tables(tenant).Nth(1);

    private ILocator Tables(string tenant) =>
        Section(tenant).Locator(".lt-table-frame, .lt-table-list, .lt-table-empty");

    private ILocator OfferButton(string tenant) =>
        Section(tenant).Locator("[data-lt-command=\"tenancy.offer-grant\"]");

    /// <summary>Opens the tenant's own Sharing view, as a tenant administrator sees it.</summary>
    /// <param name="tenant">The tenant.</param>
    public async Task OpenTenantAsync(string tenant)
    {
        await session.Shell.GotoAsync($"/t/{tenant}/tenancy/sharing");
        await WaitForTablesAsync(tenant);
    }

    /// <summary>Opens the operator's view of a tenant's grants.</summary>
    /// <param name="tenant">The tenant.</param>
    /// <param name="sub">The sub-route: <c>sharing</c> or <c>grants</c>.</param>
    public async Task OpenOperatorAsync(string tenant, string sub)
    {
        await session.Shell.GotoAsync($"/tenancy/{tenant}/{sub}");
        await WaitForTablesAsync(tenant);
    }

    private async Task WaitForTablesAsync(string tenant)
    {
        await Expect(Section(tenant)).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await Expect(Tables(tenant)).ToHaveCountAsync(2, new() { Timeout = PanelSettled.BoundMs });
    }

    /// <summary>
    /// The rows of <paramref name="table"/> naming <paramref name="other"/>, holding
    /// <paramref name="scope"/>, in <paramref name="state"/>.
    /// </summary>
    /// <param name="table">A grant table.</param>
    /// <param name="other">The other tenant's id.</param>
    /// <param name="scope">The grant's scope.</param>
    /// <param name="state">The state label.</param>
    public static ILocator Rows(ILocator table, string other, string scope, string state) =>
        table.Locator("tr.lt-table__row, li.lt-table-list__row")
            .Filter(new() { HasText = other })
            .Filter(new() { HasText = scope })
            .Filter(new() { HasText = state });

    /// <summary>Whether <paramref name="table"/> lists a matching grant.</summary>
    /// <param name="table">A grant table.</param>
    /// <param name="other">The other tenant's id.</param>
    /// <param name="scope">The grant's scope.</param>
    /// <param name="state">The state label.</param>
    public static async Task<bool> HasGrantAsync(ILocator table, string other, string scope, string state) =>
        await Rows(table, other, scope, state).CountAsync() > 0;

    /// <summary>Waits until <paramref name="table"/> lists a matching grant.</summary>
    /// <param name="table">A grant table.</param>
    /// <param name="other">The other tenant's id.</param>
    /// <param name="scope">The grant's scope.</param>
    /// <param name="state">The state label.</param>
    public static Task ExpectGrantAsync(ILocator table, string other, string scope, string state) =>
        Expect(Rows(table, other, scope, state).First).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });

    /// <summary>Offers <paramref name="grantee"/> a grant on <paramref name="scope"/>.</summary>
    /// <param name="tenant">The granting tenant.</param>
    /// <param name="grantee">The receiving tenant.</param>
    /// <param name="scope">The scope.</param>
    /// <param name="access">The access label: Read, Write, or Read and write.</param>
    /// <param name="filled">Runs once the dialog is filled in: its screenshot.</param>
    public async Task OfferAsync(string tenant, string grantee, string scope, string access, Func<Task> filled)
    {
        ArgumentNullException.ThrowIfNull(filled);
        await Expect(OfferButton(tenant)).ToBeEnabledAsync(new() { Timeout = PanelSettled.BoundMs });
        await OfferButton(tenant).ClickAsync();
        var dialog = session.Page.GetByRole(AriaRole.Dialog, new() { Name = "Offer a grant" });
        await Expect(dialog).ToBeVisibleAsync();
        await T1Pickers.PickOrTypeAsync(session.Page, dialog.GetByRole(AriaRole.Combobox, new() { Name = "To tenant", Exact = true }), grantee);
        await T1Pickers.PickOrTypeAsync(session.Page, dialog.GetByRole(AriaRole.Combobox, new() { Name = "Scope", Exact = true }), scope);
        await dialog.GetByLabel("Access", new() { Exact = true }).SelectOptionAsync(new SelectOptionValue { Label = access });
        await filled();
        await dialog.GetByRole(AriaRole.Button, new() { Name = "Offer grant", Exact = true }).ClickAsync();
        await T1Pickers.ExpectToastAsync(
            session.Shell.Toasts,
            $"Offered {scope} to tenant {grantee}. It takes effect once tenant {grantee} approves.");
        await Expect(dialog).ToHaveCountAsync(0);
        await ExpectGrantAsync(Issued(tenant), grantee, scope, "Pending");
    }

    /// <summary>Approves the pending offer of <paramref name="scope"/> from <paramref name="granter"/>.</summary>
    /// <param name="tenant">The receiving tenant.</param>
    /// <param name="granter">The granting tenant.</param>
    /// <param name="scope">The scope.</param>
    /// <param name="toast">The toast the approval raises.</param>
    public async Task ApproveAsync(string tenant, string granter, string scope, string toast)
    {
        var button = await RowActionAsync(Received(tenant), granter, scope, "Pending", $"From {granter}", "Approve");
        await button.ClickAsync();
        await T1Pickers.ExpectToastAsync(session.Shell.Toasts, toast);
        await CloseSheetAsync($"From {granter}");
        await ExpectGrantAsync(Received(tenant), granter, scope, "Active");
    }

    /// <summary>Rejects the pending offer of <paramref name="scope"/> from <paramref name="granter"/>.</summary>
    /// <param name="tenant">The receiving tenant.</param>
    /// <param name="granter">The granting tenant.</param>
    /// <param name="scope">The scope.</param>
    /// <param name="confirming">Runs once the confirmation is open: its screenshot.</param>
    public async Task RejectAsync(string tenant, string granter, string scope, Func<Task> confirming)
    {
        ArgumentNullException.ThrowIfNull(confirming);
        var button = await RowActionAsync(Received(tenant), granter, scope, "Pending", $"From {granter}", "Reject");
        await button.ClickAsync();
        var dialog = session.Page.GetByRole(AriaRole.Alertdialog, new() { Name = "Reject the offer?" });
        await Expect(dialog).ToBeVisibleAsync();
        await confirming();
        await dialog.GetByRole(AriaRole.Button, new() { Name = "Reject", Exact = true }).ClickAsync();
        await Expect(dialog).ToBeHiddenAsync();
        await T1Pickers.ExpectToastAsync(session.Shell.Toasts, $"Rejected the offer of {scope} from tenant {granter}.");
        await CloseSheetAsync($"From {granter}");
        await ExpectGrantAsync(Received(tenant), granter, scope, "Rejected");
    }

    /// <summary>Revokes the active grant of <paramref name="scope"/> this tenant offered <paramref name="grantee"/>.</summary>
    /// <param name="tenant">The granting tenant.</param>
    /// <param name="grantee">The receiving tenant.</param>
    /// <param name="scope">The scope.</param>
    /// <param name="armed">Runs once the confirmation is armed: its screenshot.</param>
    public async Task RevokeIssuedAsync(string tenant, string grantee, string scope, Func<Task> armed)
    {
        var button = await RowActionAsync(Issued(tenant), grantee, scope, "Active", $"To {grantee}", "Revoke");
        await button.ClickAsync();
        await T1Pickers.ConfirmDestructiveAsync(session.Page, "Revoke a grant", "Tenant name", grantee, "Revoke", armed);
        await T1Pickers.ExpectToastAsync(session.Shell.Toasts, $"Revoked. Tenant {grantee} no longer has access to {scope}.");
        await CloseSheetAsync($"To {grantee}");
        await ExpectGrantAsync(Issued(tenant), grantee, scope, "Revoked");
    }

    private async Task<ILocator> RowActionAsync(ILocator table, string other, string scope, string state, string sheetTitle, string action)
    {
        var row = Rows(table, other, scope, state).First;
        await Expect(row).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        if (!await session.Shell.IsCompactAsync())
        {
            return row.GetByRole(AriaRole.Button, new() { Name = action, Exact = true });
        }

        await row.GetByRole(AriaRole.Button).First.ClickAsync();
        var sheet = session.Page.GetByRole(AriaRole.Dialog, new() { Name = sheetTitle, Exact = true });
        await Expect(sheet).ToBeVisibleAsync();
        return sheet.GetByRole(AriaRole.Button, new() { Name = action, Exact = true });
    }

    private async Task CloseSheetAsync(string sheetTitle)
    {
        var sheet = session.Page.GetByRole(AriaRole.Dialog, new() { Name = sheetTitle, Exact = true });
        if (await sheet.CountAsync() > 0 && await sheet.IsVisibleAsync())
        {
            await session.Page.Keyboard.PressAsync("Escape");
            await Expect(sheet).ToBeHiddenAsync();
        }
    }
}
