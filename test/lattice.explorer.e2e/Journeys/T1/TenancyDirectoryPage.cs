using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Shell;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;

/// <summary>
/// The tenancy directory at <c>/tenancy</c>: the tenants table, the <b>New tenant</b> dialog
/// and the <b>Set a tenant's regions</b> dialog.
/// </summary>
/// <param name="shell">The shell the page belongs to.</param>
internal sealed class TenancyDirectoryPage(ShellPage shell)
{
    /// <summary>The directory's route.</summary>
    public const string Path = "/tenancy";

    /// <summary>
    /// The tenants table: the region that frames it wide and holds its row list compact, both
    /// labelled by the table's caption.
    /// </summary>
    public ILocator Table => shell.Content.GetByRole(AriaRole.Region, new() { Name = "Tenants", Exact = true });

    /// <summary>The <b>New tenant</b> dialog.</summary>
    public ILocator CreateDialog => shell.Page.GetByRole(AriaRole.Dialog, new() { Name = "New tenant", Exact = true });

    /// <summary>The <b>Set a tenant's regions</b> dialog.</summary>
    public ILocator SetRegionsDialog => shell.Page.GetByRole(AriaRole.Dialog, new() { Name = "Set a tenant's regions", Exact = true });

    /// <summary>Opens the directory and waits for its tenants.</summary>
    public async Task OpenAsync()
    {
        await shell.GotoAsync(Path);
        await shell.ExpectHeadingAsync("Tenancy");
        await Expect(shell.Content.GetByRole(AriaRole.Button, new() { Name = "New tenant", Exact = true })).ToBeVisibleAsync();
    }

    /// <summary>
    /// Waits until the directory lists <paramref name="tenant"/>. Call it with a tenant that is
    /// known to exist before <see cref="ListsAsync"/>, which reads the table as it stands and so
    /// would report a tenant absent while the rows are still loading.
    /// </summary>
    /// <param name="tenant">The tenant id.</param>
    public Task ExpectListsAsync(string tenant) =>
        Expect(shell.Content.GetByText(TenantLink(tenant))).Not.ToHaveCountAsync(0);

    /// <summary>Whether the directory lists <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    public async Task<bool> ListsAsync(string tenant) =>
        await shell.Content.GetByText(TenantLink(tenant)).CountAsync() > 0;

    /// <summary>Opens the <b>New tenant</b> dialog from its button.</summary>
    public async Task OpenCreateAsync()
    {
        await shell.Content.GetByRole(AriaRole.Button, new() { Name = "New tenant", Exact = true }).ClickAsync();
        await Expect(CreateDialog).ToBeVisibleAsync();
    }

    /// <summary>
    /// Fills the open <b>New tenant</b> dialog: the id, its admin subjects, the regions it may
    /// use and the ones it starts resident in.
    /// </summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="admin">Its first admin subject.</param>
    /// <param name="allowed">The regions it may use.</param>
    /// <param name="resident">The regions it starts resident in.</param>
    public async Task FillCreateAsync(string tenant, string admin, IReadOnlyList<string> allowed, IReadOnlyList<string> resident)
    {
        ArgumentNullException.ThrowIfNull(allowed);
        ArgumentNullException.ThrowIfNull(resident);
        var dialog = CreateDialog;
        await dialog.GetByRole(AriaRole.Textbox, new() { Name = "Tenant id", Exact = true }).FillAsync(tenant);
        await T1Pickers.AddValueAsync(dialog, "Admin subjects (optional)", admin);
        foreach (var region in allowed)
        {
            await T1Pickers.AddValueAsync(dialog, "Allowed regions (optional)", region);
        }

        await Expect(dialog.GetByRole(AriaRole.Combobox, new() { Name = "Initial residency (optional)", Exact = true })).ToBeEnabledAsync();
        foreach (var region in resident)
        {
            await T1Pickers.AddValueAsync(dialog, "Initial residency (optional)", region);
        }
    }

    /// <summary>Submits the <b>New tenant</b> dialog and waits for the creation toast.</summary>
    /// <param name="tenant">The tenant id.</param>
    public async Task SubmitCreateAsync(string tenant)
    {
        await CreateDialog.GetByRole(AriaRole.Button, new() { Name = "Create tenant", Exact = true }).ClickAsync();
        await Expect(CreateDialog).ToBeHiddenAsync();
        await T1Pickers.ExpectToastAsync(shell.Toasts, $"Tenant {tenant} created");
    }

    /// <summary>Picks <paramref name="tenant"/> in the open <b>Set a tenant's regions</b> dialog and follows it to the tenant's regions.</summary>
    /// <param name="tenant">The tenant id.</param>
    public async Task OpenRegionsOfAsync(string tenant)
    {
        await Expect(SetRegionsDialog).ToBeVisibleAsync();
        await T1Pickers.ChooseAsync(shell.Page, SetRegionsDialog.GetByRole(AriaRole.Combobox, new() { Name = "Tenant", Exact = true }), tenant);
        await SetRegionsDialog.GetByRole(AriaRole.Button, new() { Name = "Open its regions", Exact = true }).ClickAsync();
        await Expect(SetRegionsDialog).ToBeHiddenAsync();
    }

    private static System.Text.RegularExpressions.Regex TenantLink(string tenant) => T1Pickers.Exactly(tenant);
}
