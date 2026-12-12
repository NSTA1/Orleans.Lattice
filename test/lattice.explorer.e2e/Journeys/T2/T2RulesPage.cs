using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T2;

/// <summary>
/// One tenant's rules (<c>/t/{tenant}/access/rules</c>) and a rule's detail
/// (<c>/t/{tenant}/access/rules/{id}</c>) as T2's tenant administrator drives them: group
/// rules authored with the suggested id, edited, inspected through their history, and deleted.
/// </summary>
/// <param name="session">The tenant administrator's session.</param>
internal sealed class T2RulesPage(PersonaSession session)
{
    private IPage Page => session.Page;

    /// <summary>The rules view of <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    public ILocator View(string tenant) =>
        session.Shell.Content.Locator($"section[data-lt-tenant-view=rules][aria-label=\"Rules of tenant {tenant}\"]");

    /// <summary>The platform layer of the rules view.</summary>
    /// <param name="tenant">The tenant id.</param>
    public ILocator PlatformLayer(string tenant) => View(tenant).Locator("section[data-lt-rule-layer=platform]");

    /// <summary>The tenant layer of the rules view.</summary>
    /// <param name="tenant">The tenant id.</param>
    public ILocator TenantLayer(string tenant) => View(tenant).Locator("section[data-lt-rule-layer=tenant]");

    /// <summary>The detail of rule <paramref name="ruleId"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="ruleId">The rule id.</param>
    public ILocator Detail(string tenant, string ruleId) =>
        session.Shell.Content.Locator($"section[data-lt-tenant-view=rule][aria-label=\"Rule {ruleId} of tenant {tenant}\"]");

    /// <summary>Opens the rules of <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    public async Task OpenAsync(string tenant)
    {
        await session.Shell.GotoAsync($"/t/{tenant}/access/rules");
        await Expect(Page).ToHaveURLAsync(new Regex($"/t/{Regex.Escape(tenant)}/access/rules$"));
        await Expect(View(tenant)).ToBeVisibleAsync();
    }

    /// <summary>Whether the tenant layer lists <paramref name="ruleId"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="ruleId">The rule id.</param>
    public async Task<bool> ListsAsync(string tenant, string ruleId) =>
        await TenantLayer(tenant).GetByText(T1Pickers.Exactly(ruleId)).CountAsync() > 0;

    /// <summary>
    /// Authors an Allow for the tenant group <paramref name="group"/> on every tree in the
    /// tenant with the operations <paramref name="operationLabels"/>, taking the editor's
    /// suggested id when <paramref name="ruleId"/> is null.
    /// </summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="group">The tenant group the rule names.</param>
    /// <param name="operationLabels">The checklist labels of the operations to grant.</param>
    /// <param name="ruleId">The rule id to type, or null to take the suggestion.</param>
    /// <param name="expectedSuggestion">The suggested id the editor is expected to offer.</param>
    /// <returns>The id the rule was saved under.</returns>
    public async Task<string> AuthorGroupRuleAsync(
        string tenant, string group, IReadOnlyCollection<string> operationLabels, string? ruleId, string? expectedSuggestion = null)
    {
        ArgumentNullException.ThrowIfNull(operationLabels);
        await session.Shell.Content.GetByRole(AriaRole.Button, new() { Name = "New rule", Exact = true }).ClickAsync();
        var dialog = Page.GetByRole(AriaRole.Dialog, new() { Name = "New rule" });
        await Expect(dialog).ToBeVisibleAsync();
        var editor = dialog.Locator($"form[data-lt-tenant-rule-editor=\"{tenant}\"]");
        await Expect(editor).ToBeVisibleAsync();
        await editor.GetByRole(AriaRole.Combobox, new() { Name = "Effect", Exact = true }).SelectOptionAsync("allow");
        await editor.GetByRole(AriaRole.Combobox, new() { Name = "Subject kind", Exact = true }).SelectOptionAsync("tenant-group");
        await T1Pickers.PickOrTypeAsync(Page, editor.GetByRole(AriaRole.Combobox, new() { Name = "Subject", Exact = true }), group);
        await editor.GetByRole(AriaRole.Combobox, new() { Name = "Scope", Exact = true }).SelectOptionAsync("tenant");

        var id = editor.GetByRole(AriaRole.Textbox, new() { Name = "Rule id", Exact = true });
        string saved;
        if (ruleId is null)
        {
            var suggestion = editor.Locator("p[data-lt-suggested-rule-id]");
            await Expect(suggestion).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
            saved = await suggestion.GetAttributeAsync("data-lt-suggested-rule-id")
                ?? throw new InvalidOperationException("The suggested rule id carries no value.");
            if (expectedSuggestion is not null)
            {
                Assert.That(saved, Is.EqualTo(expectedSuggestion), "The editor suggests the rule id the tenant convention derives.");
            }

            await suggestion.GetByRole(AriaRole.Button, new() { Name = "Use suggested id", Exact = true }).ClickAsync();
            await Expect(id).ToHaveValueAsync(saved);
        }
        else
        {
            saved = ruleId;
            await id.FillAsync(ruleId);
            await Expect(id).ToHaveValueAsync(ruleId);
        }

        foreach (var label in operationLabels)
        {
            await editor.GetByLabel(label, new() { Exact = true }).CheckAsync();
        }

        await dialog.GetByRole(AriaRole.Button, new() { Name = "Save rule", Exact = true }).ClickAsync();
        await Expect(dialog).ToBeHiddenAsync();
        await T1Pickers.ExpectToastAsync(session.Shell.Toasts, $"Rule {saved} saved.");
        await Expect(TenantLayer(tenant)).ToContainTextAsync(saved);
        return saved;
    }

    /// <summary>Opens the detail of <paramref name="ruleId"/> from the rules list.</summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="ruleId">The rule id.</param>
    public async Task OpenDetailAsync(string tenant, string ruleId)
    {
        await TenantLayer(tenant).GetByRole(AriaRole.Link, new() { Name = ruleId, Exact = true }).First.ClickAsync();
        await Expect(Page).ToHaveURLAsync(new Regex($"/t/{Regex.Escape(tenant)}/access/rules/{Regex.Escape(ruleId)}$"));
        await Expect(Detail(tenant, ruleId)).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
    }

    /// <summary>Opens the detail of <paramref name="ruleId"/> by its address.</summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="ruleId">The rule id.</param>
    public async Task GotoDetailAsync(string tenant, string ruleId)
    {
        await session.Shell.GotoAsync($"/t/{tenant}/access/rules/{ruleId}");
        await Expect(Detail(tenant, ruleId)).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
    }

    /// <summary>
    /// Edits the open rule, checking <paramref name="operationLabel"/> on if it is off and off if
    /// it is on, and saves it.
    /// </summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="ruleId">The rule id.</param>
    /// <param name="operationLabel">The operation to toggle.</param>
    public async Task ToggleOperationAsync(string tenant, string ruleId, string operationLabel)
    {
        var detail = Detail(tenant, ruleId);
        await Expect(detail.Locator("p[data-lt-rule-layer=tenant]")).ToBeVisibleAsync();
        await detail.GetByRole(AriaRole.Button, new() { Name = "Edit rule", Exact = true }).ClickAsync();
        var dialog = Page.GetByRole(AriaRole.Dialog, new() { Name = "Edit rule" });
        await Expect(dialog).ToBeVisibleAsync();
        await Expect(dialog.GetByRole(AriaRole.Textbox, new() { Name = "Rule id", Exact = true })).ToHaveValueAsync(ruleId);
        var box = dialog.GetByLabel(operationLabel, new() { Exact = true });
        await box.SetCheckedAsync(!await box.IsCheckedAsync());
        await dialog.GetByRole(AriaRole.Button, new() { Name = "Save rule", Exact = true }).ClickAsync();
        await Expect(dialog).ToBeHiddenAsync();
        await T1Pickers.ExpectToastAsync(session.Shell.Toasts, $"Rule {ruleId} saved.");
    }

    /// <summary>
    /// Waits for the open rule's history to settle and expects the tenant
    /// administrator to be told where its revisions are kept: the policy store
    /// is a reserved tree only platform operators may read.
    /// </summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="ruleId">The rule id.</param>
    public async Task ExpectHistoryOperatorOnlyAsync(string tenant, string ruleId)
    {
        var history = Detail(tenant, ruleId).Locator("section[data-lt-rule-history]");
        await Expect(history).Not.ToHaveAttributeAsync("data-lt-rule-history", "loading", new() { Timeout = PanelSettled.BoundMs });
        await Expect(history).ToHaveAttributeAsync("data-lt-rule-history", "unavailable");
        await Expect(history.Locator("p.lt-access-caveat")).ToContainTextAsync("platform operators may read");
    }

    /// <summary>Deletes the open rule from its detail.</summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="ruleId">The rule id.</param>
    /// <param name="armed">Runs once the confirm is armed, before it is clicked.</param>
    public async Task DeleteFromDetailAsync(string tenant, string ruleId, Func<Task> armed)
    {
        await Detail(tenant, ruleId).GetByRole(AriaRole.Button, new() { Name = "Delete rule", Exact = true }).ClickAsync();
        await T1Pickers.ConfirmDestructiveAsync(Page, "Delete this rule", "Rule name", ruleId, "Delete rule", armed);
        await T1Pickers.ExpectToastAsync(session.Shell.Toasts, $"Rule {ruleId} deleted.");
        await Expect(Page).ToHaveURLAsync(new Regex($"/t/{Regex.Escape(tenant)}/access/rules$"), new() { Timeout = PanelSettled.BoundMs });
    }

    /// <summary>
    /// Asserts a platform rule is shown read-only: when the platform layer lists a rule, its
    /// detail is marked as the platform layer and offers neither Edit nor Delete.
    /// </summary>
    /// <param name="tenant">The tenant id.</param>
    /// <returns>Whether a platform rule was inspected.</returns>
    public async Task<bool> ExpectPlatformReadOnlyAsync(string tenant)
    {
        var layer = PlatformLayer(tenant);
        await Expect(layer).ToBeVisibleAsync();
        await Expect(layer.GetByRole(AriaRole.Button, new() { Name = "New rule", Exact = true })).ToHaveCountAsync(0);
        var links = layer.GetByRole(AriaRole.Link);
        if (await links.CountAsync() == 0)
        {
            return false;
        }

        await links.First.ClickAsync();
        var detail = session.Shell.Content.Locator("section[data-lt-tenant-view=rule]");
        await Expect(detail.Locator("p[data-lt-rule-layer=platform]")).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await Expect(detail.GetByRole(AriaRole.Button, new() { Name = "Edit rule", Exact = true })).ToHaveCountAsync(0);
        await Expect(detail.GetByRole(AriaRole.Button, new() { Name = "Delete rule", Exact = true })).ToHaveCountAsync(0);
        return true;
    }
}
