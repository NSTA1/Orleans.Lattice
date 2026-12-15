using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Api.TenantAdmin;
using Orleans.Lattice.Auth;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;

/// <summary>
/// One tenant's own rules (<c>/t/{tenant}/access/rules</c>) as the tenant's administrator
/// drives them: the New rule editor of the tenant tier, scoped to every tree in the tenant.
/// </summary>
/// <param name="session">The tenant administrator's session.</param>
internal sealed class TenantRulesPage(PersonaSession session)
{
    /// <summary>The tenant checklist's label of each data-plane operation.</summary>
    private static readonly (LatticeOperation Flag, string Label)[] OperationLabels =
    [
        (LatticeOperation.Read, "Read"),
        (LatticeOperation.RangeRead, "Range read"),
        (LatticeOperation.Write, "Write"),
        (LatticeOperation.Delete, "Delete"),
        (LatticeOperation.BulkLoad, "Bulk load"),
        (LatticeOperation.Admin, "Admin"),
        (LatticeOperation.SchemaAdmin, "Schema admin"),
        (LatticeOperation.Backup, "Backup"),
        (LatticeOperation.Restore, "Restore"),
    ];

    private IPage Page => session.Page;

    /// <summary>The rules view of <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    public ILocator View(string tenant) =>
        session.Shell.Content.Locator($"section[data-lt-tenant-view=rules][aria-label=\"Rules of tenant {tenant}\"]");

    /// <summary>The New rule editor.</summary>
    public ILocator NewRuleDialog => Page.GetByRole(AriaRole.Dialog, new() { Name = "New rule" });

    /// <summary>Opens the rules of <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    public async Task OpenAsync(string tenant)
    {
        await session.Shell.GotoAsync($"/t/{tenant}/access/rules");
        await Expect(Page).ToHaveURLAsync(new Regex($"/t/{Regex.Escape(tenant)}/access/rules"));
        await Expect(View(tenant)).ToBeVisibleAsync();
        await Expect(session.Shell.Content.GetByRole(AriaRole.Button, new() { Name = "New rule", Exact = true })).ToBeEnabledAsync();
    }

    /// <summary>Whether the tenant's own rules already list <paramref name="ruleId"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="ruleId">The rule id.</param>
    public async Task<bool> ListsAsync(string tenant, string ruleId) =>
        await View(tenant).Locator("section[data-lt-rule-layer=tenant]").GetByText(T1Pickers.Exactly(ruleId)).CountAsync() > 0;

    /// <summary>
    /// Authors <paramref name="rule"/> for <paramref name="tenant"/>: an Allow for the cluster
    /// user it names, on every tree in the tenant, with its data-plane operations.
    /// </summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="rule">The rule.</param>
    public async Task AuthorAsync(string tenant, TenantRuleDraft rule)
    {
        ArgumentNullException.ThrowIfNull(rule);
        await session.Shell.Content.GetByRole(AriaRole.Button, new() { Name = "New rule", Exact = true }).ClickAsync();
        await Expect(NewRuleDialog).ToBeVisibleAsync();
        var editor = NewRuleDialog.Locator($"form[data-lt-tenant-rule-editor=\"{tenant}\"]");
        await Expect(editor).ToBeVisibleAsync();
        await Expect(editor.GetByRole(AriaRole.Combobox, new() { Name = "Effect", Exact = true })).ToHaveValueAsync("allow");
        await editor.GetByRole(AriaRole.Combobox, new() { Name = "Subject kind", Exact = true }).SelectOptionAsync("user");
        await T1Pickers.PickOrTypeAsync(Page, editor.GetByRole(AriaRole.Combobox, new() { Name = "Subject", Exact = true }), rule.SubjectId);
        await editor.GetByRole(AriaRole.Combobox, new() { Name = "Scope", Exact = true }).SelectOptionAsync("tenant");
        await Expect(editor.GetByRole(AriaRole.Combobox, new() { Name = "Tree", Exact = true })).ToHaveCountAsync(0);

        var id = editor.GetByRole(AriaRole.Textbox, new() { Name = "Rule id", Exact = true });
        await id.FillAsync(rule.RuleId);
        await Expect(id).ToHaveValueAsync(rule.RuleId);

        foreach (var (flag, label) in OperationLabels)
        {
            var box = editor.GetByLabel(label, new() { Exact = true });
            if (rule.Operations.HasFlag(flag))
            {
                await box.CheckAsync();
            }
            else if (await box.IsCheckedAsync())
            {
                await box.UncheckAsync();
            }
        }

        await NewRuleDialog.GetByRole(AriaRole.Button, new() { Name = "Save rule", Exact = true }).ClickAsync();
        await Expect(NewRuleDialog).ToBeHiddenAsync();
        await T1Pickers.ExpectToastAsync(session.Shell.Toasts, $"Rule {rule.RuleId} saved.");
        await Expect(View(tenant)).ToContainTextAsync(rule.RuleId);
    }
}
