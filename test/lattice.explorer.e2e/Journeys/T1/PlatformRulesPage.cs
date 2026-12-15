using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Auth;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;

/// <summary>
/// The platform rule list (<c>/access/rules</c>) as the platform operator drives it for a
/// tenant: the New rule editor, its tree, cluster-wide and tenant-capability scopes, and the
/// refusal of a tenant-wide platform rule.
/// </summary>
/// <param name="session">The platform operator's session.</param>
internal sealed class PlatformRulesPage(PersonaSession session)
{
    /// <summary>The checklist's label of each operation, in the editor's order.</summary>
    private static readonly (LatticeOperation Flag, string Label)[] OperationLabels =
    [
        (LatticeOperation.Read, "Read"),
        (LatticeOperation.Write, "Write"),
        (LatticeOperation.Delete, "Delete"),
        (LatticeOperation.RangeRead, "Range read"),
        (LatticeOperation.RangeDelete, "Range delete"),
        (LatticeOperation.CrdtApply, "CRDT apply"),
        (LatticeOperation.AtomicWrite, "Atomic write"),
        (LatticeOperation.BulkLoad, "Bulk load"),
        (LatticeOperation.Admin, "Admin"),
        (LatticeOperation.Backup, "Backup"),
        (LatticeOperation.Restore, "Restore"),
        (LatticeOperation.SchemaAdmin, "Schema admin"),
        (LatticeOperation.Replication, "Replication"),
        (LatticeOperation.TreeLifecycle, "Tree lifecycle"),
        (LatticeOperation.Telemetry, "Telemetry"),
        (LatticeOperation.AppInstall, "App install"),
    ];

    private IPage Page => session.Page;

    private ILocator Content => session.Shell.Content;

    /// <summary>The New rule editor.</summary>
    public ILocator NewRuleDialog => Page.GetByRole(AriaRole.Dialog, new() { Name = "New rule" });

    /// <summary>The rule list.</summary>
    public ILocator Table => Content.Locator(".lt-table-frame, .lt-table-list").First;

    private ILocator Editor => NewRuleDialog.Locator("form.lt-access-form");

    /// <summary>Opens the platform rule list.</summary>
    public async Task OpenAsync()
    {
        await session.Shell.GotoAsync("/access/rules");
        await Expect(Page).ToHaveURLAsync(new Regex("/access/rules$"));
        await Expect(Content.Locator(".lt-access-count[role=status]")).ToBeVisibleAsync();
    }

    /// <summary>Opens the New rule editor with the list's <b>New rule</b> button.</summary>
    public async Task OpenCreateAsync()
    {
        await Content.GetByRole(AriaRole.Button, new() { Name = "New rule", Exact = true }).ClickAsync();
        await Expect(NewRuleDialog).ToBeVisibleAsync();
    }

    /// <summary>
    /// Fills the New rule editor with one record of a pinned rule: an Allow for its user; its
    /// one tree, the cluster-wide scope, or a tenant's capability scope; and its operations.
    /// </summary>
    /// <param name="rule">The record.</param>
    public async Task FillAsync(PinnedRule rule)
    {
        ArgumentNullException.ThrowIfNull(rule);
        var editor = Editor;
        await Expect(editor.GetByRole(AriaRole.Combobox, new() { Name = "Effect", Exact = true })).ToHaveValueAsync("allow");
        await editor.GetByRole(AriaRole.Combobox, new() { Name = "Subject kind", Exact = true }).SelectOptionAsync("user");
        await T1Pickers.PickOrTypeAsync(Page, editor.GetByRole(AriaRole.Combobox, new() { Name = "Subject", Exact = true }), rule.Subject.Id);

        var scope = editor.GetByRole(AriaRole.Combobox, new() { Name = "Scope", Exact = true });
        if (rule.TreeId == LatticeScope.ClusterWideTreeId)
        {
            await scope.SelectOptionAsync("cluster");
            await Expect(editor.GetByRole(AriaRole.Combobox, new() { Name = "Tree", Exact = true })).ToHaveCountAsync(0);
        }
        else if (TenantOfCapability(rule.TreeId) is { } tenant)
        {
            await scope.SelectOptionAsync("tenant-capability");
            await T1Pickers.PickOrTypeAsync(Page, editor.GetByRole(AriaRole.Combobox, new() { Name = "Tenant", Exact = true }), tenant);
        }
        else
        {
            await Expect(scope).ToHaveValueAsync("tree");
            await T1Pickers.NameAsync(editor.GetByRole(AriaRole.Combobox, new() { Name = "Tree", Exact = true }), rule.TreeId);
        }

        // The id last: the field checks it against the rules already governing the chosen scope.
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
    }

    /// <summary>Saves the New rule editor and waits for the rule in the list.</summary>
    /// <param name="rule">The record it holds.</param>
    public async Task SaveAsync(PinnedRule rule)
    {
        ArgumentNullException.ThrowIfNull(rule);
        await NewRuleDialog.GetByRole(AriaRole.Button, new() { Name = "Save rule", Exact = true }).ClickAsync();
        await Expect(NewRuleDialog).ToBeHiddenAsync();
        await T1Pickers.ExpectToastAsync(session.Shell.Toasts, $"Rule {rule.RuleId} saved.");
        await Expect(Table).ToContainTextAsync(rule.RuleId);
    }

    /// <summary>
    /// Tries to save a tenant-wide platform rule (<c>t/{tenant}/*</c>) and expects the editor to
    /// refuse it, since tenant-wide rules belong to the tenant tier; then cancels.
    /// </summary>
    /// <param name="rule">The tenant-wide record to try.</param>
    /// <param name="refused">Runs once the refusal shows: its screenshot.</param>
    public async Task AttemptRefusedAsync(PinnedRule rule, Func<Task> refused)
    {
        ArgumentNullException.ThrowIfNull(rule);
        ArgumentNullException.ThrowIfNull(refused);
        await OpenCreateAsync();
        await FillAsync(rule);
        await NewRuleDialog.GetByRole(AriaRole.Button, new() { Name = "Save rule", Exact = true }).ClickAsync();
        var error = NewRuleDialog.Locator("p.lt-access-form__error[data-lt-field=form]");
        await Expect(error).ToContainTextAsync("tenant-wide scope");
        await Expect(NewRuleDialog).ToBeVisibleAsync();
        await refused();
        await NewRuleDialog.GetByRole(AriaRole.Button, new() { Name = "Cancel", Exact = true }).ClickAsync();
        await Expect(NewRuleDialog).ToBeHiddenAsync();
    }

    private static string? TenantOfCapability(string treeId)
    {
        foreach (var tenant in new[] { Story.StoryNames.Fabrikam.Tenants.Acme, Story.StoryNames.Fabrikam.Tenants.Globex })
        {
            if (treeId == FabrikamAccess.TenantTelemetryScope(tenant))
            {
                return tenant;
            }
        }

        return null;
    }
}
