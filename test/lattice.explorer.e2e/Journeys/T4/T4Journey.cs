using System.Globalization;
using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Cast;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts.Fabrikam;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Estate;
using Orleans.Lattice.Explorer.EndToEnd.Tests.FeatureCoverage;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T2;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Pending;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Story;
using static Microsoft.Playwright.Assertions;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Fabrikam;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T4;

/// <summary>
/// T4, the platform operator inside a tenant (#5397): hal switches into acme and sees its
/// access as an operator, explains ari's read through both layers, reads the history of
/// what ada built in T2, caps acme's member set for a moment, finds the tenant-destroying
/// actions absent, reads telemetry across every tenant, and dee is canonicalised out of the
/// default tenant's prefix.
/// </summary>
/// <remarks>
/// The chapter is read-only in effect: the member cap and the member it adds are restored
/// in a <c>finally</c>, so the estate ends as T2 left it.
/// </remarks>
[JourneyChapter("T4", After = new[] { "T1", "T2" })]
public sealed class T4Journey : JourneyChapter
{
    private const string MembersCapLabel = "Tenant members";

    /// <inheritdoc />
    public override async Task RunAsync(ChapterContext context)
    {
        ArgumentNullException.ThrowIfNull(context);

        await using var hal = await context.Estate.SignInAsAsync(Personas.Hal);
        var steps = new T4Steps(hal);
        var shell = hal.Shell;
        var acme = Names.Tenants.Acme;
        var analysts = Names.Groups.AcmeAnalysts;
        var ruleId = FabrikamAccess.AcmeAnalystsRead.RuleId;
        var groups = new TenantGroupsPage(hal);
        var rules = new T2RulesPage(hal);
        var explain = new TenantExplainPage(hal);
        var members = new TenantMembersPage(hal);

        await steps.RunAsync(1, "hal switches into acme and sees its access as a platform operator", async () =>
        {
            await shell.GotoAsync("/");
            await shell.SwitchTenantAsync(acme);
            await Expect(hal.Page).ToHaveURLAsync(new Regex($"/t/{acme}(/|$)"), new() { Timeout = PanelSettled.BoundMs });
            await steps.ShotAsync("switched", "hal switches into acme from the tenant switcher");

            await groups.OpenDetailAsync(acme, analysts);
            await Expect(shell.Content.Locator("nav.lt-access-nav[data-lt-access-scope=tenant]")).ToBeVisibleAsync();
            var note = groups.Detail(acme, analysts).Locator("p.lt-access-caveat[data-lt-operator-note=true]");
            await Expect(note).ToContainTextAsync("as a platform operator");
            await steps.ShotAsync("operator-note", "hal administers acme's access as a platform operator, and is told so");

            await rules.OpenAsync(acme);
            await Expect(rules.PlatformLayer(acme)).ToBeVisibleAsync();
            await Expect(rules.TenantLayer(acme)).ToBeVisibleAsync();
            await steps.ShotAsync("layers", "acme's rules: the platform layer above the tenant's own");
            if (await rules.ExpectPlatformReadOnlyAsync(acme))
            {
                await steps.ShotAsync("platform-rule", "A platform rule seen from inside the tenant is read-only");
            }

            Coverage.Hit("use-case:tenancy/delegated-access");
        });

        await steps.RunAsync(2, "Explain: ari's read is decided by both layers", async () =>
        {
            await explain.OpenAsync(acme);
            await explain.ExplainAsync(acme, Personas.Ari.Id, FabrikamAccess.AcmeExistingTrees[0], "Read");
            await explain.ExpectAllowedByAsync(acme, ruleId);
            var layers = explain.Outcome(acme).Locator("ol.lt-access-layers");
            await Expect(layers.Locator("li[data-lt-layer=platform]")).ToHaveCountAsync(1);
            await Expect(layers.Locator("li[data-lt-layer=tenant]")).ToHaveCountAsync(1);
            await steps.ShotAsync("explain", "The explanation walks the platform layer, then the tenant layer's acme-analysts rule");
            Coverage.Hit("use-case:tenancy/explain-layers");
        });

        await steps.RunAsync(3, "The history of what ada built in T2", async () =>
        {
            // Intended: the group history settles "ready" listing ari, and the rule history
            // "loaded" with ada's revisions. Today the tenant-scoped history read of the sys-
            // stores is refused (PermissionDenied / TreeNotFound), so both sections settle
            // "unavailable" with the denied reason. Only that exact signature is tolerated.
            await new KnownDefect("#6398", "An operator inside a tenant cannot read the tenant's group and rule history").ReproducesAsync(async () =>
            {
                await groups.OpenDetailAsync(acme, analysts);
                var groupHistory = groups.Detail(acme, analysts).Locator("section[data-lt-group-history]");
                await Expect(groupHistory).ToHaveAttributeAsync("data-lt-group-history", "unavailable", new() { Timeout = PanelSettled.BoundMs });
                await Expect(groupHistory).ToContainTextAsync("membership store, which only a platform operator may read");
                await steps.ShotAsync("group-history", "acme-analysts' history is refused to the tenant-scoped read (#6398)");

                await rules.GotoDetailAsync(acme, ruleId);
                var ruleHistory = rules.Detail(acme, ruleId).Locator("section[data-lt-rule-history]");
                await Expect(ruleHistory).ToHaveAttributeAsync("data-lt-rule-history", "unavailable", new() { Timeout = PanelSettled.BoundMs });
                await Expect(ruleHistory).ToContainTextAsync("kept in the cluster's policy store, which platform operators may read");
                await steps.ShotAsync("rule-history", "The acme-analysts rule's revisions are refused to the tenant-scoped read (#6398)");
            });
        });

        await steps.RunAsync(4, "A member cap reached for a moment, then restored", async () =>
        {
            var quota = new TenantQuotaPage(shell);
            await quota.OpenAsync(acme);
            await shell.Content.GetByRole(AriaRole.Button, new() { Name = "Edit quotas", Exact = true }).ClickAsync();
            var capBox = quota.Dialog(acme).GetByRole(AriaRole.Textbox, new() { Name = MembersCapLabel, Exact = true });
            var original = await capBox.InputValueAsync();
            await quota.Dialog(acme).GetByRole(AriaRole.Button, new() { Name = "Cancel", Exact = true }).ClickAsync();
            await Expect(quota.Dialog(acme)).ToHaveCountAsync(0);

            await members.OpenAsync(acme);
            var cap = members.View(acme).Locator("span[data-lt-cap=member-subjects]");
            await Expect(cap).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
            var used = UsedOf(await cap.InnerTextAsync());
            Assert.That(await members.ListsAsync(acme, Personas.Dee.Id), Is.False, "dee is not yet a member of acme");

            try
            {
                await SetMembersCapAsync(shell, quota, acme, (used + 1).ToString(CultureInfo.InvariantCulture));
                await members.OpenAsync(acme);
                await members.AddAsync(acme, Personas.Dee.Id);
                await ExpectAtCapAsync(members, acme);
                await steps.ShotAsync("at-cap", "acme at its member cap: the reason is shown and Add member is disabled");
                Coverage.Hit("use-case:tenancy/member-set-caps");
            }
            finally
            {
                await members.OpenAsync(acme);
                if (await members.ListsAsync(acme, Personas.Dee.Id))
                {
                    await RemoveMemberAsync(hal, members, acme, Personas.Dee.Id);
                }

                await SetMembersCapAsync(shell, quota, acme, original);
            }
        });

        await steps.RunAsync(5, "The tenant-destroying actions are absent inside the tenant", async () =>
        {
            await rules.OpenAsync(acme);
            await Expect(rules.PlatformLayer(acme).GetByRole(AriaRole.Button, new() { Name = "New rule", Exact = true })).ToHaveCountAsync(0);
            await shell.GotoAsync($"/t/{acme}/tenancy");
            await Expect(hal.Page).ToHaveURLAsync(new Regex($"/t/{acme}/tenancy(\\?|$)"), new() { Timeout = PanelSettled.BoundMs });
            await Expect(shell.Content.GetByRole(AriaRole.Heading, new() { Level = 1 })).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
            await Expect(shell.Content.GetByRole(AriaRole.Button, new() { Name = "Delete tenant", Exact = true })).ToHaveCountAsync(0);
            await Expect(shell.Content.GetByRole(AriaRole.Button, new() { Name = "Suspend tenant", Exact = true })).ToHaveCountAsync(0);
            await steps.ShotAsync("absent", "Inside acme there is no way to delete the tenant or edit the platform layer");

            await shell.SwitchTenantAsync("default");
            await Expect(hal.Page).Not.ToHaveURLAsync(new Regex($"/t/{acme}(/|$)"), new() { Timeout = PanelSettled.BoundMs });
        });

        await steps.RunAsync(6, "Telemetry and data across every tenant", async () =>
        {
            await shell.GotoAsync($"/t/{acme}/telemetry/tenant?scope=all");
            var scope = shell.Content.GetByRole(AriaRole.Group, new() { Name = "Tenant scope", Exact = true });
            await Expect(scope.GetByRole(AriaRole.Link, new() { Name = "All tenants", Exact = true }))
                .ToHaveAttributeAsync("aria-current", "true", new() { Timeout = PanelSettled.BoundMs });
            await steps.ShotAsync("telemetry-all", "The tenant board, scoped to every tenant");

            await shell.GotoAsync("/data?all-tenants=true");
            await Expect(hal.Page).ToHaveURLAsync(new Regex("all-tenants=true"));
            await steps.ShotAsync("data-all", "The data directory across every tenant");
            Coverage.Hit("query:telemetry.scope");
            Coverage.Hit("query-value:telemetry.scope=all");
            Coverage.Hit("subroute:telemetry/tenant");
            Coverage.Hit("query:shell.all-tenants");
            Coverage.Hit("query-value:shell.all-tenants=true");
        });

        await steps.RunAsync(7, "dee's default-tenant address is canonicalised", async () =>
        {
            await using var dee = await context.Estate.SignInAsAsync(Personas.Dee);
            await dee.Shell.GotoAsync("/t/default/data");
            await Expect(dee.Page).ToHaveURLAsync(new Regex("/data(\\?|$)"), new() { Timeout = PanelSettled.BoundMs });
            await Expect(dee.Page).Not.ToHaveURLAsync(new Regex("/t/default/"));
            await Expect(dee.Shell.TenantSwitcher).ToHaveCountAsync(0);
            await steps.ShotAsync(dee, "canonical", "/t/default/data is canonicalised to /data; dee has no tenant to switch to");
            Coverage.Hit("use-case:tenancy/default-tenant-canonical");
        });
    }

    private static long UsedOf(string capText)
    {
        var match = Regex.Match(capText, @"^\s*([\d,]+) of ");
        Assert.That(match.Success, Is.True, $"the member cap reads 'N of L members', not '{capText}'");
        return long.Parse(match.Groups[1].Value.Replace(",", string.Empty, StringComparison.Ordinal), CultureInfo.InvariantCulture);
    }

    private static async Task SetMembersCapAsync(Shell.ShellPage shell, TenantQuotaPage quota, string tenant, string value)
    {
        await quota.OpenAsync(tenant);
        await shell.Content.GetByRole(AriaRole.Button, new() { Name = "Edit quotas", Exact = true }).ClickAsync();
        var box = quota.Dialog(tenant).GetByRole(AriaRole.Textbox, new() { Name = MembersCapLabel, Exact = true });
        await box.FillAsync(value);
        await quota.SaveAsync(tenant);
    }

    private static async Task ExpectAtCapAsync(TenantMembersPage members, string tenant)
    {
        var view = members.View(tenant);
        await Expect(view.Locator("span[data-lt-cap=member-subjects]"))
            .ToHaveAttributeAsync("data-lt-at-cap", "true", new() { Timeout = PanelSettled.BoundMs });
        await Expect(view.Locator("p[data-lt-cap-reason=member-subjects]")).ToBeVisibleAsync();
        await Expect(view.GetByRole(AriaRole.Button, new() { Name = "Add member", Exact = true })).ToBeDisabledAsync();
    }

    private static async Task RemoveMemberAsync(PersonaSession session, TenantMembersPage members, string tenant, string member)
    {
        var remove = await T1Pickers.RemoveButtonAsync(
            session.Page, members.Table(tenant), member, await session.Shell.IsCompactAsync(), "Remove member");
        await remove.ClickAsync();
        await T1Pickers.ConfirmDestructiveAsync(
            session.Page, "Remove this member", "Member name", member, "Remove member", () => Task.CompletedTask);
        await T1Pickers.ExpectToastAsync(session.Shell.Toasts, $"{member} is no longer a member of tenant {tenant}.");
        await Expect(members.Table(tenant).GetByText(T1Pickers.Exactly(member))).ToHaveCountAsync(0, new() { Timeout = PanelSettled.BoundMs });
    }
}
