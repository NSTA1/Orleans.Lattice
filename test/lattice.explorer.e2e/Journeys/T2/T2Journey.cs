using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Cast;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts.Fabrikam;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Estate;
using Orleans.Lattice.Explorer.EndToEnd.Tests.FeatureCoverage;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.U1;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Story;
using static Microsoft.Playwright.Assertions;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Fabrikam;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T2;

/// <summary>
/// T2, the tenant administrator (#5394): ada, acme's administrator, works inside her one
/// tenant. She finds her tenant and its quota, is refused another tenant, builds the
/// <c>acme-analysts</c> group and its tenant-wide read rule, explains ari's access, imports
/// acme's inventory into a new tree, and is refused a tree past the quota. ari then reads it.
/// </summary>
/// <remarks>
/// The run produces exactly the state <see cref="T2Contract"/> verifies. Every scratch group,
/// member, rule and tree it makes is removed again, so acme's tree count ends at its hard
/// quota of five.
/// </remarks>
[JourneyChapter("T2", After = new[] { "T1" })]
public sealed class T2Journey : JourneyChapter
{
    /// <summary>The scratch group T2 creates and deletes.</summary>
    public const string ScratchGroup = "acme-t2-scratch";

    /// <summary>How long the quota refusal is retried for, since tenant metering lags.</summary>
    private const float QuotaRefusalBoundMs = 150_000;

    /// <summary>My tenant's Quota use once acme holds its hard quota of five trees.</summary>
    private const string FullTreeQuota = "Trees 100%";

    /// <inheritdoc />
    public override async Task RunAsync(ChapterContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        await T2Contract.SeedAcmeExistingTreesAsync(context.Estate);

        await using var ada = await context.Estate.SignInAsAsync(Personas.Ada);
        var steps = new T2Steps(ada);
        var shell = ada.Shell;
        var acme = Names.Tenants.Acme;
        var analysts = Names.Groups.AcmeAnalysts;
        var tenancy = new MyTenantPage(ada);
        var groups = new TenantGroupsPage(ada);
        var members = new TenantMembersPage(ada);
        var rules = new T2RulesPage(ada);
        var explain = new TenantExplainPage(ada);

        await steps.RunAsync(1, "ada sees only acme, and her tenant's details", async () =>
        {
            await shell.GotoAsync($"/t/{acme}");
            await Expect(ada.Page).ToHaveURLAsync(new Regex($"/t/{acme}(/|$)"));
            await Expect(shell.TenantSwitcher).ToHaveCountAsync(0);
            await steps.ShotAsync("one-tenant", "A caller in one tenant is rooted in it, with nothing to switch to");

            await tenancy.OpenAsync(acme);
            await Expect(tenancy.Definition("Your standing")).ToContainTextAsync("Admin");
            await Expect(tenancy.Definition("Quota use")).ToBeVisibleAsync();
            await steps.ShotAsync("my-tenant", "My tenant: its state, ada's standing and the quota use");
            Coverage.Hit("route:/t/{tenant}");
            Coverage.Hit("route:/t/{tenant}/tenancy");
            Coverage.Hit("query:shell.tenant");
            Coverage.Hit("use-case:shell/tenant-switcher");
            Coverage.Hit("use-case:tenancy/tenant-access");
        });

        await steps.RunAsync(2, "Another tenant is refused, and the remembered tenant survives a new sign-in", async () =>
        {
            await shell.GotoAsync($"/t/{Names.Tenants.Globex}/data");
            await Expect(ada.Page).Not.ToHaveURLAsync(new Regex($"/t/{Names.Tenants.Globex}/"), new() { Timeout = PanelSettled.BoundMs });
            await steps.ShotAsync("globex-refused", "A tenant ada is not in is refused; she is re-rooted in acme");
            Coverage.Hit("use-case:shell/tenant-re-rooting");

            await using var again = await context.Estate.SignInAsAsync(Personas.Ada);
            await again.Shell.GotoAsync("/");
            await Expect(again.Page).ToHaveURLAsync(new Regex($"/t/{acme}(/|$)"), new() { Timeout = PanelSettled.BoundMs });
            await steps.ShotAsync(again, "remembered", "Signed in again, ada lands in her remembered tenant");
            Coverage.Hit("use-case:shell/remembered-tenant");
        });

        await steps.RunAsync(3, "The acme-analysts group holds ari; members come and go", async () =>
        {
            await members.OpenAsync(acme);

            // Tenant admission precedes every rule: acme-analysts' rule reaches ari only once she is
            // an acme member, as the T2 contract seeds.
            if (!await members.ListsAsync(acme, Personas.Ari.Id))
            {
                await members.AddAsync(acme, Personas.Ari.Id);
            }

            if (!await members.ListsAsync(acme, Personas.Abe.Id))
            {
                await members.AddAsync(acme, Personas.Abe.Id);
            }

            await steps.ShotAsync("members", "acme's members: ari, and abe who holds no rules");
            Coverage.Hit("route:/t/{tenant}/access/members");

            await groups.OpenAsync(acme);
            if (!await groups.ListsAsync(acme, analysts))
            {
                await groups.CreateAsync(acme, analysts);
            }

            await groups.OpenDetailAsync(acme, analysts);
            if (!await groups.HasMemberAsync(acme, analysts, Personas.Ari.Id))
            {
                await groups.AddMemberAsync(acme, analysts, Personas.Ari.Id);
            }

            await steps.ShotAsync("group", "acme-analysts holds ari");

            if (await groups.HasMemberAsync(acme, analysts, Personas.Ada.Id))
            {
                await groups.RemoveMemberAsync(acme, analysts, Personas.Ada.Id);
            }

            await groups.AddMe(acme, analysts).ClickAsync();
            await Expect(groups.DetailTable(acme, analysts)).ToContainTextAsync(Personas.Ada.Id, new() { Timeout = PanelSettled.BoundMs });
            await steps.ShotAsync("add-me", "Add me: ada joins the group herself");
            await groups.RemoveMemberAsync(acme, analysts, Personas.Ada.Id);

            await groups.AddMemberAsync(acme, analysts, Personas.Abe.Id);
            await steps.ShotAsync("scratch-member", "A member added for a moment");
            await groups.RemoveMemberAsync(acme, analysts, Personas.Abe.Id);
            Assert.That(await groups.HasMemberAsync(acme, analysts, Personas.Ari.Id), Is.True, "ari stays in acme-analysts");
            Coverage.Hit("route:/t/{tenant}/access/groups");
            Coverage.Hit("route:/t/{tenant}/access/groups/{p1}");
            Coverage.Hit("use-case:tenancy/groups");
            Coverage.Hit("use-case:tenancy/picking-a-subject");
        });

        await steps.RunAsync(4, "A tenant-wide read rule for the group; a scratch rule is edited and deleted", async () =>
        {
            await rules.OpenAsync(acme);
            if (!await rules.ListsAsync(acme, FabrikamAccess.AcmeAnalystsRead.RuleId))
            {
                await rules.AuthorGroupRuleAsync(acme, analysts, ["Read", "Range read"], ruleId: null, FabrikamAccess.AcmeAnalystsRead.RuleId);
            }

            await steps.ShotAsync("rule", "acme-analysts may read every acme tree, under the suggested id");

            await groups.OpenAsync(acme);
            if (!await groups.ListsAsync(acme, ScratchGroup))
            {
                await groups.CreateAsync(acme, ScratchGroup);
            }

            await rules.OpenAsync(acme);
            var scratch = await rules.AuthorGroupRuleAsync(acme, ScratchGroup, ["Read"], ruleId: null);
            await rules.OpenDetailAsync(acme, scratch);
            await rules.ToggleOperationAsync(acme, scratch, "Range read");
            await rules.ExpectHistoryOperatorOnlyAsync(acme, scratch);
            await steps.ShotAsync("history", "History: the rule's revisions are kept in the policy store, which platform operators read");
            await rules.DeleteFromDetailAsync(acme, scratch, () => steps.ShotAsync("delete-rule", "Delete this rule: the name must be typed"));
            Assert.That(await rules.ListsAsync(acme, scratch), Is.False, "the scratch rule is gone");

            await groups.OpenAsync(acme);
            await groups.DeleteAsync(acme, ScratchGroup, () => steps.ShotAsync("delete-group", "Delete this group: the cascade is shown first"));

            await rules.OpenAsync(acme);
            if (await rules.ExpectPlatformReadOnlyAsync(acme))
            {
                await steps.ShotAsync("platform-rule", "A platform rule is shown to the tenant, read-only");
            }

            Coverage.Hit("route:/t/{tenant}/access/rules");
            Coverage.Hit("route:/t/{tenant}/access/rules/{p1}");
            Coverage.Hit("use-case:tenancy/rules");
        });

        // The explainer asks only about a tree the tenant holds, and acme-inventory is created
        // in step 6, so the explanation is of acme-orders, an existing tree the same acme-*
        // rule governs. Step 8 shows ari reading acme-inventory itself.
        await steps.RunAsync(5, "Explain: ari may read acme's trees through the group rule", async () =>
        {
            await explain.OpenAsync(acme);
            await explain.ExplainAsync(acme, Personas.Ari.Id, FabrikamAccess.AcmeExistingTrees[0], "Read");
            await explain.ExpectAllowedByAsync(acme, FabrikamAccess.AcmeAnalystsRead.RuleId);
            await steps.ShotAsync("explain", "Explain: the tenant layer allows ari, by the acme-analysts rule");
            Coverage.Hit("route:/t/{tenant}/access/explain");
            Coverage.Hit("use-case:tenancy/explain");
        });

        await steps.RunAsync(6, "A new tree from acme's inventory file; the quota use rises", async () =>
        {
            var directory = new DataDirectoryPage(ada);
            await directory.OpenAsync();
            if (await directory.Row(Names.Trees.AcmeInventory).CountAsync() == 0)
            {
                await directory.NewTreeFromFile.ClickAsync();
                var create = ada.Page.GetByRole(AriaRole.Dialog, new() { Name = "New tree from file" });
                await Expect(create).ToBeVisibleAsync();
                await create.GetByLabel("Tree name", new() { Exact = true }).FillAsync(Names.Trees.AcmeInventory);
                await create.GetByRole(AriaRole.Button, new() { Name = "Review", Exact = true }).ClickAsync();
                await create.GetByRole(AriaRole.Button, new() { Name = "Create tree", Exact = true }).ClickAsync();
                await Expect(ada.Page).ToHaveURLAsync(new Regex("[?&]import=seed(&|$)"), new() { Timeout = PanelSettled.BoundMs });

                var import = new DataImportDialog(ada.Page, Names.Trees.AcmeInventory);
                await import.WaitOpenAsync();
                await import.Mode.SelectOptionAsync("Seed");
                await import.ChooseFileAsync(FabrikamAccess.WriteInventoryFile(context.ArtifactsDirectory));
                await import.Format.SelectOptionAsync("Csv");
                await import.Key.FillAsync("item/{sku}");
                await import.ValueSource.SelectOptionAsync("Record");
                await steps.ShotAsync("import", "Seed the new tree from acme's inventory CSV");
                await import.Start(seed: true).ClickAsync();
                await import.ExpectEndAsync("succeeded", 300_000);
                await Expect(import.Result).ToContainTextAsync($"Seeded {FabrikamAccess.InventoryRows} entries.");
                await import.Done.ClickAsync();
            }

            // My tenant reads the usage once per visit, and the tenant's usage view is metered
            // (unmeasured until it compiles), so the page is revisited until acme's five trees
            // read as exactly its hard quota of five.
            var deadline = DateTime.UtcNow.AddMilliseconds(QuotaRefusalBoundMs);
            while (true)
            {
                await tenancy.OpenAsync(acme);
                try
                {
                    await Expect(tenancy.Definition("Quota use")).ToHaveTextAsync(FullTreeQuota, new() { Timeout = 10_000 });
                    break;
                }
                catch (PlaywrightException) when (DateTime.UtcNow < deadline)
                {
                }
            }

            await steps.ShotAsync("quota-use", "My tenant: the quota use counts the new tree");
            Coverage.Hit("route:/t/{tenant}/data");
            Coverage.Hit("use-case:data/import-csv-new-tree");
        });

        await steps.RunAsync(7, "A tree past acme's quota is refused", async () =>
        {
            var deadline = DateTime.UtcNow.AddMilliseconds(QuotaRefusalBoundMs);
            var refusal = ada.Page.Locator("[data-lt-create-tree-refusal]");
            while (true)
            {
                await shell.GotoAsync("/cluster/trees");
                await shell.Content.Locator("[data-lt-command=\"cluster.create-tree\"]").ClickAsync();
                var dialog = ada.Page.GetByRole(AriaRole.Dialog, new() { Name = "New tree", Exact = true });
                await Expect(dialog).ToBeVisibleAsync();
                await dialog.GetByLabel("Tree name", new() { Exact = true }).FillAsync(Names.Trees.AcmeOverQuota);
                await dialog.GetByRole(AriaRole.Button, new() { Name = "Review", Exact = true }).ClickAsync();
                try
                {
                    await Expect(refusal).ToContainTextAsync($"Tenant {acme} is at its tree quota", new() { Timeout = 10_000 });
                    break;
                }
                catch (PlaywrightException) when (DateTime.UtcNow < deadline)
                {
                    await ada.Page.Keyboard.PressAsync("Escape");
                }
            }

            await steps.ShotAsync("quota-refusal", "Review: the tree would pass acme's quota, so it is refused");
            Coverage.Hit("route:/cluster");
            Coverage.Hit("use-case:tenancy/quota-refusal");
        });

        await steps.RunAsync(8, "ari reads acme-inventory, with nothing to write or administer", async () =>
        {
            await using var ari = await context.Estate.SignInAsAsync(Personas.Ari);
            var directory = new DataDirectoryPage(ari);
            await directory.OpenAsync();
            await Expect(directory.Row(Names.Trees.AcmeInventory)).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
            await Expect(directory.NewTreeFromFile).ToHaveCountAsync(0);
            await steps.ShotAsync(ari, "ari-reads", "ari sees acme's trees, and nothing to create");
        });
    }
}
