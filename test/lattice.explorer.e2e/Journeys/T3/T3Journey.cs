using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Api.Data.Grpc;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Cast;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts.Fabrikam;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Estate;
using Orleans.Lattice.Explorer.EndToEnd.Tests.FeatureCoverage;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.A10;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.A2;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T2;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.U1;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Shell;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Story;
using static Microsoft.Playwright.Assertions;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Fabrikam;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T3;

/// <summary>
/// T3, cross-tenant sharing (#5396): ada offers globex a grant on acme, which gus rejects;
/// she then offers acme's inventory tree with read and write, which gus approves and hal sees
/// from the operator's side. gus enrols gia in <c>globex-buyers</c>, whose tenant rules can
/// never reach acme's tree. gia sees the shared tree but is refused it until hal's platform
/// rule lets her read, and later write, it. ada finally revokes the grant, and gia is denied.
/// </summary>
/// <remarks>
/// The run produces exactly the state <see cref="T3Contract"/> verifies: one rejected grant,
/// one revoked grant, no active grant, gia in <c>globex-buyers</c>, and hal's rule allowing gia
/// to read and write acme's inventory.
/// </remarks>
[JourneyChapter("T3", After = new[] { "T2" })]
public sealed class T3Journey : JourneyChapter
{
    /// <summary>The confinement refusal of a tenant rule naming another tenant's tree.</summary>
    private const string ConfinementError = "Name one of this tenant's own trees; another tenant's tree can never be governed here.";

    /// <inheritdoc />
    public override async Task RunAsync(ChapterContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        var acme = Names.Tenants.Acme;
        var globex = Names.Tenants.Globex;
        var buyers = Names.Groups.GlobexBuyers;
        var rejectedScope = FabrikamAccess.RejectedGrantScope;
        var sharedScope = FabrikamAccess.RevokedGrantScope;
        var sharedTree = Names.Trees.AcmeInventoryQualified;
        var item = FabrikamAccess.Inventory[0];
        var rule = FabrikamAccess.GiaReadAcmeInventory;

        await using var ada = await context.Estate.SignInAsAsync(Personas.Ada);
        await using var gus = await context.Estate.SignInAsAsync(Personas.Gus);
        await using var hal = await context.Estate.SignInAsAsync(Personas.Hal);
        var steps = new T3Steps(ada);
        var adaSharing = new SharingPage(ada);
        var gusSharing = new SharingPage(gus);
        var halSharing = new SharingPage(hal);

        await adaSharing.OpenTenantAsync(acme);
        var rejected = await SharingPage.HasGrantAsync(adaSharing.Issued(acme), globex, rejectedScope, "Rejected");
        var revoked = await SharingPage.HasGrantAsync(adaSharing.Issued(acme), globex, sharedScope, "Revoked");

        await steps.RunAsync(1, "ada offers globex read access to acme", async () =>
        {
            await adaSharing.OpenTenantAsync(acme);
            await steps.ShotAsync("sharing", "acme's Sharing view: the grants it receives and the grants it offers");
            if (!rejected)
            {
                await adaSharing.OfferAsync(acme, globex, rejectedScope, "Read", () => steps.ShotAsync("offer", "Offering globex read access to the whole of acme"));
                await steps.ShotAsync("offered", "The offer waits on globex's approval");
            }

            Coverage.Hit("command:tenancy.offer-grant");
            Coverage.Hit("route:/t/{tenant}/tenancy/{p1}");
            Coverage.Hit("use-case:tenancy/grant-agreement");
        });

        await steps.RunAsync(2, "gus rejects the offer", async () =>
        {
            await gusSharing.OpenTenantAsync(globex);
            if (!rejected)
            {
                await gusSharing.RejectAsync(globex, acme, rejectedScope, () => steps.ShotAsync(gus, "reject", "gus confirms he rejects the offer"));
            }

            await SharingPage.ExpectGrantAsync(gusSharing.Received(globex), acme, rejectedScope, "Rejected");
            await steps.ShotAsync(gus, "rejected", "The rejected offer, as globex receives it");
            await adaSharing.OpenTenantAsync(acme);
            await SharingPage.ExpectGrantAsync(adaSharing.Issued(acme), globex, rejectedScope, "Rejected");
        });

        await steps.RunAsync(3, "ada shares acme-inventory, gus approves it, and hal sees it", async () =>
        {
            if (!revoked)
            {
                await adaSharing.OpenTenantAsync(acme);
                await adaSharing.OfferAsync(acme, globex, sharedScope, "Read and write", () => steps.ShotAsync("offer-inventory", "Offering globex read and write access to acme-inventory"));
                await gusSharing.OpenTenantAsync(globex);
                await gusSharing.ApproveAsync(
                    globex,
                    acme,
                    sharedScope,
                    $"Approved. Tenant {globex} can now read and write {sharedScope} in tenant {acme}.");
                await steps.ShotAsync(gus, "approved", "globex now receives acme-inventory");
                await adaSharing.OpenTenantAsync(acme);
                await SharingPage.ExpectGrantAsync(adaSharing.Issued(acme), globex, sharedScope, "Active");
                await steps.ShotAsync("active", "acme's grant of acme-inventory is active");
            }

            await halSharing.OpenOperatorAsync(acme, "sharing");
            await steps.ShotAsync(hal, "operator-sharing", "hal sees acme's sharing from the operator's side");
            await halSharing.OpenOperatorAsync(acme, "grants");
            await SharingPage.ExpectGrantAsync(halSharing.Issued(acme), globex, sharedScope, revoked ? "Revoked" : "Active");
            await steps.ShotAsync(hal, "operator-grants", "hal sees every grant acme has offered");
            Coverage.Hit("route:/tenancy/{p1}/sharing");
            Coverage.Hit("route:/tenancy/{p1}/grants");
            Coverage.Hit("subroute:tenancy/sharing");
            Coverage.Hit("subroute:tenancy/grants");
            Coverage.Hit("use-case:tenancy/grant-shared-rows");
        });

        await using var gia = await context.Estate.SignInAsAsync(Personas.Gia);
        var entry = new DataEntry(gia.Shell);

        await steps.RunAsync(4, "gus enrols gia in globex-buyers, whose rules cannot reach acme, and gia cannot read acme-inventory yet", async () =>
        {
            var members = new TenantMembersPage(gus);
            await members.OpenAsync(globex);
            if (!await members.ListsAsync(globex, Personas.Gia.Id))
            {
                await members.AddAsync(globex, Personas.Gia.Id);
            }

            var groups = new TenantGroupsPage(gus);
            await groups.OpenAsync(globex);
            if (!await groups.ListsAsync(globex, buyers))
            {
                await groups.CreateAsync(globex, buyers);
            }

            await groups.OpenDetailAsync(globex, buyers);
            if (!await groups.HasMemberAsync(globex, buyers, Personas.Gia.Id))
            {
                await groups.AddMemberAsync(globex, buyers, Personas.Gia.Id);
            }

            await steps.ShotAsync(gus, "buyers", "globex-buyers holds gia");

            await gus.Shell.GotoAsync($"/t/{globex}/access/rules");
            await gus.Shell.Content.GetByRole(AriaRole.Button, new() { Name = "New rule", Exact = true }).ClickAsync();
            var dialog = gus.Page.GetByRole(AriaRole.Dialog, new() { Name = "New rule" });
            var editor = dialog.Locator($"form[data-lt-tenant-rule-editor=\"{globex}\"]");
            await Expect(editor).ToBeVisibleAsync();
            await editor.GetByRole(AriaRole.Combobox, new() { Name = "Scope", Exact = true }).SelectOptionAsync("tree");
            var tree = editor.GetByRole(AriaRole.Combobox, new() { Name = "Tree", Exact = true });
            await tree.FillAsync(sharedTree);
            await tree.BlurAsync();
            await Expect(editor).ToContainTextAsync(ConfinementError);
            await steps.ShotAsync(gus, "confined", "A globex rule can never govern acme's tree");
            await dialog.GetByRole(AriaRole.Button, new() { Name = "Cancel", Exact = true }).ClickAsync();
            await Expect(dialog).ToHaveCountAsync(0);
            Coverage.Hit("use-case:tenancy/tenant-group-confinement");
            Coverage.Hit("use-case:access/tenant-group-rule");

            if (!revoked)
            {
                await gia.Shell.GotoAsync($"/t/{globex}/data");
                await gia.Shell.ExpectHeadingAsync("Data");
                await Expect(gia.Shell.Content.Locator(".lt-skeleton")).ToHaveCountAsync(0, new() { Timeout = PanelSettled.BoundMs });
                await Expect(new U1.DataDirectoryPage(gia).Row(sharedTree)).ToHaveCountAsync(1);
                await steps.ShotAsync(gia, "shared-tree", "gia's Data area lists acme-inventory as shared with globex");
                await entry.OpenAsync(sharedTree, item.Key);
                // The state API hides a tree the caller may not read (TreeNotFound), so the
                // fail-closed rendering is the absent entry, never a value.
                await entry.ExpectNoEntryAsync();
                await Expect(entry.Value).ToHaveCountAsync(0);
                Coverage.Hit("use-case:tenancy/grant-needs-authorization");
            }

            await steps.ShotAsync(gia, "read-refused", "The grant alone does not let gia read: she still needs a rule");
        });

        await steps.RunAsync(5, "hal allows gia to read acme-inventory", async () =>
        {
            await AddRuleAsync(hal, rule with { Operations = ContosoAccess.ReadOps });
            await steps.ShotAsync(hal, "rule", "hal's platform rule lets gia read acme-inventory");
        });

        await steps.RunAsync(6, "gia reads acme's inventory, but cannot write it", async () =>
        {
            if (!revoked)
            {
                await gia.Shell.GotoAsync($"/t/{globex}/data");
                await gia.Shell.ExpectHeadingAsync("Data");
                var directory = new U1.DataDirectoryPage(gia);
                await directory.ShowAsync("Shared with this tenant");
                await Expect(gia.Shell.Content.Locator(".lt-skeleton")).ToHaveCountAsync(0, new() { Timeout = PanelSettled.BoundMs });
                await Expect(directory.Row(sharedTree)).ToHaveCountAsync(1);
                await steps.ShotAsync(gia, "shared-filter", "The shared filter lists acme-inventory for gia");
                await entry.OpenAsync(sharedTree, item.Key);
                await Expect(entry.Value).ToContainTextAsync(item.Key.Split('/')[^1]);
                await steps.ShotAsync(gia, "read", "gia reads SKU-0001 from acme's tree");
                // Read-only rights: the Explorer offers no Edit, so no write is attempted.
                await Expect(entry.Panel.GetByRole(AriaRole.Button, new() { Name = "Edit", Exact = true })).ToHaveCountAsync(0);
                await steps.ShotAsync(gia, "write-refused", "gia may read but not write: no Edit is offered");
            }
        });

        await steps.RunAsync(7, "hal adds Write; gia edits acme's inventory", async () =>
        {
            var rules = new RulesPage(hal);
            await hal.Shell.GotoAsync("/access");
            await rules.OpenAsync();
            await rules.OpenRuleAsync(rule.RuleId);
            if (await hal.Shell.Content.Locator("dl").Filter(new() { HasTextRegex = new Regex("\\bWrite\\b") }).CountAsync() == 0)
            {
                await rules.EditAddOperationAsync("Write");
                await rules.SaveEditAsync(rule.RuleId, "Write");
            }

            await steps.ShotAsync(hal, "rule-write", "hal's rule now lets gia write acme-inventory too");
            if (!revoked)
            {
                await GiaMayWriteEverywhereAsync(context.Estate, globex, sharedTree, item.Key);
                await entry.OpenAsync(sharedTree, item.Key);
                var dialog = await entry.EditAsync(System.Text.Encoding.UTF8.GetString(item.Value));
                await dialog.GetByRole(AriaRole.Button, new() { Name = "Save", Exact = true }).ClickAsync();
                await Expect(gia.Shell.Toasts).ToContainTextAsync([$"Entry {item.Key} saved."]);
                await Expect(dialog).ToHaveCountAsync(0);
                await steps.ShotAsync(gia, "written", "gia saves an edit to acme's tree");
            }
        });

        await steps.RunAsync(8, "ada revokes the grant, and gia is denied", async () =>
        {
            await adaSharing.OpenTenantAsync(acme);
            if (!revoked)
            {
                await adaSharing.RevokeIssuedAsync(acme, globex, sharedScope, () => steps.ShotAsync("revoke", "ada confirms she revokes globex's access"));
                // Once the grant is revoked the shared tree is no longer addressable for gia at
                // all, so the entry route falls through to the not-found page rather than an empty entry.
                await gia.Shell.GotoAsync("/data/" + sharedTree + "?key=" + Uri.EscapeDataString(item.Key));
                await gia.Shell.ExpectHeadingAsync(ShellPage.NotFoundHeading);
                await Expect(entry.Panel).ToHaveCountAsync(0);
                await steps.ShotAsync(gia, "revoked", "With the grant revoked, gia can no longer read acme's tree");
            }

            await SharingPage.ExpectGrantAsync(adaSharing.Issued(acme), globex, sharedScope, "Revoked");
            await steps.ShotAsync("revoked-grant", "acme's grant of acme-inventory is revoked");
            Coverage.Hit("use-case:tenancy/grant-revoke");
        });
    }

    private static async Task AddRuleAsync(PersonaSession hal, PinnedRule rule)
    {
        var rules = new PlatformRulesPage(hal);
        await rules.OpenAsync();
        if (await rules.Table.GetByText(rule.RuleId, new() { Exact = true }).CountAsync() > 0)
        {
            return;
        }

        await rules.OpenCreateAsync();
        await rules.FillAsync(rule);
        await rules.SaveAsync(rule);
    }

    /// <summary>
    /// Waits until every silo answers gia's capability probe at <paramref name="key"/> of
    /// <paramref name="tree"/>, asked under her tenant as her console asks it, with the write
    /// right. The policy snapshot converges per silo shortly after hal's save, and the entry
    /// panel asks once, as it opens, whether to draw <b>Edit</b>: a probe that lands on a silo
    /// still deciding from the snapshot before the save draws none.
    /// </summary>
    private static Task GiaMayWriteEverywhereAsync(JourneyEstate estate, string tenant, string tree, string key) =>
        ContractWait.UntilEverySiloAsync(
            $"{Personas.Gia.Id}'s write right at {key} of {tree}",
            estate,
            Personas.Gia.Id,
            async invoker => (await LatticeDataApiGrpcClient.Create(invoker, JourneyEstate.Serialization)
                .ProbeCapabilitiesAsync(new DataProbeRequest { TreeId = tree, Key = key })).CanWrite,
            tenant: tenant);
}
