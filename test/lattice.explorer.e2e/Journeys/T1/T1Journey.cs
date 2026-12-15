using System.Text.RegularExpressions;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Cast;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Estate;
using Orleans.Lattice.Explorer.EndToEnd.Tests.FeatureCoverage;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Story;
using static Microsoft.Playwright.Assertions;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Fabrikam;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;

/// <summary>
/// T1, tenant onboarding (#5393): hal, Fabrikam's platform operator, points the console at
/// the cluster through the editable connection dialog, then onboards <c>acme</c> and
/// <c>globex</c>: their admins, quotas, regions and the platform rules for their trees. Each
/// tenant admin then writes their own tenant-wide rule, in their own session.
/// </summary>
/// <remarks>
/// The run produces exactly the state <see cref="Contracts.Fabrikam.T1Contract"/> verifies:
/// <see cref="FabrikamAccess.AcmeQuotas"/>, <see cref="FabrikamAccess.GlobexQuotas"/>,
/// <see cref="FabrikamAccess.T1Rules"/> and <see cref="FabrikamAccess.T1TenantRules"/>.
/// </remarks>
[JourneyChapter("T1")]
public sealed class T1Journey : JourneyChapter
{
    /// <summary>The endpoint hal tries first: nothing listens there.</summary>
    public const string WrongEndpoint = "https://127.0.0.1:1";

    /// <inheritdoc />
    public override async Task RunAsync(ChapterContext context)
    {
        ArgumentNullException.ThrowIfNull(context);

        await using var hal = await context.Estate.SignInAsAsync(Personas.Hal);
        var steps = new T1Steps(hal);
        var shell = hal.Shell;
        var connection = new ConnectionDialogPage(shell);
        var directory = new TenancyDirectoryPage(shell);
        var quota = new TenantQuotaPage(shell);
        var admins = new TenantAdminsPage(shell);
        var regions = new TenantRegionsPage(shell);
        var rules = new PlatformRulesPage(hal);
        var acme = Names.Tenants.Acme;
        var globex = Names.Tenants.Globex;

        await steps.RunAsync(1, "Connect to a cluster: a wrong endpoint fails, the right one passes", async () =>
        {
            var (endpoint, plaintext) = RightEndpoint(context.Estate);
            await connection.OpenAsync();
            await steps.ShotAsync("connection-dialog", "Connect to a cluster: the head allows its endpoint to be edited");

            await connection.FillAsync(WrongEndpoint, plaintext: false);
            await connection.TestAsync();
            await connection.ExpectUnreachableAsync();
            await steps.ShotAsync("wrong-endpoint", "Test connection: nothing answers at the wrong endpoint");

            await connection.FillAsync(endpoint, plaintext);
            await connection.TestAsync();
            await connection.ExpectReachableAsync();
            await steps.ShotAsync("right-endpoint", "Test connection: the cluster's gateway answers");

            await connection.SaveAsync();
            await shell.ExpectConnectionAsync("Connected");
            await steps.ShotAsync("connected", "Save and connect: the endpoint is saved to the head's config file");
            Coverage.Hit("dialog:shell/connection-editable");
            Coverage.Hit("option:AllowInteractiveEndpointConfiguration");
            Coverage.Hit("option:ConfigFilePath");
        });

        await steps.RunAsync(2, "hal, the platform operator, on the default tenant", async () =>
        {
            await shell.GotoAsync("/t/default/data");
            await Expect(hal.Page).ToHaveURLAsync(new Regex("/t/default/data$"));
            await Expect(shell.TenantSwitcher).ToHaveCountAsync(0);
            await steps.ShotAsync("default-tenant", "An operator on default keeps the tenant root; with one tenant there is nothing to switch to");

            await shell.GotoAsync("/t/default/tenancy");
            await Expect(hal.Page).ToHaveURLAsync(new Regex("/tenancy$"));
            await shell.ExpectHeadingAsync("Tenancy");
            Coverage.Hit("use-case:tenancy/default-tenant-operator");
        });

        await steps.RunAsync(3, "New tenant acme, then globex from the palette", async () =>
        {
            await directory.OpenAsync();
            Coverage.Hit("route:/tenancy");
            await steps.ShotAsync("directory", "Tenancy: the tenant directory");

            if (!await directory.ListsAsync(acme))
            {
                await directory.OpenCreateAsync();
                // The directory lists only the tenants its caller administers, and a tenant
                // created with no admin subject is administered by nobody: hal is each new
                // tenant's first admin, and steps back once its own admins are in place (step 9).
                await directory.FillCreateAsync(acme, Personas.Hal.Id, [FabrikamAccess.West], [FabrikamAccess.West]);
                await steps.ShotAsync("new-acme", "New tenant acme: hal its first admin, allowed and resident in west");
                await directory.SubmitCreateAsync(acme);
            }

            // A create with regions lands on the new tenant's regions page; come back to the directory.
            await directory.OpenAsync();
            await Expect(directory.Table).ToContainTextAsync(acme);
            await steps.ShotAsync("acme-created", "acme is created and listed");

            await shell.RunCommandAsync("Create a tenant");
            await Expect(hal.Page).ToHaveURLAsync(new Regex(@"/tenancy\?new=true$"));
            await Expect(directory.CreateDialog).ToBeVisibleAsync();
            Coverage.Hit("command:tenancy.create-tenant");
            Coverage.Hit("query:tenancy.new");
            Coverage.Hit("query-value:tenancy.new=true");
            await steps.ShotAsync("new-from-palette", "Create a tenant, from the command palette: ?new=true opens New tenant");

            if (!await directory.ListsAsync(globex))
            {
                await directory.FillCreateAsync(globex, Personas.Hal.Id, [FabrikamAccess.West], [FabrikamAccess.West]);
                await directory.SubmitCreateAsync(globex);
            }
            else
            {
                await hal.Page.Keyboard.PressAsync("Escape");
                await Expect(directory.CreateDialog).ToBeHiddenAsync();
            }

            await directory.OpenAsync();
            await Expect(directory.Table).ToContainTextAsync(globex);
            await steps.ShotAsync("globex-created", "globex is created: hal its first admin, in west");
            Coverage.Hit("use-case:tenancy/create-tenant");
        });

        await steps.RunAsync(4, "Quotas for acme and globex", async () =>
        {
            await shell.GotoAsync($"/tenancy/{acme}");
            await Expect(hal.Page).ToHaveURLAsync(new Regex($"/tenancy/{acme}$"));
            await shell.ExpectHeadingAsync(acme);
            Coverage.Hit("route:/tenancy/{p1}");
            await steps.ShotAsync("acme-overview", "acme's page in the tenant directory");

            foreach (var (tenant, quotas) in new[] { (acme, FabrikamAccess.AcmeQuotas), (globex, FabrikamAccess.GlobexQuotas) })
            {
                await quota.OpenAsync(tenant);
                await quota.FillAsync(tenant, quotas.MaxBytes, quotas.MaxTreeCount, quotas.BurstPercent);
                await steps.ShotAsync($"{tenant}-quotas-filled", $"Quotas of tenant {tenant}, filled");
                await quota.SaveAsync(tenant);
                await steps.ShotAsync($"{tenant}-quotas-saved", $"{tenant}'s quotas are saved");
            }

            Coverage.Hit("route:/tenancy/{p1}/quota");
            Coverage.Hit("subroute:tenancy/quota");
            Coverage.Hit("use-case:tenancy/quota-edit");
        });

        await steps.RunAsync(5, "Admin subjects: ada for acme, gus for globex; a mistake removed; hal joins acme", async () =>
        {
            await admins.OpenAsync(acme, alias: true);
            Coverage.Hit("route:/tenancy/{p1}/access");
            Coverage.Hit("subroute:tenancy/access");
            if (!await admins.ListsAsync(Personas.Ada.Id))
            {
                await admins.AddAsync(acme, Personas.Ada.Id);
            }

            await steps.ShotAsync("acme-admins", "acme's admin subjects, through its access alias: ada");

            if (!await admins.ListsAsync(Personas.Gus.Id))
            {
                await admins.AddAsync(acme, Personas.Gus.Id);
            }

            await steps.ShotAsync("mistaken-admin", "A mistaken admin subject: gus on acme");
            await admins.RemoveAsync(acme, Personas.Gus.Id, () =>
                steps.ShotAsync("remove-admin-confirm", "Remove an admin subject: the destructive confirmation, armed with gus"));
            await steps.ShotAsync("mistake-removed", "The mistaken gus is removed from acme");

            await admins.OpenAsync(globex, alias: false);
            Coverage.Hit("route:/tenancy/{p1}/members");
            Coverage.Hit("subroute:tenancy/members");
            if (!await admins.ListsAsync(Personas.Gus.Id))
            {
                await admins.AddAsync(globex, Personas.Gus.Id);
            }

            await steps.ShotAsync("globex-admins", "globex's admin subjects: gus");

            // hal supports acme as a delegated-access member, not an admin: ada adds him.
            await using var ada = await context.Estate.SignInAsAsync(Personas.Ada);
            var members = new TenantMembersPage(ada);
            await members.OpenAsync(acme);
            if (!await members.ListsAsync(acme, Personas.Hal.Id))
            {
                await members.AddAsync(acme, Personas.Hal.Id);
            }

            await steps.ShotAsync(ada, "hal-member", "ada adds hal to acme's members, not its admin subjects");
        });

        await steps.RunAsync(6, "Regions: acme may use west and east, resident in west; globex west", async () =>
        {
            await shell.RunCommandAsync("Set a tenant's regions");
            await Expect(hal.Page).ToHaveURLAsync(new Regex(@"/tenancy\?set-regions=true$"));
            Coverage.Hit("command:tenancy.set-regions");
            Coverage.Hit("query:tenancy.set-regions");
            await steps.ShotAsync("set-regions-dialog", "Set a tenant's regions, from the command palette");

            await directory.OpenRegionsOfAsync(acme);
            await regions.ExpectOpenAsync(acme);
            Coverage.Hit("route:/tenancy/{p1}/regions");
            Coverage.Hit("subroute:tenancy/regions");
            Coverage.Hit("use-case:tenancy/area");

            await regions.AllowAsync(acme, [FabrikamAccess.West, FabrikamAccess.East]);
            await steps.ShotAsync("acme-allowed", "acme may use west and east");
            await regions.ResideAsync(FabrikamAccess.West);
            await regions.ExpectResidentOnlineAsync(FabrikamAccess.West);
            await steps.ShotAsync("acme-resident", "acme is resident, and Online, in west");

            await regions.OpenAsync(globex);
            await regions.AllowAsync(globex, [FabrikamAccess.West]);
            await regions.ResideAsync(FabrikamAccess.West);
            await regions.ExpectResidentOnlineAsync(FabrikamAccess.West);
            await steps.ShotAsync("globex-resident", "globex may use west only, and is resident and Online there");
        });

        await steps.RunAsync(7, "Platform rules for the tenants' trees; each admin's tenant-wide rule", async () =>
        {
            await rules.OpenAsync();
            var first = true;
            foreach (var record in FabrikamAccess.T1Rules)
            {
                await rules.OpenCreateAsync();
                await rules.FillAsync(record);
                if (first)
                {
                    await steps.ShotAsync("first-platform-rule", $"{record.RuleId} on {record.TreeId}, for ada");
                    first = false;
                }

                await rules.SaveAsync(record);
            }

            await steps.ShotAsync("platform-rules", "The platform rules for acme's and globex's trees");

            var tenantWide = new PinnedRule(
                Names.Rules.AcmeAdminsPlatform,
                Orleans.Lattice.Auth.LatticeSubjectSelector.User(Personas.Ada.Id),
                $"t/{acme}/*",
                FabrikamAccess.PlatformTreeAdministration);
            await rules.AttemptRefusedAsync(tenantWide, () =>
                steps.ShotAsync("tenant-wide-refused", "A platform rule may not take a tenant-wide scope: that belongs to the tenant tier"));
            Coverage.Hit("use-case:tenancy/platform-rules-for-tenant");

            foreach (var (tenant, admin, draft) in FabrikamAccess.T1TenantRules)
            {
                await using var session = await context.Estate.SignInAsAsync(Personas.All.Single(persona => persona.Id == admin));
                var tenantRules = new TenantRulesPage(session);
                await tenantRules.OpenAsync(tenant);
                if (!await tenantRules.ListsAsync(tenant, draft.RuleId))
                {
                    await tenantRules.AuthorAsync(tenant, draft);
                }

                await steps.ShotAsync(session, $"{tenant}-tenant-rule", $"{admin} writes {draft.RuleId}, a tenant-wide rule in {tenant}");
            }
        });

        await steps.RunAsync(8, "The switcher lists default, acme and globex", async () =>
        {
            await shell.GotoAsync("/t/default/data");
            var switcher = new TenantSwitcherPage(shell);
            await switcher.OpenAsync();
            foreach (var tenant in new[] { "default", acme, globex })
            {
                await Expect(switcher.Option(tenant)).ToBeVisibleAsync();
            }

            await steps.ShotAsync("switcher", "The tenant switcher offers default, acme and globex");
            await switcher.CloseAsync();
        });

        await steps.RunAsync(9, "hal steps back from the tenants' admin subjects; globex's last admin is protected", async () =>
        {
            foreach (var tenant in new[] { acme, globex })
            {
                await admins.OpenAsync(tenant, alias: false);
                if (await admins.ListsAsync(Personas.Hal.Id))
                {
                    await admins.RemoveAsync(tenant, Personas.Hal.Id, () =>
                        steps.ShotAsync($"{tenant}-hal-steps-back", $"hal removes himself from {tenant}'s admin subjects"));
                }
            }

            // An operator still administers a tenant it is no admin of, through the tenant's pages.
            await admins.ExpectLastAdminProtectedAsync(Personas.Gus.Id);
            await steps.ShotAsync("last-admin", "globex's only admin subject, gus, cannot be removed");
            await admins.CloseDetailAsync(Personas.Gus.Id);
            Coverage.Hit("use-case:tenancy/members-last-admin");
        });
    }

    /// <summary>The endpoint of the west gateway, and whether it is reached in plaintext.</summary>
    /// <param name="estate">The estate.</param>
    internal static (string Endpoint, bool Plaintext) RightEndpoint(JourneyEstate estate) =>
        JourneyEstate.ExplorerUsesTls
            ? ($"https://127.0.0.1:{estate.WestRegion.GatewayAddress.Port}", false)
            : ($"http://127.0.0.1:{estate.WestRegion.GatewayPlaintextPort}", true);
}
