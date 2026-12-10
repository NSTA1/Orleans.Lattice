using System.Text.RegularExpressions;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Cast;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts.Fabrikam;
using Orleans.Lattice.Explorer.EndToEnd.Tests.FeatureCoverage;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.A10;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T2;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Pending;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Shell;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Story;
using static Microsoft.Playwright.Assertions;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Fabrikam;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T5;

/// <summary>
/// T5, residency and lifecycle (#5398): hal makes acme resident in east, waits for it to come
/// Online, then drains west out of the residency while ada keeps reading acme's inventory, and
/// revokes west from acme's allowed regions. hal then suspends globex, which gus sees from his
/// side, resumes it, and finally deletes it, after which it is gone from the directory and the
/// tenant switcher.
/// </summary>
/// <remarks>
/// The run produces exactly the state <see cref="T5Contract"/> verifies: acme allowed only east,
/// east Online, west drained, and globex deleted. Each step checks the state first, so a run over
/// an estate that already holds it re-screenshots the end state without repeating the change.
/// </remarks>
[JourneyChapter("T5", After = new[] { "T2", "T3" })]
public sealed class T5Journey : JourneyChapter
{
    /// <summary>The note a suspended tenant's own admins should see on its overview, once #6414 is fixed.</summary>
    private const string SuspendedNote = "This tenant is suspended: its trees refuse reads and writes until a platform operator resumes it.";

    private static readonly KnownDefect SuspendedIsNotFound = new KnownDefect("#6414", "the tenant gate denies a suspended tenant's own admin, so its overview is Nothing lives at this address instead of the note: " + SuspendedNote);


    /// <inheritdoc />
    public override async Task RunAsync(ChapterContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        var acme = Names.Tenants.Acme;
        var globex = Names.Tenants.Globex;
        var east = FabrikamAccess.East;
        var west = FabrikamAccess.West;
        var tree = Names.Trees.AcmeInventory;
        var item = FabrikamAccess.Inventory[0];

        await using var hal = await context.Estate.SignInAsAsync(Personas.Hal);
        await using var ada = await context.Estate.SignInAsAsync(Personas.Ada);
        await using var gus = await context.Estate.SignInAsAsync(Personas.Gus);
        var steps = new T5Steps(hal);
        var shell = hal.Shell;
        var regions = new T5RegionsPage(shell);
        var directory = new TenancyDirectoryPage(shell);
        var lifecycle = new TenantLifecyclePage(shell);
        // ada reads in west while east joins the residency, before west is drained.
        async Task AdaReadsAsync(string substep, string title)
        {
            var entry = new DataEntry(ada.Shell);
            await ada.Shell.GotoAsync($"/t/{acme}/data/{tree}?key={Uri.EscapeDataString(item.Key)}");
            await Expect(entry.Panel).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
            await Expect(entry.Value).ToContainTextAsync(item.Key.Split('/')[^1]);
            await steps.ShotAsync(ada, substep, title);
        }

        await steps.RunAsync(1, "hal moves acme's residency from west to east", async () =>
        {
            // The palette offers "Change residency" only once hal's standing in acme is proven,
            // which My tenant does; running it straight after a data route races that proof.
            var myTenant = new MyTenantPage(hal);
            await myTenant.OpenAsync(acme);
            await Expect(myTenant.Definition("Your standing")).            ToContainTextAsync("Platform operator");
            await shell.RunCommandAsync("Change residency");
            await Expect(hal.Page).ToHaveURLAsync(new Regex($"/t/{Regex.Escape(acme)}/tenancy/regions$"));
            await Expect(regions.Regions.AllowedForm).ToBeVisibleAsync();
            await steps.ShotAsync("command", "Change residency opens acme's regions in its own workspace");
            Coverage.Hit("command:tenancy.change-residency");
            Coverage.Hit("route:/t/{tenant}/tenancy/{p1}");

            await regions.Regions.OpenAsync(acme);
            Coverage.Hit("route:/tenancy/{p1}/regions");
            await steps.ShotAsync("regions", "acme's regions, as the platform operator sees them");

            if (await regions.StatusAsync(east) != "Online")
            {
                await regions.Regions.ResideAsync(east);
                await steps.ShotAsync("reside", "east joins the residency and starts backfilling");
            }

            await regions.ExpectOnlineAsync(east);
            await steps.ShotAsync("east-online", "east has backfilled and is Online");
            await AdaReadsAsync("ada-reads", "ada reads acme's inventory while the residency changes");

            await regions.Regions.OpenAsync(acme);
            if (!Regex.IsMatch(await regions.StatusAsync(west), "^(Removed|Not in residency)$"))
            {
                if (context.IsProduced("T7"))
                {
                    await regions.UnresideAsync(west, () => steps.ShotAsync("drain", "hal confirms west is drained out of the residency"));
                }
                else
                {
                    // acme-inventory is not enrolled for replication yet, so only west holds it and the
                    // drain is refused naming it (#6411). hal drains anyway, knowingly stranding it.
                    await regions.UnresideStrandingAsync(west, tree, () => steps.ShotAsync("drain-refused", "the drain is refused: it would strand acme-inventory, which is not enrolled for replication"));
                }
            }

            await regions.ExpectRemovedAsync(west);
            await steps.ShotAsync("west-removed", "west has drained; acme is served from east alone");
            Coverage.Hit("use-case:tenancy/residency-drain");

            // Backfill copies only trees enrolled for replication. When T7 has already enrolled
            // acme-inventory (story order), east holds the backfilled copy; otherwise hal drained
            // through the explicit override and east has no copy, as the refusal said.
            if (context.IsProduced("T7"))
            {
                await using var adaEast = await context.Estate.SignInAsAsync(Personas.Ada, east);
                var eastEntry = new DataEntry(adaEast.Shell);
                await adaEast.Shell.GotoAsync($"/t/{acme}/data/{tree}?key={Uri.EscapeDataString(item.Key)}");
                await Expect(eastEntry.Panel).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
                await Expect(eastEntry.Value).ToContainTextAsync(item.Key.Split('/')[^1]);
                await steps.ShotAsync(adaEast, "ada-reads-east", "after the drain, ada reads the enrolled acme-inventory in east");
                return;
            }

            await using (var adaEast = await context.Estate.SignInAsAsync(Personas.Ada, east))
            {
                await adaEast.Shell.GotoAsync($"/t/{acme}/data/{tree}?key={Uri.EscapeDataString(item.Key)}");
                await Expect(adaEast.Shell.Content).ToContainTextAsync(
                    ShellPage.NotFoundHeading,
                    new() { Timeout = PanelSettled.BoundMs });
                await steps.ShotAsync(adaEast, "ada-reads-east", "after the acknowledged drain, east has no copy of the stranded acme-inventory");
            }
        });

        await steps.RunAsync(2, "hal revokes west from acme's allowed regions", async () =>
        {
            await regions.Regions.OpenAsync(acme);
            if (await regions.AllowsAsync(west))
            {
                await regions.RevokeAsync(acme, west, () => steps.ShotAsync("revoke", "hal confirms acme may no longer use west"));
            }

            Assert.That(await regions.AllowsAsync(west), Is.False, "acme is still allowed west");
            Assert.That(await regions.AllowsAsync(east), Is.True, "acme is no longer allowed east");
            await steps.ShotAsync("revoked", "acme is allowed east alone");
        });

        await directory.OpenAsync();
        await directory.ExpectListsAsync(acme);

        // The directory lists only tenants whose admin subjects hal holds, so ask the tenant's page.
        var globexExists = await lifecycle.ExistsAsync(globex);

        await steps.RunAsync(3, "hal suspends globex, and resumes it", async () =>
        {
            if (globexExists)
            {
                await lifecycle.OpenAsync(globex);
                Coverage.Hit("route:/tenancy/{p1}");
                if (await lifecycle.CanSuspendAsync())
                {
                    await lifecycle.SuspendAsync(globex, () => steps.ShotAsync("suspend", "hal confirms globex is suspended"));
                }

                await steps.ShotAsync("suspended", "globex is suspended");
                // gus should be told globex is suspended. The tenant gate denies acting as a
                // suspended tenant even to its own admin, so the overview is Not found instead.
                await gus.Shell.GotoAsync($"/t/{globex}/tenancy");
                await SuspendedIsNotFound.ReproducesAsync(async () =>
                {
                    await Expect(gus.Shell.Content).ToContainTextAsync(
                        ShellPage.NotFoundHeading,
                        new() { Timeout = PanelSettled.BoundMs });
                    await steps.ShotAsync(gus, "gus-sees", "gus is shown Not found for suspended globex (#6414)");
                });

                await lifecycle.OpenAsync(globex);
                await lifecycle.ResumeAsync(globex);
                await steps.ShotAsync("resumed", "globex is active again");

                await gus.Shell.GotoAsync($"/t/{globex}/tenancy");
                await Expect(gus.Shell.Content.Locator("h1.lt-shell-page-title")).ToHaveTextAsync(
                    globex,
                    new() { Timeout = PanelSettled.BoundMs });
                await Expect(gus.Shell.Content.Locator("p.lt-tenancy-note")).ToHaveCountAsync(0);
                await steps.ShotAsync(gus, "gus-reads", "globex is active again, and gus reads its overview");
            }
            else
            {
                await steps.ShotAsync("gone", "globex was already deleted by an earlier run");
            }

            Coverage.Hit("use-case:tenancy/suspend-resume-delete");
        });

        await steps.RunAsync(4, "hal deletes globex", async () =>
        {
            if (globexExists)
            {
                await lifecycle.OpenAsync(globex);
                await lifecycle.DeleteAsync(globex, () => steps.ShotAsync("delete", "hal confirms globex is deleted by typing its name"));
            }

            await directory.OpenAsync();
            await directory.ExpectListsAsync(acme);
            Assert.That(await directory.ListsAsync(globex), Is.False, "globex is still in the directory");
            await steps.ShotAsync("directory", "The directory no longer lists globex");

            await shell.GotoAsync("/t/default/data");
            var switcher = new TenantSwitcherPage(shell);
            await switcher.OpenAsync();
            await Expect(switcher.Option(acme)).ToHaveCountAsync(1);
            await Expect(switcher.Option(globex)).ToHaveCountAsync(0);
            await steps.ShotAsync("switcher", "The tenant switcher offers default and acme, but not globex");
            await switcher.CloseAsync();
        });
    }
}
