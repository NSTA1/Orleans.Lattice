using System.Text.RegularExpressions;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Cast;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts.Fabrikam;
using Orleans.Lattice.Explorer.EndToEnd.Tests.FeatureCoverage;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Story;
using static Microsoft.Playwright.Assertions;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Fabrikam;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T6;

/// <summary>
/// T6, region lifecycle (#5399): hal first allows west and tries to swap acme's only serving
/// region, east, for it, which the page refuses to do without an explicit stop-serving
/// confirmation, and he keeps acme serving and resets the edit. He then brings west back into acme's residency; its
/// backfill stalls, and he advances it by acknowledging that acme's data is already in place,
/// after which west is Online. Finally he drains west out again and revokes it.
/// </summary>
/// <remarks>
/// The run produces exactly the state <see cref="T6Contract"/> verifies: east Online, no other
/// region Online, and no residency change in flight. The stall is staged by the estate's
/// backfill hold, which keeps west's receivers from bootstrapping so the backfill cannot finish
/// on its own. Each step checks the state first, so a run over an estate that already holds the
/// end state re-screenshots it without repeating the change.
/// </remarks>
[JourneyChapter("T6", After = new[] { "T5" })]
public sealed class T6Journey : JourneyChapter
{
    /// <summary>How long the backfill hold lasts if the journey dies before releasing it.</summary>
    private static readonly TimeSpan HoldLapse = TimeSpan.FromMinutes(10);

    /// <inheritdoc />
    public override async Task RunAsync(ChapterContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        var acme = Names.Tenants.Acme;
        var east = FabrikamAccess.East;
        var west = FabrikamAccess.West;

        await using var hal = await context.Estate.SignInAsAsync(Personas.Hal);
        var steps = new T6Steps(hal);
        var regions = new T6RegionsPage(hal.Shell);

        await steps.RunAsync(1, "hal is stopped from leaving acme with nowhere to serve it", async () =>
        {
            await regions.Regions.OpenAsync(acme);
            await regions.Lifecycle.ExpectOnlineAsync(east);
            await steps.ShotAsync("regions", "acme is served from east alone");
            if (!await regions.Lifecycle.AllowsAsync(west))
            {
                await regions.Regions.AllowAsync(acme, new[] { west });
            }

            Assert.That(await regions.Lifecycle.AllowsAsync(east), Is.True, "allowing west revoked east");
            await regions.DeclineStopServingAsync(acme, east, west, () => steps.ShotAsync("stop-serving", "Swapping east for west would stop serving acme until west is backfilled, so hal must confirm it, and keeps serving instead"));
            Coverage.Hit("use-case:tenancy/stop-serving");

            await regions.ResetAsync();
            Assert.That(await regions.IsResidentAsync(east), Is.True, "Reset did not restore east to the residency");
            Assert.That(await regions.IsResidentAsync(west), Is.False, "Reset did not take the staged west back out");
            await steps.ShotAsync("reset", "Reset discards the staged edit, leaving nothing to apply");
            Coverage.Hit("use-case:tenancy/residency-reset");
        });

        await steps.RunAsync(2, "hal brings west back, and its backfill stalls", async () =>
        {
            await regions.Regions.OpenAsync(acme);
            Assert.That(await regions.Lifecycle.AllowsAsync(west), Is.True, "west is not allowed for acme");
            if (Regex.IsMatch(await regions.Lifecycle.StatusAsync(west), "^(Removed|Not in residency)$"))
            {
                await context.Estate.HoldTenantBackfillAsync(acme, HoldLapse);
                try
                {
                    await regions.Regions.ResideAsync(west);
                    await steps.ShotAsync("reside", "west joins acme's residency and starts backfilling");
                    await Expect(regions.Lifecycle.Pill(west)).ToHaveTextAsync("Backfilling", new() { Timeout = PanelSettled.BoundMs });
                    var stall = await regions.ExpectStalledAsync(west);
                    TestContext.Progress.WriteLine($"T6: west's backfill stalled: {stall}");
                    await steps.ShotAsync("stalled", "west's backfill stalls, and the page says why it cannot finish on its own");

                    await regions.OverrideAsync(acme, west, () => steps.ShotAsync("acknowledge", "hal acknowledges acme's data is already in west"));
                }
                finally
                {
                    await context.Estate.ReleaseTenantBackfillAsync(acme);
                }
            }

            await regions.Lifecycle.ExpectOnlineAsync(west);
            await steps.ShotAsync("west-online", "west is Online by operator acknowledgement");
            Coverage.Hit("use-case:tenancy/override-backfill");
        });

        await steps.RunAsync(3, "hal drains west out again and revokes it", async () =>
        {
            await regions.Regions.OpenAsync(acme);
            if (!Regex.IsMatch(await regions.Lifecycle.StatusAsync(west), "^(Removed|Not in residency)$"))
            {
                // As in T5: acme's existing trees are never enrolled for replication, so the drain
                // is refused naming them (#6411), with acme-inventory among them until T7 enrols it.
                // hal drains anyway.
                IReadOnlyCollection<string> enrolled = context.IsProduced("T7") ? [Names.Trees.AcmeInventory] : [];
                IReadOnlyCollection<string> stranded = context.IsProduced("T7")
                    ? FabrikamAccess.AcmeExistingTrees
                    : [.. FabrikamAccess.AcmeExistingTrees, Names.Trees.AcmeInventory];
                await regions.Lifecycle.UnresideStrandingAsync(west, stranded, enrolled, () => steps.ShotAsync("drain-refused", "the drain is refused: it would strand acme's trees that are not enrolled for replication"));
            }

            await regions.Lifecycle.ExpectRemovedAsync(west);
            if (await regions.Lifecycle.AllowsAsync(west))
            {
                await regions.Lifecycle.RevokeAsync(acme, west, () => steps.ShotAsync("revoke", "hal confirms acme may no longer use west"));
            }

            Assert.That(await regions.Lifecycle.AllowsAsync(west), Is.False, "acme is still allowed west");
            await regions.Lifecycle.ExpectOnlineAsync(east);
            await steps.ShotAsync("done", "acme is served from east alone again");
        });
    }
}
