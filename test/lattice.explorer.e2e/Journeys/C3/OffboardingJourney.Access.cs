using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;
using Orleans.Lattice.Explorer.EndToEnd.Tests.FeatureCoverage;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;
using static Microsoft.Playwright.Assertions;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Contoso;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.C3;

/// <summary>C3.4: the stewards' rule and their (now empty) group are deleted.</summary>
public sealed partial class OffboardingJourney
{
    /// <summary>
    /// C3.4: olivia deletes rule <c>stewards-factory</c> - one record per governed tree, each from
    /// its own page - and then deletes the now-empty group <c>data-stewards</c>.
    /// </summary>
    private static async Task DeleteRuleAndGroupAsync(PersonaSession olivia)
    {
        using var step = C3Step.Begin(4, "olivia deletes rule stewards-factory, then the empty group data-stewards");
        var rule = Names.Rules.StewardsFactory;
        var records = ContosoAccess.A2RulesNamed(rule).Count();
        var content = olivia.Shell.Content;

        await olivia.Shell.GotoAsync($"/access/rules/{rule}");
        await olivia.Shell.ExpectHeadingAsync(rule);
        var compact = await olivia.Shell.IsCompactAsync();
        var candidates = compact
            ? content.GetByRole(AriaRole.Region, new() { Name = "Rules with this id" }).And(olivia.Page.Locator(".lt-table-list"))
            : content.GetByRole(AriaRole.Table, new() { Name = "Rules with this id" });
        var candidateRows = candidates.Locator(compact ? "li.lt-table-list__row" : "tbody tr");
        await Expect(candidateRows).ToHaveCountAsync(records, new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(olivia, "rule-records", $"stewards-factory governs {records} trees, one record each: olivia chooses each in turn");

        for (var deleted = 0; deleted < records; deleted++)
        {
            await olivia.Shell.GotoAsync($"/access/rules/{rule}");
            await olivia.Shell.ExpectHeadingAsync(rule);
            var delete = content.GetByRole(AriaRole.Button, new() { Name = "Delete rule", Exact = true });
            if (records - deleted > 1)
            {
                await Expect(candidateRows).ToHaveCountAsync(records - deleted, new() { Timeout = PanelSettled.BoundMs });
                if (compact)
                {
                    await Journeys.A7.ReplicationTables.FollowAsync(candidateRows.First, "Open rule");
                }
                else
                {
                    await candidateRows.First.GetByRole(AriaRole.Link).First.ClickAsync();
                }
            }

            await Expect(delete).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
            await delete.ClickAsync();
            var confirm = new ConfirmDialog(olivia.Page, "Delete this rule");
            await confirm.TypeAsync(rule);
            if (deleted == 0)
            {
                await step.ShotAsync(olivia, "confirm-delete-rule", "Delete this rule: the grant to data-stewards stops applying at once; olivia types stewards-factory");
            }

            await confirm.ConfirmAsync("Delete rule");
            await Expect(olivia.Shell.Toasts.Filter(new() { HasText = $"Rule {rule} deleted." }).First).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        }

        // A deleted rule's own address is correctly a 404 (which the browser logs as a
        // console error), so absence is proven where olivia lands: the rules list.
        await olivia.Shell.GotoAsync("/access/rules");
        await content.GetByRole(AriaRole.Searchbox, new() { Name = "Search rules" }).FillAsync(rule);
        await Expect(content.Locator(".lt-access-count[role=status]")).ToHaveTextAsync(new Regex(@"^0( of \d+)? rules"), new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(olivia, "rule-gone", "Every record of stewards-factory is gone");

        var group = Names.Groups.DataStewards;
        await olivia.Shell.GotoAsync($"/access/groups/{group}");
        await olivia.Shell.ExpectHeadingAsync(group);
        await Expect(content.GetByText("This group has no direct members.")).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(olivia, "group-empty", "data-stewards now has no member, and no rule names it directly");

        await content.GetByRole(AriaRole.Button, new() { Name = "Delete group", Exact = true }).ClickAsync();
        var deleteGroup = new ConfirmDialog(olivia.Page, "Delete this group");
        await deleteGroup.TypeAsync(group);
        await step.ShotAsync(olivia, "confirm-delete-group", "Delete this group: olivia types data-stewards");
        await deleteGroup.ConfirmAsync("Delete group");
        await Expect(olivia.Shell.Toasts.Filter(new() { HasText = $"Group {group} deleted." })).ToHaveCountAsync(1, new() { Timeout = PanelSettled.BoundMs });
        await olivia.Shell.ExpectHeadingAsync("Access");
        await Expect(content.GetByRole(AriaRole.Link, new() { Name = group, Exact = true })).ToHaveCountAsync(0, new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(olivia, "group-deleted", "data-stewards is deleted and leaves the groups list");
        Coverage.Hit("use-case:access/group-delete");
        step.Complete();
    }
}
