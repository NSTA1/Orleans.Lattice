using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Cast;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Checkpoints;
using Orleans.Lattice.Explorer.EndToEnd.Tests.FeatureCoverage;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Story;
using static Microsoft.Playwright.Assertions;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Contoso;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.C3;

/// <summary>
/// Journey C3 (#5391), offboarding and lifecycle: priya moves to another team, and olivia
/// removes her from the stewards while her session is still open and watches her rights
/// withdraw; then month-end housekeeping undoes, in the order a real estate would, what
/// Acts I and II built - the task board is disabled and uninstalled, the stewards' rule and
/// group are deleted, replication and schedules are switched off, the old baseline is
/// deleted, a storage-side deletion is reconciled, the snapshot trees are purged, and the
/// status view is rebuilt, stopped and dropped.
/// </summary>
/// <remarks>
/// Every step is driven through the Explorer. The one off-UI action, C3.7's deletion of
/// <c>lines-full</c>'s manifest from the backup store, is the harness acting as the storage
/// incident it models (<see cref="Estate.JourneyEstate.DeleteBackupArtifactAsync"/>).
/// </remarks>
[Journey(C3Step.JourneyId)]
[JourneyChapter("C3", After = new[] { "U3", "A5", "A6", "A10", "A12", "C1" })]
public sealed partial class OffboardingJourney : JourneyChapter
{
    private static readonly TimeSpan OperationPatience = TimeSpan.FromMinutes(5);

    /// <inheritdoc />
    public override async Task RunAsync(ChapterContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        var estate = context.Estate;
        var task = U3Task(context);

        await using var olivia = await estate.SignInAsAsync(Personas.Olivia);
        await using var priya = await estate.SignInAsAsync(Personas.Priya, options: new PersonaSessionOptions { Path = EntryPath });
        await using var priyasBoard = await estate.SignInAsAsync(Personas.Priya);
        await priyasBoard.Shell.GotoAsync(BoardPath(task.Id));

        await RemoveMemberWhileSessionIsOpenAsync(olivia, priya, priyasBoard);
        await ConfirmRoleWithdrawnAsync(olivia, priya, priyasBoard, task.Title);
        await DisableAndUninstallTaskBoardAsync(context, olivia);
        await DeleteRuleAndGroupAsync(olivia);
        await DisableReplicationAsync(context, olivia);
        await CancelSchedulesAndDeleteBaselineAsync(olivia);
        await ReconcileStorageDeletionAsync(context, olivia);
        await PurgeSnapshotTreesAsync(olivia);
        await RebuildStopAndDropViewAsync(olivia);
    }

    /// <summary>The order priya has open when the journey starts: one the line feed never rewrites.</summary>
    private static string EntryPath => $"/data/{Names.Trees.FactoryOrders}?key={Uri.EscapeDataString(Names.Orders.Order42)}";

    private static string BoardPath(string taskId) => $"/apps/{Names.Apps.TaskBoard}/window/tasks/{taskId}";

    /// <summary>The U3 task priya has open on her board: the first of her team's cards still to do.</summary>
    private static (string Id, string Title) U3Task(ChapterContext context) =>
        Contracts.Contoso.U3Contract.FirstOpenTask(context.Recall(StoryKeys.TaskBoardTasks));

    /// <summary>
    /// C3.1: olivia removes priya from <c>data-stewards</c>. priya's editor, opened before the
    /// change, is refused on save, and on reload the tree offers her no write affordance.
    /// </summary>
    private static async Task RemoveMemberWhileSessionIsOpenAsync(PersonaSession olivia, PersonaSession priya, PersonaSession priyasBoard)
    {
        using var step = C3Step.Begin(1, "olivia removes priya from data-stewards while priya's session is open");
        var entry = priya.Shell.Content.Locator(".lt-data-entry");
        var edit = entry.GetByRole(AriaRole.Button, new() { Name = "Edit", Exact = true });
        await Expect(edit).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await Expect(priya.Shell.Content.GetByRole(AriaRole.Button, new() { Name = "New entry...", Exact = true })).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(priya, "priya-can-edit", "priya, a data steward, has order/000042 open with Edit, Delete... and New entry... offered");

        var board = new TaskBoardWindow(priyasBoard.Page);
        await board.WaitForBoardAsync();
        await board.ExpectRoleAsync(editor: true);
        await step.ShotAsync(priyasBoard, "priya-board-editor", "In another window priya has the task board open as an editor, a task's detail shown");

        await edit.ClickAsync();
        var editor = priya.Page.GetByRole(AriaRole.Dialog, new() { Name = "Edit entry" });
        await Expect(editor.GetByRole(AriaRole.Textbox, new() { Name = "Value" })).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(priya, "priya-editor-open", "priya opens the editor on the order before anything changes");

        await olivia.Shell.GotoAsync($"/access/groups/{Names.Groups.DataStewards}");
        await olivia.Shell.ExpectHeadingAsync(Names.Groups.DataStewards);
        var compactMembers = await olivia.Shell.IsCompactAsync();
        var members = compactMembers
            ? olivia.Shell.Content.GetByRole(AriaRole.Region, new() { Name = "Direct members" }).And(olivia.Page.Locator(".lt-table-list"))
            : olivia.Shell.Content.GetByRole(AriaRole.Table, new() { Name = "Direct members" });
        await Expect(members).ToContainTextAsync(Personas.Priya.Id, new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(olivia, "group-with-priya", "olivia opens data-stewards: priya is a direct member");

        ILocator? memberSheet = null;
        if (compactMembers)
        {
            // The compact list's rows carry no Remove button: it is the member sheet's action.
            memberSheet = await Journeys.A7.ReplicationTables.OpenDetailAsync(Journeys.A7.ReplicationTables.CompactRow(members, Personas.Priya.Id));
            await memberSheet.Locator(".lt-dialog__actions").GetByRole(AriaRole.Button, new() { Name = "Remove member", Exact = true }).First.ClickAsync();
        }
        else
        {
            await olivia.Shell.Content.GetByRole(AriaRole.Button, new() { Name = $"Remove {Personas.Priya.Id}", Exact = true }).ClickAsync();
        }

        var confirm = new ConfirmDialog(olivia.Page, "Remove this member");
        await confirm.TypeAsync(Personas.Priya.Id);
        await step.ShotAsync(olivia, "confirm-remove", "Remove this member: olivia types priya to confirm");
        await confirm.ConfirmAsync("Remove member");
        // The confirmation closes as soon as it is pressed, before the write behind it returns,
        // so the toast is bounded by the server write, not by Playwright's 5-second default.
        await Expect(olivia.Shell.Toasts.Filter(new() { HasText = $"{Personas.Priya.Id} removed from {Names.Groups.DataStewards}." })).ToHaveCountAsync(1, new() { Timeout = PanelSettled.BoundMs });
        if (memberSheet is not null && await memberSheet.IsVisibleAsync())
        {
            await Journeys.A7.ReplicationTables.CloseDetailAsync(memberSheet);
        }

        await Expect(members.GetByText(Personas.Priya.Id, new() { Exact = true })).ToHaveCountAsync(0, new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(olivia, "priya-removed", "priya is removed from data-stewards");

        var save = editor.GetByRole(AriaRole.Button, new() { Name = "Save", Exact = true });
        var refused = editor.Locator(".lt-data-editor__error");
        await MembershipPropagation.EnforcedAsync("priya's save", async () =>
        {
            if (!await editor.IsVisibleAsync())
            {
                await edit.ClickAsync();
                await Expect(editor.GetByRole(AriaRole.Textbox, new() { Name = "Value" })).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
            }

            var saved = priya.Shell.Toasts.Filter(new() { HasText = "saved." });
            await save.ClickAsync();

            // While the removal propagates, the pre-save re-read can already be hidden from
            // priya while her write grant still answers: the editor then reports a conflict.
            // Overwriting issues the write itself, which is refused or lands like any save.
            var conflict = editor.Locator(".lt-data-editor__conflict");
            await Expect(refused.Or(saved).Or(conflict)).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
            if (await conflict.IsVisibleAsync())
            {
                await conflict.GetByRole(AriaRole.Button, new() { Name = "Overwrite with my value", Exact = true }).ClickAsync();
                await Expect(refused.Or(saved)).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
            }

            return await refused.IsVisibleAsync();
        });
        await step.ShotAsync(priya, "priya-save-refused", "priya's next save, from the editor she already had open, is refused");

        await priya.Page.Keyboard.PressAsync("Escape");
        var writeAffordances = priya.Shell.Content.Locator("[data-lt-command^=\"data.\"][data-lt-command$=\"-entry\"]");

        // Removal also withdraws priya's read on the tree once it propagates, and the Explorer
        // then answers the address with its not-found page rather than disclosing the tree.
        // Either settled state - the entry without Edit, an empty state, or not-found - must
        // offer no write affordance.
        var notFound = priya.Shell.Content.GetByRole(AriaRole.Heading, new() { Name = "Nothing lives at this address", Exact = true });
        await MembershipPropagation.EnforcedAsync("priya's write affordances after a reload", async () =>
        {
            await priya.Shell.GotoAsync(EntryPath);
            await Expect(priya.Shell.Heading).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
            await Expect(edit.Or(priya.Shell.Content.Locator(".lt-empty").First).Or(notFound)).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
            return await writeAffordances.CountAsync() == 0 && await edit.CountAsync() == 0;
        });
        await step.ShotAsync(priya, "priya-affordances-gone", "On refresh the tree offers priya no write affordance");
        Coverage.Hit("use-case:access/remove-member-live");
        step.Complete();
    }

    /// <summary>
    /// C3.2: priya's open task board loses its authority on her next change, and the board is
    /// no longer among her apps; the task board's own page shows olivia the role-holding notice,
    /// which Check again reads afresh; Explain answers priya writing <c>factory-orders</c>: denied.
    /// </summary>
    private static async Task ConfirmRoleWithdrawnAsync(PersonaSession olivia, PersonaSession priya, PersonaSession priyasBoard, string taskTitle)
    {
        using var step = C3Step.Begin(2, "priya no longer holds the task board's editor role; Explain says she may not write the orders");
        var board = new TaskBoardWindow(priyasBoard.Page);
        await Expect(board.Board.Locator("#tb-detail-title")).ToHaveTextAsync(taskTitle, new() { Timeout = PanelSettled.BoundMs });
        await MembershipPropagation.EnforcedAsync("priya's move on her open board", board.MoveIsWithdrawnAsync);
        if (await board.Closed.IsVisibleAsync())
        {
            await Expect(board.Closed).ToContainTextAsync("This app is no longer open to you", new() { Timeout = PanelSettled.BoundMs });
            await Expect(board.Closed).Not.ToContainTextAsync("upgraded", new() { Timeout = PanelSettled.BoundMs });
        }

        await step.ShotAsync(priyasBoard, "priya-board-withdrawn", "priya moves a task on the board she had open: it is withdrawn, the frame saying the app is no longer open to her or the board reporting the move denied");

        var yourApps = priya.Shell.Content;
        await MembershipPropagation.EnforcedAsync("priya's Your apps", async () =>
        {
            await priya.Shell.GotoAsync("/apps");
            await priya.Shell.ExpectHeadingAsync("Apps");
            await Expect(yourApps.Locator(".lt-empty").Or(yourApps.GetByRole(AriaRole.Table)).Or(yourApps.Locator(".lt-table-list")).First).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
            return await yourApps.GetByText(TaskBoardName, new() { Exact = true }).CountAsync() == 0;
        });
        await step.ShotAsync(priya, "priya-apps", "Your apps no longer offers priya the task board");

        await olivia.Shell.GotoAsync($"/apps/{Names.Apps.TaskBoard}");
        var notice = olivia.Shell.Content.Locator("[data-lt-holding]");
        await Expect(notice).ToContainTextAsync(Names.Groups.DataStewards, new() { Timeout = PanelSettled.BoundMs });
        await notice.GetByRole(AriaRole.Button, new() { Name = "Check again", Exact = true }).ClickAsync();
        await Expect(notice).ToContainTextAsync($"editor to {Names.Groups.DataStewards}", new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(olivia, "role-holding-notice", "The task board's page: its editor role is held only through data-stewards; Check again reads the bindings afresh");
        Coverage.Hit("use-case:apps/role-holding-notice");

        await olivia.Shell.GotoAsync($"/access/explain?subject={Personas.Priya.Id}&kind=user&operation=write&tree={Names.Trees.FactoryOrders}");
        var verdict = olivia.Shell.Content.Locator("#lt-access-verdict");
        await Expect(verdict).ToHaveTextAsync("Denied", new() { Timeout = PanelSettled.BoundMs });
        await Expect(olivia.Shell.Content.GetByText("No groups.")).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await step.ShotAsync(olivia, "explain-denied", "Explain priya writing factory-orders: denied, and she is in no group");
        step.Complete();
    }
}
