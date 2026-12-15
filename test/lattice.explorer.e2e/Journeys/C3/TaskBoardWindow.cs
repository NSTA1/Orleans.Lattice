using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Shell;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.C3;

/// <summary>
/// An installed app's window as a journey drives it: the frame host, the app's sandboxed
/// frame, and the task board inside it (<c>samples/Explorer/Apps/TaskBoard</c>).
/// </summary>
/// <param name="page">A page showing <c>/apps/{slug}/window</c>.</param>
internal sealed class TaskBoardWindow(IPage page)
{
    /// <summary>The frame host's section.</summary>
    public ILocator Host => page.Locator("section.appframe");

    /// <summary>The app's sandboxed frame element.</summary>
    public ILocator Frame => Host.Locator("iframe");

    /// <summary>The board inside the frame.</summary>
    public IFrameLocator Board => Frame.ContentFrame;

    /// <summary>What the frame host shows in place of the app once it has closed it.</summary>
    public ILocator Closed => Host.GetByRole(AriaRole.Alert);

    /// <summary>
    /// Whether the app has been closed: the frame host shows its closed notice, or the frame host
    /// has left the page because the window's route was withdrawn with the app (the window then
    /// renders the shell's not-found page). Only meaningful once the board has loaded.
    /// </summary>
    public async Task<bool> IsClosedAsync() => await Host.CountAsync() == 0 || await Closed.IsVisibleAsync();

    /// <summary>The board's status line.</summary>
    public ILocator Status => Board.Locator("#tb-status");

    /// <summary>The board's card for <paramref name="title"/>, in any column.</summary>
    /// <param name="title">The card's title.</param>
    public ILocator Card(string title) => Board.Locator("button.tb-card").Filter(new() { HasText = title });

    /// <summary>Waits until the board has loaded its cards.</summary>
    public async Task WaitForBoardAsync()
    {
        await Expect(Frame).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await Expect(Board.Locator("#tb-context")).ToContainTextAsync("task-board", new() { Timeout = PanelSettled.BoundMs });
        // A column shows an li.tb-empty placeholder until the first scan renders, so only a real
        // card (or the access controls render paints alongside it) proves the board has loaded.
        await Expect(Board.Locator("button.tb-card").First).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        // Both controls are always in the DOM and render hides the one the role does not offer, so
        // select the unhidden one: Or(...).First resolves to #tb-add (first in DOM order) even for a viewer.
        await Expect(Board.Locator("#tb-add:not([hidden]), #tb-read-only:not([hidden])").First).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
    }

    /// <summary>Whether the board offers its write controls (an editor) or reads as read-only (a viewer).</summary>
    /// <param name="editor">Whether the board's role is an editor's.</param>
    public async Task ExpectRoleAsync(bool editor)
    {
        var settled = new LocatorAssertionsToBeVisibleOptions { Timeout = PanelSettled.BoundMs };
        if (editor)
        {
            await Expect(Board.Locator("#tb-add")).ToBeVisibleAsync(settled);
            await Expect(Board.Locator("#tb-read-only")).ToBeHiddenAsync(new() { Timeout = PanelSettled.BoundMs });
        }
        else
        {
            await Expect(Board.Locator("#tb-read-only")).ToBeVisibleAsync(settled);
            await Expect(Board.Locator("#tb-add")).ToBeHiddenAsync(new() { Timeout = PanelSettled.BoundMs });
        }
    }

    /// <summary>
    /// Moves the open task to another column and waits until the board has answered, returning
    /// whether the change was withdrawn: the frame host closed the app (its authority was
    /// withdrawn), or the board reports the change refused. <see langword="false"/> when the
    /// board reports the move made.
    /// </summary>
    public async Task<bool> MoveIsWithdrawnAsync()
    {
        var before = await Status.TextContentAsync() ?? string.Empty;
        // The board hides the button for the task's own column; moving there is a silent no-op.
        await Board.Locator("#tb-detail-actions [data-move]:not([hidden])").First.ClickAsync();
        var refused = Status.Filter(new() { HasTextRegex = new Regex(@"\((denied|unavailable)\)") });
        var answered = Status.Filter(new() { HasNotTextRegex = new Regex("^" + Regex.Escape(before) + "$") });
        if (!await EitherVisibleAsync(answered, TimeSpan.FromSeconds(30)))
        {
            throw new TimeoutException("The board neither closed nor answered the move within 30 s.");
        }

        return await IsClosedAsync() || await refused.IsVisibleAsync();
    }

    /// <summary>
    /// Waits until the frame host has closed the app or <paramref name="inFrame"/> (a locator
    /// inside the app's frame) is visible, returning <see langword="false"/> when neither is
    /// within <paramref name="bound"/>. Playwright refuses a frame locator inside a composite
    /// locator, so <c>Closed.Or(inFrame)</c> throws rather than waiting; the two sides are
    /// polled here instead.
    /// </summary>
    public async Task<bool> EitherVisibleAsync(ILocator inFrame, TimeSpan bound)
    {
        var deadline = DateTime.UtcNow + bound;
        while (true)
        {
            if (await IsClosedAsync() || await inFrame.IsVisibleAsync())
            {
                return true;
            }

            if (DateTime.UtcNow >= deadline)
            {
                return false;
            }

            await Task.Delay(100);
        }
    }

    /// <summary>
    /// Presses the board's Refresh and waits until it has answered, returning whether its read
    /// was withdrawn: the frame host closed the app, or the board could not be read because it
    /// was denied. <see langword="false"/> when the board read its cards again.
    /// </summary>
    public async Task<bool> RefreshIsWithdrawnAsync()
    {
        if (await IsClosedAsync())
        {
            return true;
        }

        await Board.Locator("#tb-refresh").ClickAsync();
        var refused = Status.Filter(new() { HasTextRegex = new Regex(@"\((denied|unavailable)\)") });
        return await EitherVisibleAsync(refused, TimeSpan.FromSeconds(10));
    }

    /// <summary>Asserts the window offers no app any more: no frame, whatever the page says instead.</summary>
    /// <param name="shell">The page's shell.</param>
    public async Task ExpectNoAppAsync(ShellPage shell)
    {
        await Expect(shell.Heading).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await Expect(Frame).ToHaveCountAsync(0, new() { Timeout = PanelSettled.BoundMs });
    }
}
