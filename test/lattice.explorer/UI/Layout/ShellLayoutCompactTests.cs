using Bunit;
using Microsoft.AspNetCore.Components;
using Microsoft.AspNetCore.Components.Rendering;
using Microsoft.AspNetCore.Components.Web;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Orleans.Lattice.Explorer.Core.Authentication;
using Orleans.Lattice.Explorer.Tests.UI.Session;
using Orleans.Lattice.Explorer.UI.Design.Components;
using Orleans.Lattice.Explorer.UI.Design.Tokens;
using Orleans.Lattice.Explorer.UI.Layout;
using Orleans.Lattice.Explorer.Tests.UI.Navigation;

namespace Orleans.Lattice.Explorer.Tests.UI.Layout;

/// <summary>
/// The layout below and between the breakpoints: the spine as a rail at medium,
/// and below the small breakpoint the spine in a slide-in sheet and the header's
/// session slots and appearance folded into one overflow menu.
/// </summary>
[TestFixture]
[FixtureLifeCycle(LifeCycle.InstancePerTestCase)]
public sealed class ShellLayoutCompactTests : ShellLayoutTestContext
{
    [Test]
    public void Until_the_width_is_measured_both_forms_render_and_the_breakpoint_layer_chooses()
    {
        AddSlotProbes();
        var cut = RenderLayout();

        var controls = CompactControls(cut);
        Assert.Multiple(() =>
        {
            Assert.That(controls.Select(button => button.TextContent.Trim()), Is.EqualTo(new[] { "Directory", "Menu" }));
            Assert.That(controls.Select(button => button.ClassList.Contains("lt-only-compact")), Is.All.True,
                "the compact controls show only below the small breakpoint");
            Assert.That(cut.Find(".lt-shell-header__wide").ClassList, Does.Contain("lt-medium-up"),
                "the wide controls show only from the medium breakpoint up");
            Assert.That(cut.FindAll(".lt-shell-header__wide [data-probe]"), Has.Count.EqualTo(2));
            Assert.That(cut.Find(".lt-shell-brand__prefix").ClassList, Does.Contain("lt-medium-up"));
            Assert.That(cut.FindAll("#lt-shell-directory"), Has.Count.EqualTo(1));
            Assert.That(cut.Find("#lt-shell-directory").ClassList, Does.Contain("lt-medium-up"));
            Assert.That(cut.Find(".lt-shell").ClassList, Is.EquivalentTo(new[] { "lt-viewport", "lt-shell" }),
                "the root carries no band class: every band style is a size-container query on it");
            Assert.That(
                cut.FindAll(".lt-shell-address-line__hint").Select(hint => (hint.TextContent, hint.ClassList.Contains("lt-only-compact"), hint.ClassList.Contains("lt-medium-up"))),
                Is.EqualTo(new[] { ("Go to or search", true, false), ("Go to an address, search, or type > for a command", false, true) }),
                "the address prompt is drawn in both forms too");
            Assert.That(cut.FindAll(".lt-shell-address-line__edit kbd").Select(key => key.ClassList.Contains("lt-medium-up")), Is.All.True);
            Assert.That(cut.FindAll(".lt-dialog--sheet"), Is.Empty, "both sheets are closed");
        });
    }

    [Test]
    public async Task Measuring_the_expanded_band_drops_the_compact_controls_and_the_utilities()
    {
        AddSlotProbes();
        var cut = RenderLayout();

        await SetBandAsync(cut, 2);

        Assert.Multiple(() =>
        {
            Assert.That(CompactControls(cut), Is.Empty);
            Assert.That(cut.Find(".lt-shell-header__wide").ClassList, Does.Not.Contain("lt-medium-up"));
            Assert.That(cut.FindAll(".lt-shell-header__wide [data-probe]"), Has.Count.EqualTo(2));
            Assert.That(cut.Find(".lt-shell-brand__prefix").ClassList, Does.Not.Contain("lt-medium-up"));
            Assert.That(cut.Find("#lt-shell-directory").ClassList, Does.Not.Contain("lt-medium-up"));
            Assert.That(cut.FindAll("[class*='lt-only-compact'], [class*='lt-medium-up']"), Is.Empty);
        });
    }

    [Test]
    public async Task Measuring_the_compact_band_keeps_only_the_compact_controls_untagged()
    {
        AddSlotProbes();
        var cut = RenderLayout();

        await SetBandAsync(cut, 0);

        var controls = CompactControls(cut);
        Assert.Multiple(() =>
        {
            Assert.That(controls.Select(button => button.TextContent.Trim()), Is.EqualTo(new[] { "Directory", "Menu" }));
            Assert.That(controls.Select(button => button.ClassList.Contains("lt-only-compact")), Is.All.False);
            Assert.That(cut.FindAll(".lt-shell-header__wide"), Is.Empty);
            Assert.That(cut.FindAll("#lt-shell-directory"), Is.Empty);
        });
    }

    [Test]
    public async Task A_sheet_opened_before_the_first_report_stays_open_when_the_report_confirms_compact()
    {
        // At a phone's width the breakpoint layer shows Menu before the browser has
        // reported the band; the report that follows must not close what it opened.
        AddSlotProbes();
        var cut = RenderLayout();
        cut.FindAll(".lt-shell-header button").Single(button => button.TextContent.Trim() == "Menu").Click();

        await SetBandAsync(cut, 0);

        var menu = cut.Find(".lt-dialog--sheet.lt-dialog--end");
        Assert.That(
            menu.QuerySelectorAll(".lt-shell-overflow [data-probe]").Select(element => element.GetAttribute("data-probe")),
            Is.EqualTo(new[] { "connection", "identity" }));
    }

    [Test]
    public void The_overflow_menu_folds_its_slots_before_the_width_is_measured()
    {
        // The real session slots read the band to fold; the menu is compact-only, so it
        // cascades the compact band to them itself.
        var cut = RenderLayout();

        cut.FindAll(".lt-shell-header button").Single(button => button.TextContent.Trim() == "Menu").Click();

        Assert.That(cut.FindAll(".lt-dialog--sheet .lt-shell-overflow section[aria-label='Connection']"), Has.Count.EqualTo(1),
            "the connection indicator renders folded in the menu");
    }

    [Test]
    public async Task At_medium_the_spine_keeps_its_one_form_and_the_breakpoint_layer_narrows_it()
    {
        // #5465: the rail is a size-container query on the column, so measuring the
        // medium band changes nothing in the spine's markup and the first paint at a
        // medium width is already the rail.
        var cut = RenderLayout();
        var before = cut.Find("#lt-shell-directory nav").OuterHtml;

        await SetBandAsync(cut, 1);

        Assert.Multiple(() =>
        {
            Assert.That(cut.Find("#lt-shell-directory").ClassList, Is.EquivalentTo(new[] { "lt-shell-directory" }));
            Assert.That(cut.Find("#lt-shell-directory nav").ClassList, Does.Not.Contain("lt-shell-directory__nav--rail"));
            Assert.That(cut.Find("#lt-shell-directory nav").OuterHtml, Is.EqualTo(before));
        });
    }

    [Test]
    public async Task Compact_moves_the_spine_into_a_sheet_opened_from_the_header()
    {
        AddArea(new FakeArea("data", "Data"));
        var cut = RenderLayout();

        await SetBandAsync(cut, 0);

        var toggle = cut.FindAll(".lt-shell-header button").Single(button => button.TextContent.Trim() == "Directory");
        Assert.Multiple(() =>
        {
            Assert.That(cut.FindAll("#lt-shell-directory"), Is.Empty, "the column is gone");
            Assert.That(cut.Find(".lt-shell").ClassList, Is.EquivalentTo(new[] { "lt-viewport", "lt-shell" }), "compact styling is a container query, not a class");
            Assert.That(toggle.GetAttribute("aria-expanded"), Is.EqualTo("false"));
            Assert.That(cut.FindAll(".lt-dialog--sheet"), Is.Empty);
        });

        toggle.Click();

        var sheet = cut.Find(".lt-dialog--sheet");
        Assert.Multiple(() =>
        {
            Assert.That(sheet.ClassList, Does.Contain("lt-dialog--start"));
            Assert.That(sheet.QuerySelector("[data-lt-command='go.home']"), Is.Not.Null);
            Assert.That(sheet.QuerySelector("[data-lt-command='go.data']"), Is.Not.Null);
            Assert.That(cut.FindAll(".lt-shell-header button").Single(button => button.TextContent.Trim() == "Directory").GetAttribute("aria-expanded"), Is.EqualTo("true"));
        });
    }

    [Test]
    public async Task Following_a_stop_in_the_sheet_closes_it()
    {
        AddArea(new FakeArea("data", "Data"));
        var cut = RenderLayout();
        await SetBandAsync(cut, 0);
        cut.FindAll(".lt-shell-header button").Single(button => button.TextContent.Trim() == "Directory").Click();

        cut.Find(".lt-dialog--sheet [data-lt-command='go.data']").Click();

        Assert.That(cut.FindAll(".lt-dialog--sheet"), Is.Empty);
    }

    [Test]
    public async Task The_shells_own_redirect_leaves_an_open_directory_sheet_open()
    {
        // #6841: on a fresh circuit the shell rewrites "/" to the tenant-rooted home
        // with a replace navigation. The router re-rendering the layout for that
        // rewrite closed a sheet the user had opened meanwhile, so the Directory
        // sheet vanished while its stops were still loading.
        UseTenancy("default");
        Switcher!.IsOperatorAsync(Arg.Any<CancellationToken>()).Returns(new ValueTask<bool>(true));
        AddArea(new FakeArea("data", "Data"));
        var cut = RenderLayout();
        await SetBandAsync(cut, 0);
        cut.WaitForAssertion(() => Assert.That(Navigation.Uri, Is.EqualTo(Navigation.BaseUri + "t/default")));
        OpenDirectorySheet(cut);

        cut.Render(parameters => parameters.Add(layout => layout.Body, PageBody));

        cut.WaitForAssertion(() => Assert.That(cut.Find(".lt-dialog--sheet.lt-dialog--start [data-lt-command='go.data']"), Is.Not.Null));
    }

    [Test]
    public async Task A_session_change_leaves_an_open_directory_sheet_open()
    {
        AddArea(new FakeArea("data", "Data"));
        var cut = RenderLayout();
        await SetBandAsync(cut, 0);
        OpenDirectorySheet(cut);

        ((FakeAuthSession)Services.GetRequiredService<IExplorerAuthSession>()).SignIn("explorer-admin");

        cut.WaitForAssertion(() => Assert.That(cut.Find(".lt-dialog--sheet.lt-dialog--start [data-lt-command='go.data']"), Is.Not.Null));
    }

    [Test]
    public async Task A_navigation_elsewhere_closes_an_open_directory_sheet()
    {
        AddArea(new FakeArea("data", "Data"));
        var cut = RenderLayout();
        await SetBandAsync(cut, 0);
        OpenDirectorySheet(cut);

        NavigateAndRender(cut, "data");

        Assert.That(cut.FindAll(".lt-dialog--sheet"), Is.Empty);
    }

    [Test]
    public async Task Escape_closes_the_directory_sheet()
    {
        var cut = RenderLayout();
        await SetBandAsync(cut, 0);
        cut.FindAll(".lt-shell-header button").Single(button => button.TextContent.Trim() == "Directory").Click();

        cut.Find(".lt-dialog--sheet").KeyDown(new KeyboardEventArgs { Key = "Escape" });

        Assert.That(cut.FindAll(".lt-dialog--sheet"), Is.Empty);
    }

    [Test]
    public async Task The_skip_link_to_the_directory_opens_the_sheet_when_compact()
    {
        var cut = RenderLayout();
        await SetBandAsync(cut, 0);

        cut.FindAll(".lt-shell-skip__link")[0].Click();

        Assert.That(cut.Find(".lt-dialog--sheet").ClassList, Does.Contain("lt-dialog--start"));
    }

    [Test]
    public async Task Compact_keeps_the_brand_whole_by_dropping_its_namespace()
    {
        // #3987: at 390px the full name was cut to "Orleans.Lattice Ex...".
        var cut = RenderLayout();
        Assert.That(cut.Find(".lt-shell-brand").TextContent.Trim(), Is.EqualTo("Orleans.Lattice Explorer"));

        await SetBandAsync(cut, 0);

        Assert.Multiple(() =>
        {
            Assert.That(cut.Find(".lt-shell-brand").TextContent.Trim(), Is.EqualTo("Lattice Explorer"));
            Assert.That(cut.FindAll(".lt-shell-brand__prefix"), Is.Empty);
        });
    }

    [Test]
    public async Task Compact_folds_the_session_slots_and_appearance_into_the_overflow_menu()
    {
        AddSlotProbes();
        var cut = RenderLayout();

        await SetBandAsync(cut, 0);

        Assert.Multiple(() =>
        {
            Assert.That(cut.FindAll(".lt-shell-header [data-probe]"), Is.Empty, "the header keeps only the mark, the name and two buttons");
            Assert.That(cut.Find(".lt-shell-brand").TextContent, Does.Contain("Lattice Explorer"));
            Assert.That(cut.FindAll(".lt-shell-header .lt-shell-menu-host"), Is.Empty);
        });

        cut.FindAll(".lt-shell-header button").Single(button => button.TextContent.Trim() == "Menu").Click();

        var menu = cut.Find(".lt-dialog--sheet.lt-dialog--end");
        Assert.Multiple(() =>
        {
            Assert.That(
                menu.QuerySelectorAll(".lt-shell-overflow [data-probe]").Select(element => element.GetAttribute("data-probe")),
                Is.EqualTo(new[] { "connection", "identity" }),
                "the session slots stack in the menu, connection first");
            Assert.That(menu.QuerySelector("[data-lt-command='appearance.theme.board']"), Is.Not.Null);
            Assert.That(cut.FindAll(".lt-shell > [data-probe='overlay']"), Has.Count.EqualTo(1), "the overlay slot never folds");
        });
    }

    [Test]
    public async Task Widening_again_closes_any_sheet_and_restores_the_header()
    {
        AddSlotProbes();
        var cut = RenderLayout();
        await SetBandAsync(cut, 0);
        cut.FindAll(".lt-shell-header button").Single(button => button.TextContent.Trim() == "Menu").Click();

        await SetBandAsync(cut, 2);

        Assert.Multiple(() =>
        {
            Assert.That(cut.FindAll(".lt-dialog--sheet"), Is.Empty);
            Assert.That(cut.FindAll(".lt-shell-header [data-probe]"), Has.Count.EqualTo(2));
            Assert.That(cut.FindAll("#lt-shell-directory"), Has.Count.EqualTo(1));
        });
    }

    [Test]
    public async Task A_repeated_band_changes_nothing()
    {
        var cut = RenderLayout();
        await SetBandAsync(cut, 0);
        cut.FindAll(".lt-shell-header button").Single(button => button.TextContent.Trim() == "Menu").Click();

        await SetBandAsync(cut, 0);

        Assert.That(cut.FindAll(".lt-dialog--sheet"), Has.Count.EqualTo(1), "the same band does not close an open sheet");
    }

    [Test]
    public async Task The_real_session_slots_render_inline_in_the_header_and_folded_in_the_menu()
    {
        // S2's own slot components, not probes: inline beside the appearance menu
        // while there is room, and in their folded, stacked form inside the menu
        // sheet below the small breakpoint.
        var cut = RenderLayout();

        Assert.Multiple(() =>
        {
            Assert.That(cut.FindAll(".lt-shell-header [role='status'] .lt-pill"), Has.Count.EqualTo(1), "the connection indicator is in the header");
            Assert.That(cut.FindAll(".lt-shell-header section[aria-label='Connection']"), Is.Empty, "not folded while there is room");
        });

        await SetBandAsync(cut, 0);
        Assert.That(cut.FindAll(".lt-shell-header [role='status']"), Is.Empty, "the header folds");

        cut.FindAll(".lt-shell-header button").Single(button => button.TextContent.Trim() == "Menu").Click();

        Assert.That(cut.FindAll(".lt-dialog--sheet .lt-shell-overflow section[aria-label='Connection']"), Has.Count.EqualTo(1),
            "the connection indicator renders folded in the menu");
    }

    [Test]
    public async Task Activating_anything_in_the_overflow_menu_closes_it()
    {
        AddSlotProbes();
        var cut = RenderLayout();
        await SetBandAsync(cut, 0);
        cut.FindAll(".lt-shell-header button").Single(button => button.TextContent.Trim() == "Menu").Click();

        cut.Find(".lt-dialog--sheet [data-lt-command='appearance.theme.board']").Click();

        Assert.Multiple(() =>
        {
            Assert.That(cut.FindAll(".lt-dialog--sheet"), Is.Empty, "the sheet never stacks under an overlay a slot opens");
            Assert.That(Applier.Applied.Last().Theme, Is.EqualTo(Orleans.Lattice.Explorer.UI.Layout.Appearance.ShellTheme.Board),
                "the control still acts before the sheet closes");
        });
    }

    [Test]
    public async Task A_session_modal_opened_from_the_overflow_menu_keeps_the_focus_rather_than_returning_it_to_the_toggle()
    {
        // The modal focuses itself as it opens; were the closing sheet to hand focus back
        // to its Menu toggle, keyboard focus - and Escape - would land outside the dialog.
        var cut = RenderLayout();
        await SetBandAsync(cut, 0);
        var toggle = cut.FindAll(".lt-shell-header button").Single(button => button.TextContent.Trim() == "Menu");
        var toggleRef = MenuToggleId(cut);
        toggle.Click();
        var before = JSInterop.Invocations.Count;

        cut.FindAll(".lt-dialog--sheet .lt-shell-overflow button")
            .First(button => button.TextContent.Contains("Connection", StringComparison.Ordinal))
            .Click();

        var focused = JSInterop.Invocations.Skip(before)
            .Select(invocation => invocation.Arguments.FirstOrDefault())
            .OfType<ElementReference>()
            .Select(element => element.Id)
            .ToList();
        Assert.Multiple(() =>
        {
            Assert.That(toggleRef, Is.Not.Null.And.Not.Empty, "the Menu toggle carries its element reference");
            Assert.That(cut.FindAll(".lt-shell-overflow"), Is.Empty, "the menu sheet closes under the modal");
            Assert.That(focused, Does.Not.Contain(toggleRef), "the closing sheet does not take focus back from the modal");
        });
    }

    [Test]
    public async Task A_sheet_reopened_after_a_session_modal_returns_focus_to_its_toggle_again()
    {
        var cut = RenderLayout();
        await SetBandAsync(cut, 0);
        var toggle = cut.FindAll(".lt-shell-header button").Single(button => button.TextContent.Trim() == "Menu");
        var toggleRef = MenuToggleId(cut);
        toggle.Click();
        cut.FindAll(".lt-dialog--sheet .lt-shell-overflow button")
            .First(button => button.TextContent.Contains("Connection", StringComparison.Ordinal))
            .Click();
        await cut.InvokeAsync(() => Services.GetRequiredService<Orleans.Lattice.Explorer.UI.Session.SessionChromeState>().CloseOverlay());

        cut.FindAll(".lt-shell-header button").Single(button => button.TextContent.Trim() == "Menu").Click();
        var before = JSInterop.Invocations.Count;
        cut.Find(".lt-dialog--sheet [data-lt-command='appearance.theme.board']").Click();

        Assert.That(
            JSInterop.Invocations.Skip(before).Select(invocation => invocation.Arguments.FirstOrDefault()).OfType<ElementReference>().Select(element => element.Id),
            Does.Contain(toggleRef),
            "an ordinary close hands focus back to the toggle");
    }

    [Test]
    public async Task The_measured_band_reaches_the_page()
    {
        var cut = Render<ShellLayout>(parameters => parameters.Add(layout => layout.Body, builder =>
        {
            builder.OpenComponent<BandProbe>(0);
            builder.CloseComponent();
        }));
        Assert.That(cut.Find("[data-band]").GetAttribute("data-band"), Is.EqualTo("none"),
            "nothing is cascaded until measured, so a primitive renders its wide form");

        await SetBandAsync(cut, 0);

        Assert.That(cut.Find("[data-band]").GetAttribute("data-band"), Is.EqualTo("Compact"));
    }

    /// <summary>The element reference the layout holds for its compact Menu toggle.</summary>
    private static string MenuToggleId(IRenderedComponent<ShellLayout> cut) =>
        ((ElementReference)typeof(ShellLayout).GetField("_menuToggle", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(cut.Instance)!).Id;

    /// <summary>The header's compact controls (Directory and Menu): its own buttons, never the wide controls' buttons.</summary>
    private static void OpenDirectorySheet(IRenderedComponent<ShellLayout> cut)
    {
        cut.FindAll(".lt-shell-header button").Single(button => button.TextContent.Trim() == "Directory").Click();
        Assert.That(cut.FindAll(".lt-dialog--sheet.lt-dialog--start"), Has.Count.EqualTo(1));
    }

    private static IReadOnlyList<AngleSharp.Dom.IElement> CompactControls(IRenderedComponent<ShellLayout> cut) =>
        cut.FindAll(".lt-shell-header > button, .lt-shell-header__end > button");

    /// <summary>A page that shows the band the layout cascades to it.</summary>
    public sealed class BandProbe : ComponentBase
    {
        [CascadingParameter(Name = LtBreakpointCascade.Name)]
        internal LtBreakpoint? Band { get; set; }

        /// <inheritdoc />
        protected override void BuildRenderTree(RenderTreeBuilder builder)
        {
            builder.OpenElement(0, "p");
            builder.AddAttribute(1, "data-band", Band?.ToString() ?? "none");
            builder.CloseElement();
        }
    }
}
