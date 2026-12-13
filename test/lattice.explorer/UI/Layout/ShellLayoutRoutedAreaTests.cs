using Bunit;
using Orleans.Lattice.Explorer.UI.Navigation;
using Orleans.Lattice.Explorer.Tests.UI.Navigation;

namespace Orleans.Lattice.Explorer.Tests.UI.Layout;

/// <summary>
/// Issue #6469: the routed page waits for its own area's answer, not for every
/// area's. One slow probe elsewhere keeps the spine loading, never the page.
/// </summary>
[TestFixture]
[FixtureLifeCycle(LifeCycle.InstancePerTestCase)]
public sealed class ShellLayoutRoutedAreaTests : ShellLayoutTestContext
{
    private readonly TaskCompletionSource<AreaAvailability> _slow = new(TaskCreationOptions.RunContinuationsAsynchronously);

    [Test]
    public void The_routed_page_opens_while_another_areas_probe_is_still_pending()
    {
        AddSlowArea();
        AddArea(new FakeArea("data", "Data", 2));
        Navigation.NavigateTo("data");

        var cut = RenderLayout();

        cut.WaitUntil(() =>
        {
            Assert.That(cut.FindAll("main #page-body"), Has.Count.EqualTo(1), "the routed area answered, so its page opens");
            Assert.That(cut.FindAll("#lt-shell-directory li[data-lt-area-state]"), Is.Empty, "the spine still waits for every area");
        });

        _slow.SetResult(AreaAvailability.Visible);

        cut.WaitUntil(() => Assert.That(cut.FindAll("#lt-shell-directory li[data-lt-area-state=current]"), Has.Count.EqualTo(2)));
        Assert.That(cut.FindAll("main #page-body"), Has.Count.EqualTo(1));
    }

    [Test]
    public void A_hidden_routed_area_is_not_found_while_another_areas_probe_is_still_pending()
    {
        AddSlowArea();
        AddArea(new FakeArea("data", "Data", 2) { Availability = _ => ValueTask.FromResult(AreaAvailability.Hidden) });
        Navigation.NavigateTo("data");

        var cut = RenderLayout();

        cut.WaitUntil(() =>
        {
            Assert.That(cut.FindAll("main #page-body"), Is.Empty, "a hidden area never opens");
            Assert.That(cut.FindAll("main .lt-skeleton"), Is.Empty, "its own answer ends the wait");
        });
    }

    [Test]
    public void A_page_that_gates_itself_opens_while_its_own_areas_probe_is_still_pending()
    {
        AddSlowArea(opensWhileUnchecked: address => address.Path.Count > 0);
        Navigation.NavigateTo("access/orders");

        var cut = RenderLayout();

        cut.WaitUntil(() =>
        {
            Assert.That(cut.FindAll("main #page-body"), Has.Count.EqualTo(1), "a self-gating page does not wait out its area's probe (#6735)");
            Assert.That(cut.FindAll("main .lt-skeleton"), Is.Empty);
        });

        _slow.SetResult(AreaAvailability.Hidden);

        cut.WaitUntil(() => Assert.That(cut.FindAll("main #page-body"), Is.Empty, "a definite refusal still closes the page"));
    }

    [Test]
    public void A_page_that_does_not_gate_itself_waits_for_its_own_areas_probe()
    {
        AddSlowArea(opensWhileUnchecked: address => address.Path.Count > 0);
        Navigation.NavigateTo("access");

        var cut = RenderLayout();

        cut.WaitUntil(() => Assert.That(cut.FindAll("main .lt-skeleton"), Has.Count.EqualTo(1)));
        Assert.That(cut.FindAll("main #page-body"), Is.Empty);

        _slow.SetResult(AreaAvailability.Visible);

        cut.WaitUntil(() => Assert.That(cut.FindAll("main #page-body"), Has.Count.EqualTo(1)));
    }

    private void AddSlowArea(Func<Orleans.Lattice.Explorer.UI.Navigation.Address.ExplorerAddress, bool>? opensWhileUnchecked = null) =>
        AddArea(new FakeArea("access", "Access", 1)
        {
            Availability = _ => new ValueTask<AreaAvailability>(_slow.Task),
            OpensWhileUnchecked = opensWhileUnchecked ?? (_ => false),
        });
}
