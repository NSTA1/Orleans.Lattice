using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.Api.Schema;
using Orleans.Lattice.Views;

namespace Orleans.Lattice.Api.TreeAdmin.Tests;

/// <summary>
/// Regression tests for the materialised-view existence oracle on
/// <see cref="LatticeTreeAdmin"/>. The per-view verbs used to resolve a view before
/// authorizing it, so an absent name answered not-found while a present view outside
/// the caller's grant answered a denial naming its hidden source tree. A caller
/// without the grant must now receive the same denial either way.
/// </summary>
[TestFixture]
public sealed class LatticeTreeAdminViewExistenceOracleTests
{
    private const string HiddenSource = "payroll";
    private const string PresentView = "salaries";
    private const string AbsentView = "no-such-view";

    /// <summary>
    /// Allows only the listed tree ids (the cluster-wide telemetry scope is "*").
    /// </summary>
    private sealed class PerTreeGate(params string[] allowedTreeIds) : ILatticeAccessGate
    {
        private readonly HashSet<string> _allowed = new(allowedTreeIds, StringComparer.Ordinal);

        public ValueTask<LatticeAccessDecision> AuthorizeAsync(
            in LatticeAccessRequest request, CancellationToken cancellationToken = default)
            => new(_allowed.Contains(request.TreeId)
                ? LatticeAccessDecision.Allow()
                : LatticeAccessDecision.Deny($"no grant on '{request.TreeId}'"));
    }

    private static (LatticeTreeAdmin Facade, ILatticeViewFactory ViewFactory) Create(ILatticeAccessGate gate)
    {
        var factory = Substitute.For<IGrainFactory>();
        var registry = Substitute.For<IViewRegistryGrain>();
        registry.ListAsync().Returns(new List<RuntimeViewRegistration>());
        factory.GetGrain<IViewRegistryGrain>(IViewRegistryGrain.SingletonKey).Returns(registry);

        var projection = Substitute.For<ILatticeViewProjection>();
        projection.ProjectionVersion.Returns("provider-v1");
        var catalog = Substitute.For<IViewCatalog>();
        catalog.TryGet(PresentView).Returns(new ViewRegistration(
            PresentView, HiddenSource, projection, ProjectionProviderKey: "provider-a"));

        var viewFactory = Substitute.For<ILatticeViewFactory>();
        var facade = new LatticeTreeAdmin(
            Substitute.For<ILatticeSchemaControl>(),
            factory,
            new TreeAdminAccessAuthorizer(gate),
            Options.Create(new LatticeApiTreeAdminOptions()),
            new NullTenantContextResolver(),
            viewCatalog: catalog,
            viewFactory: viewFactory);
        return (facade, viewFactory);
    }

    private static async Task<Exception> CaptureAsync(Func<Task> call)
    {
        try
        {
            await call();
        }
        catch (Exception ex)
        {
            return ex;
        }

        Assert.Fail("Expected the call to be refused.");
        throw new InvalidOperationException("unreachable");
    }

    private static void AssertIndistinguishable(Exception present, Exception absent)
    {
        Assert.Multiple(() =>
        {
            Assert.That(present, Is.TypeOf<LatticeAuthorizationDeniedException>());
            Assert.That(absent, Is.TypeOf<LatticeAuthorizationDeniedException>());
            Assert.That(
                present.Message.Replace(PresentView, "{view}", StringComparison.Ordinal),
                Is.EqualTo(absent.Message.Replace(AbsentView, "{view}", StringComparison.Ordinal)));
            Assert.That(present.Message, Does.Not.Contain(HiddenSource));
            Assert.That(((LatticeAuthorizationDeniedException)present).TreeId, Is.Not.EqualTo(HiddenSource));
        });
    }

    [Test]
    public async Task GetViewStatusAsync_does_not_distinguish_a_hidden_view_from_an_absent_one()
    {
        var (facade, _) = Create(new PerTreeGate());

        var present = await CaptureAsync(() => facade.GetViewStatusAsync(PresentView));
        var absent = await CaptureAsync(() => facade.GetViewStatusAsync(AbsentView));

        AssertIndistinguishable(present, absent);
    }

    [Test]
    public async Task DropViewAsync_does_not_distinguish_a_hidden_view_from_an_absent_one()
    {
        var (facade, viewFactory) = Create(new PerTreeGate());

        var present = await CaptureAsync(() => facade.DropViewAsync(PresentView));
        var absent = await CaptureAsync(() => facade.DropViewAsync(AbsentView));

        AssertIndistinguishable(present, absent);
        await viewFactory.DidNotReceive().DeleteAsync(Arg.Any<string>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public void A_caller_holding_the_cluster_telemetry_grant_still_learns_a_view_is_absent()
    {
        var (facade, viewFactory) = Create(new PerTreeGate(TreeAdminAccessAuthorizer.ClusterWideScope));

        Assert.That(async () => await facade.GetViewStatusAsync(AbsentView), Throws.TypeOf<KeyNotFoundException>());
        Assert.That(async () => await facade.DropViewAsync(AbsentView), Throws.Nothing);
        viewFactory.DidNotReceive().DeleteAsync(Arg.Any<string>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task A_caller_authorized_over_the_source_can_drop_the_view()
    {
        var (facade, viewFactory) = Create(new PerTreeGate(HiddenSource));

        await facade.DropViewAsync(PresentView);

        await viewFactory.Received(1).DeleteAsync(PresentView, Arg.Any<CancellationToken>());
    }
}
