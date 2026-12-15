using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice;
using Orleans.Lattice.Api.Schema;
using Orleans.Lattice.Auth;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Api.TreeAdmin.Tests;

/// <summary>
/// Regression tests for the structural tenant namespace (<c>t/{tenant}/{name}</c>)
/// guard on the tree-administration facade.
/// </summary>
/// <remarks>
/// The two paths disagreed: the data plane refuses a user-origin call naming a
/// <c>t/</c> id outright ("composed internally by the Lattice tenancy layer"),
/// while this facade accepted one and registered it. The result was a tree that
/// existed in the registry and the catalog but that every subsequent read and
/// write faulted on - a permanently unusable tree planted inside a tenant's
/// namespace. The guard admits exactly one legitimate source: an id whose
/// structural owner is the caller's own ambient active tenant, which is what
/// <c>LatticeTenantScopedTreeAdmin</c> composes.
/// </remarks>
[TestFixture]
public sealed class LatticeTreeAdminTenantNamespaceGuardTests
{
    private const string ViewName = "view-orders";

    private static readonly TenantId Acme = TenantId.Parse("acme");

    [TearDown]
    public void ClearAmbientTenant() => LatticeActiveTenantContext.Current = null;

    private sealed class FixedGate(bool allow) : ILatticeAccessGate
    {
        public ValueTask<LatticeAccessDecision> AuthorizeAsync(
            in LatticeAccessRequest request, CancellationToken cancellationToken = default)
            => new(allow ? LatticeAccessDecision.Allow() : LatticeAccessDecision.Deny("denied by test"));
    }

    private static LatticeTreeAdmin Create(IGrainFactory factory, bool allow = true)
        => new(
            Substitute.For<ILatticeSchemaControl>(),
            factory,
            new TreeAdminAccessAuthorizer(new FixedGate(allow)),
            Options.Create(new LatticeApiTreeAdminOptions()),
            new NullTenantContextResolver());

    private sealed class CountingGate(bool allow) : ILatticeAccessGate
    {
        public int CallCount { get; private set; }

        public ValueTask<LatticeAccessDecision> AuthorizeAsync(
            in LatticeAccessRequest request, CancellationToken cancellationToken = default)
        {
            CallCount++;
            return new(allow ? LatticeAccessDecision.Allow() : LatticeAccessDecision.Deny("no delegated grant"));
        }
    }

    private static LatticeTreeAdmin CreateWithMarker(IGrainFactory factory, ILatticeAccessGate gate)
        => new(
            Substitute.For<ILatticeSchemaControl>(),
            factory,
            new TreeAdminAccessAuthorizer(gate),
            Options.Create(new LatticeApiTreeAdminOptions()),
            new NullTenantContextResolver(),
            crossingMarker: new LatticeTenantCrossingEnforcementMarker());
    [TestCase("t/acme/orders")]
    [TestCase("t/other-tenant/anything")]
    public void CreateTreeAsync_rejects_a_tenant_namespace_id_when_no_tenant_is_in_scope(string treeId)
    {
        var factory = Substitute.For<IGrainFactory>();
        var facade = Create(factory);

        // No ambient active tenant: nothing legitimately composes a t/ id here.
        Assert.That(
            async () => await facade.CreateTreeAsync(treeId),
            Throws.TypeOf<LatticeReservedTreeNamespaceException>());
    }

    [Test]
    public void CreateTreeAsync_denies_another_tenants_namespace_without_a_tenant_gate()
    {
        var factory = Substitute.For<IGrainFactory>();
        var facade = Create(factory);
        LatticeActiveTenantContext.Current = Acme;

        // The crux: operating as acme must not let a caller plant a tree inside
        // globex's structural namespace. With no tenancy gate to decide the
        // crossing it is denied as an authorization failure (issue #6386).
        Assert.That(
            async () => await facade.CreateTreeAsync("t/globex/planted-by-acme"),
            Throws.TypeOf<LatticeAuthorizationDeniedException>());
        Assert.That(factory.ReceivedCalls(), Is.Empty);
    }

    [Test]
    public void A_crossing_reaches_the_authorizer_when_the_tenant_gate_decides_it()
    {
        // Mirrors the data-plane rule: with the tenancy marker registered and a
        // real gate in place the crossing is handed to the gate, so an Active
        // delegated grant (the gate's allow) admits it.
        var gate = new CountingGate(allow: true);
        var facade = CreateWithMarker(Substitute.For<IGrainFactory>(), gate);
        LatticeActiveTenantContext.Current = Acme;

        Exception? caught = null;
        try
        {
            facade.CreateTreeAsync("t/globex/delegated").GetAwaiter().GetResult();
        }
        catch (Exception ex)
        {
            caught = ex;
        }

        Assert.Multiple(() =>
        {
            Assert.That(gate.CallCount, Is.GreaterThan(0), "the crossing must be decided by the gate");
            Assert.That(caught, Is.Not.InstanceOf<LatticeAuthorizationDeniedException>());
            Assert.That(caught, Is.Not.InstanceOf<ArgumentException>());
            Assert.That(caught, Is.Not.InstanceOf<LatticeReservedTreeNamespaceException>());
        });
    }

    [Test]
    public void A_crossing_the_tenant_gate_refuses_is_denied()
    {
        var factory = Substitute.For<IGrainFactory>();
        var facade = CreateWithMarker(factory, new CountingGate(allow: false));
        LatticeActiveTenantContext.Current = Acme;

        Assert.That(
            async () => await facade.CreateTreeAsync("t/globex/no-grant"),
            Throws.TypeOf<LatticeAuthorizationDeniedException>());
    }

    [Test]
    public void A_crossing_is_denied_when_the_marker_is_present_but_only_the_null_gate_is_registered()
    {
        var factory = Substitute.For<IGrainFactory>();
        var facade = new LatticeTreeAdmin(
            Substitute.For<ILatticeSchemaControl>(),
            factory,
            new TreeAdminAccessAuthorizer(new NullLatticeAccessGate()),
            Options.Create(new LatticeApiTreeAdminOptions()),
            new NullTenantContextResolver(),
            crossingMarker: new LatticeTenantCrossingEnforcementMarker());
        LatticeActiveTenantContext.Current = Acme;

        Assert.That(
            async () => await facade.CreateTreeAsync("t/globex/undecidable"),
            Throws.TypeOf<LatticeAuthorizationDeniedException>());
        Assert.That(factory.ReceivedCalls(), Is.Empty);
    }

    [Test]
    public void The_guard_fires_before_any_grain_is_dialed()
    {
        var factory = Substitute.For<IGrainFactory>();
        var facade = Create(factory);

        Assert.That(
            async () => await facade.CreateTreeAsync("t/globex/secrets"),
            Throws.TypeOf<LatticeReservedTreeNamespaceException>());

        Assert.That(factory.ReceivedCalls(), Is.Empty,
            "a reserved id is refused at the facade boundary, before any grain call");
    }

    [Test]
    public void The_guard_fires_even_when_authorization_would_allow()
    {
        var factory = Substitute.For<IGrainFactory>();
        var facade = Create(factory, allow: true);

        // Structural, not authorization-derived: a bootstrap administrator whose
        // gate allows everything is still refused, because the id is uncreatable
        // through this surface for anyone.
        Assert.That(
            async () => await facade.CreateTreeAsync("t/globex/secrets"),
            Throws.TypeOf<LatticeReservedTreeNamespaceException>());
    }

    [TestCase("t/globex/secrets")]
    public void DeleteTreeAsync_rejects_a_foreign_tenant_namespace_id(string treeId)
    {
        var factory = Substitute.For<IGrainFactory>();
        var facade = Create(factory);

        Assert.That(
            async () => await facade.DeleteTreeAsync(treeId),
            Throws.TypeOf<LatticeReservedTreeNamespaceException>());
    }

    [Test]
    public void CreateViewAsync_rejects_a_foreign_tenant_namespace_source()
    {
        var factory = Substitute.For<IGrainFactory>();
        var viewFactory = Substitute.For<ILatticeViewFactory>();
        var facade = new LatticeTreeAdmin(
            Substitute.For<ILatticeSchemaControl>(),
            factory,
            new TreeAdminAccessAuthorizer(new FixedGate(true)),
            Options.Create(new LatticeApiTreeAdminOptions()),
            new NullTenantContextResolver(),
            viewFactory: viewFactory);

        // The caller-supplied source is the authorization boundary, so a view must
        // not be able to mirror another tenant's tree into an ordinary readable one.
        Assert.That(
            async () => await facade.CreateViewAsync(ViewName, "t/globex/secrets", "provider-a", []),
            Throws.TypeOf<LatticeReservedTreeNamespaceException>());

        viewFactory.DidNotReceive().CreateAsync(
            Arg.Any<ILattice>(),
            Arg.Any<string>(),
            Arg.Any<LatticeRuntimeViewProjectionDescriptor>(),
            Arg.Any<CancellationToken>());
    }

    [Test]
    public void A_bare_tree_id_passes_the_namespace_guard()
    {
        // The guard must not disturb ordinary, non-tenant traffic. Asserted on the
        // rejection itself rather than on the call completing, because the grain
        // factory here is a stub: what matters is that a bare id is never refused
        // as reserved.
        var factory = Substitute.For<IGrainFactory>();
        var facade = Create(factory);

        Exception? caught = null;
        try
        {
            facade.CreateTreeAsync("ordinary-tree").GetAwaiter().GetResult();
        }
        catch (Exception ex)
        {
            caught = ex;
        }

        Assert.That(
            caught is LatticeReservedTreeNamespaceException
                || (caught is ArgumentException { Message: var m } && m.Contains("reserved", StringComparison.Ordinal)),
            Is.False,
            $"a bare tree id must not be rejected as reserved (got: {caught?.GetType().Name})");
    }
}
