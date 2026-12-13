using NSubstitute;
using Orleans.Lattice.Api.TenantAdmin;
using Orleans.Lattice.Explorer.Core.Tenancy;
using Orleans.Lattice.Explorer.UI.Areas.Tenancy;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Tenancy;

/// <summary>
/// The reserved default tenant, which the cluster never lists, is offered to a
/// proven platform operator by the accessible-tenant list the scope selector and
/// the identity resolver read, and to nobody else.
/// </summary>
[TestFixture]
[FixtureLifeCycle(LifeCycle.InstancePerTestCase)]
public sealed class TenancyAccessibleDefaultTenantTests : TenancyTestContext
{
    [Test]
    public async Task An_operator_who_administers_a_tenant_is_offered_the_default_tenant_too()
    {
        UseTenancyAs(isOperator: true);
        Cluster.WithTenant("zeta");
        var source = new TenancyAccessibleTenantSource(Catalog, new ExplorerTenantContext { ActiveTenant = new ExplorerTenantId("acme") });

        var tenants = await source.GetAccessibleTenantsAsync();

        Assert.That(tenants.Select(tenant => tenant.Value), Is.EqualTo(new[] { "acme", TenantId.DefaultId, "zeta" }),
            "the established tenant leads, and the default tenant takes its place in id order among the rest");
    }

    [Test]
    public async Task An_operator_with_no_established_tenant_is_offered_the_default_tenant_in_order()
    {
        UseTenancyAs(isOperator: true);
        var source = new TenancyAccessibleTenantSource(Catalog, null);

        var tenants = await source.GetAccessibleTenantsAsync();

        Assert.That(tenants.Select(tenant => tenant.Value), Is.EqualTo(new[] { "acme", TenantId.DefaultId }));
    }

    [Test]
    public async Task An_operator_scoped_to_the_default_tenant_is_not_offered_it_twice()
    {
        UseTenancyAs(isOperator: true);
        var source = new TenancyAccessibleTenantSource(Catalog, new ExplorerTenantContext { ActiveTenant = ExplorerTenantId.Default });

        var tenants = await source.GetAccessibleTenantsAsync();

        Assert.That(tenants.Select(tenant => tenant.Value), Is.EqualTo(new[] { TenantId.DefaultId, "acme" }));
    }

    [Test]
    public async Task A_non_operator_list_is_exactly_what_the_cluster_named()
    {
        UseTenancyAs(isOperator: false);
        var source = new TenancyAccessibleTenantSource(Catalog, new ExplorerTenantContext { ActiveTenant = new ExplorerTenantId("acme") });

        var tenants = await source.GetAccessibleTenantsAsync();

        Assert.That(tenants.Select(tenant => tenant.Value), Is.EqualTo(new[] { "acme" }));
    }

    [Test]
    public async Task The_identity_resolver_lands_an_operator_on_the_default_tenant_rather_than_the_first_they_administer()
    {
        UseTenancyAs(isOperator: true);
        var context = new ExplorerTenantContext();
        var view = new ExplorerTenantView(context, new StubGate(true));
        var resolver = new DefaultExplorerTenantIdentityResolver(view, Auth, context, new TenancyAccessibleTenantSource(Catalog, context));

        await resolver.ResolveAsync();

        Assert.That(context.ActiveTenant, Is.EqualTo(ExplorerTenantId.Default));
    }

    [Test]
    public async Task The_operator_standing_is_asked_while_the_tenant_list_is_still_being_read()
    {
        UseTenancyAs(isOperator: true);
        var hold = Cluster.Hold(nameof(FakeTenancyCluster.ListAccessibleTenantsAsync));
        var source = new TenancyAccessibleTenantSource(Catalog, new ExplorerTenantContext { ActiveTenant = new ExplorerTenantId("acme") });

        var pending = source.GetAccessibleTenantsAsync().AsTask();

        Assert.That(pending.IsCompleted, Is.False, "the tenant list is held");
        _ = Switcher!.Received(1).IsOperatorAsync(Arg.Any<CancellationToken>());

        hold.SetResult();
        var tenants = await pending;

        Assert.That(tenants.Select(tenant => tenant.Value), Is.EqualTo(new[] { "acme", TenantId.DefaultId }),
            "a slow list must cost the shell the slower of the two reads, not their sum");
    }

    [Test]
    public async Task A_caller_whose_every_tenant_is_suspended_is_offered_those_tenants()
    {
        Cluster.Tenants["acme"].Status = TenantLifecycleStatus.Suspended;
        Cluster.WithTenant("globex", TenantLifecycleStatus.Suspended);
        UseTenancyAs(isOperator: false);
        var source = new TenancyAccessibleTenantSource(Catalog, null);

        var tenants = await source.GetAccessibleTenantsAsync();

        Assert.That(tenants.Select(tenant => tenant.Value), Is.EqualTo(new[] { "acme", "globex" }));
    }

    [Test]
    public async Task The_identity_resolver_lands_an_admin_of_only_a_suspended_tenant_on_that_tenant()
    {
        UseTenancyAs(isOperator: false);
        Cluster.Tenants["acme"].Status = TenantLifecycleStatus.Suspended;
        var context = new ExplorerTenantContext();
        var view = new ExplorerTenantView(context, new StubGate(false));
        var resolver = new DefaultExplorerTenantIdentityResolver(view, Auth, context, new TenancyAccessibleTenantSource(Catalog, context));

        await resolver.ResolveAsync();

        Assert.That(context.ActiveTenant, Is.EqualTo(new ExplorerTenantId("acme")),
            "scoping to the reserved default instead would resolve the tenant's own address to Not found");
    }

    private sealed class StubGate(bool isOperator) : IExplorerTenantOperatorGate
    {
        public ValueTask<bool> IsPlatformOperatorAsync(CancellationToken cancellationToken = default) => new(isOperator);
    }
}
