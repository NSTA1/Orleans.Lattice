using Microsoft.Extensions.Options;
using Orleans.Configuration;
using Orleans.Lattice;
using Orleans.Lattice.Auth;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tenancy;
using static Orleans.Lattice.Api.TenantAdmin.Tests.TenantAdminTestSupport;

namespace Orleans.Lattice.Api.TenantAdmin.Tests;

/// <summary>
/// The member view of <see cref="LatticeTenantGrantAdmin.ListGrantsAsync"/>
/// (#6382): a live member of the grantee tenant may read the grants already
/// Active to its tenant, and nothing else, while delegated tenant access
/// administration is enabled.
/// </summary>
public sealed partial class LatticeTenantGrantAdminTests
{
    private const string GranteeMember = "carol@beta.example";
    private const string GranteeGroup = "t/beta/eng";
    private const string PendingScope = "invoices";

    /// <summary>
    /// A three-tenant registry where <see cref="Grantee"/> holds one Active and one
    /// Pending received grant, issued one grant of its own, and has
    /// <see cref="GranteeMember"/> and <see cref="GranteeGroup"/> as members.
    /// </summary>
    private static FakeTenantRegistry MemberViewRegistry()
    {
        var registry = ThreeTenantRegistry();
        SeedActiveGrant(registry);
        SeedPendingGrant(registry, PendingScope);
        var grantee = registry.Peek(Grantee)!;
        grantee.OfferGrant(
            CrossTenantGrant.Create(Outsider, TenantGranteeKind.Tenant, Scope, TenantGrantOperations.ReadWrite),
            Stamp(120),
            "seed");
        grantee.AddMemberSubject(GranteeMember, Stamp(130), "seed");
        grantee.AddMemberSubject(GranteeGroup, Stamp(131), "seed");
        return registry;
    }

    private static LatticeTenantGrantAdmin AdminAsWithFlag(
        FakeTenantRegistry registry, LatticeSubject? caller, bool delegatedAccessEnabled) =>
        new(
            registry,
            new TenantRegionResidencyAuthorizer(
                new DefaultEffectAllowGate(policyTreeAdminSubjectId: Operator),
                registry,
                caller is null ? null : new FixedMembershipContext(caller.Value),
                () => delegatedAccessEnabled),
            new IncrementingClock(),
            Options.Create(new ClusterOptions { ClusterId = "region-a" }));

    [Test]
    public async Task A_member_of_the_grantee_sees_only_its_active_received_grants()
    {
        var registry = MemberViewRegistry();
        var admin = AdminAsWithFlag(registry, new LatticeSubject(GranteeMember), delegatedAccessEnabled: true);

        var report = await admin.ListGrantsAsync(Grantee);

        Assert.Multiple(() =>
        {
            Assert.That(report.Issued, Is.Empty, "what the tenant issued is admin-only");
            Assert.That(report.Received, Has.Count.EqualTo(1));
            Assert.That(report.Received[0].State, Is.EqualTo(TenantGrantLifecycleState.Active));
            Assert.That(report.Received[0].Scope, Is.EqualTo(Scope));
        });
    }

    [Test]
    public async Task A_member_through_a_resolved_group_sees_the_member_view()
    {
        var registry = MemberViewRegistry();
        var admin = AdminAsWithFlag(
            registry, new LatticeSubject("dave@beta.example", [GranteeGroup]), delegatedAccessEnabled: true);

        var report = await admin.ListGrantsAsync(Grantee);

        Assert.Multiple(() =>
        {
            Assert.That(report.Issued, Is.Empty);
            Assert.That(report.Received, Has.Count.EqualTo(1));
        });
    }

    [Test]
    public async Task The_grantees_admin_still_sees_the_full_report()
    {
        var registry = MemberViewRegistry();
        var admin = AdminAsWithFlag(registry, new LatticeSubject(GranteeAdmin), delegatedAccessEnabled: true);

        var report = await admin.ListGrantsAsync(Grantee);

        Assert.Multiple(() =>
        {
            Assert.That(report.Issued, Has.Count.EqualTo(1));
            Assert.That(report.Received, Has.Count.EqualTo(2));
        });
    }

    [Test]
    public void A_member_is_denied_while_delegated_access_is_disabled()
    {
        var registry = MemberViewRegistry();
        var admin = AdminAsWithFlag(registry, new LatticeSubject(GranteeMember), delegatedAccessEnabled: false);

        Assert.That(
            async () => await admin.ListGrantsAsync(Grantee),
            Throws.TypeOf<LatticeAuthorizationDeniedException>());
    }

    [Test]
    public void A_member_of_a_suspended_tenant_is_denied()
    {
        var registry = MemberViewRegistry();
        registry.Peek(Grantee)!.SetStatus(TenantStatus.Suspended, Stamp(140), "operator");
        var admin = AdminAsWithFlag(registry, new LatticeSubject(GranteeMember), delegatedAccessEnabled: true);

        Assert.That(
            async () => await admin.ListGrantsAsync(Grantee),
            Throws.TypeOf<LatticeAuthorizationDeniedException>());
    }

    [Test]
    public void A_member_of_one_tenant_may_not_read_another_tenants_report()
    {
        var registry = MemberViewRegistry();
        var admin = AdminAsWithFlag(registry, new LatticeSubject(GranteeMember), delegatedAccessEnabled: true);

        Assert.That(
            async () => await admin.ListGrantsAsync(Granter),
            Throws.TypeOf<LatticeAuthorizationDeniedException>());
    }

    [Test]
    public void A_non_member_is_denied_the_member_view()
    {
        var registry = MemberViewRegistry();
        var admin = AdminAsWithFlag(registry, new LatticeSubject("eve@nowhere.example"), delegatedAccessEnabled: true);

        Assert.That(
            async () => await admin.ListGrantsAsync(Grantee),
            Throws.TypeOf<LatticeAuthorizationDeniedException>());
    }

    [Test]
    public void An_anonymous_caller_is_denied_the_member_view()
    {
        var registry = MemberViewRegistry();
        var admin = AdminAsWithFlag(registry, caller: null, delegatedAccessEnabled: true);

        Assert.That(
            async () => await admin.ListGrantsAsync(Grantee),
            Throws.TypeOf<LatticeAuthorizationDeniedException>());
    }

    [Test]
    public void A_member_is_still_denied_every_grant_mutation()
    {
        var registry = MemberViewRegistry();
        var admin = AdminAsWithFlag(registry, new LatticeSubject(GranteeMember), delegatedAccessEnabled: true);

        Assert.Multiple(() =>
        {
            Assert.That(
                async () => await admin.ApproveGrantAsync(Granter, Grantee, PendingScope),
                Throws.TypeOf<LatticeAuthorizationDeniedException>());
            Assert.That(
                async () => await admin.RevokeGrantAsync(Granter, Grantee, Scope),
                Throws.TypeOf<LatticeAuthorizationDeniedException>());
        });
    }
}
