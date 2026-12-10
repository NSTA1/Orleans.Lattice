using Orleans.Lattice;
using Orleans.Lattice.Tenancy;
using static Orleans.Lattice.Api.TenantAdmin.Tests.TenantAdminTestSupport;

namespace Orleans.Lattice.Api.TenantAdmin.Tests;

/// <summary>
/// Tests for the suspended-tenant standing read (issue #6414): when the resolver
/// refuses an asserted tenant, <see cref="LatticeTenantSelfService.GetCurrentTenantAsync"/>
/// asks the policy engine's separate standing-read rule, and only a subject that
/// rule admits is told the tenant is suspended. Every other refusal - a non-member,
/// an unregistered tenant, an anonymous caller - surfaces the same generic denial,
/// so the response does not reveal which of them applied (#6231).
/// </summary>
public sealed partial class LatticeTenantSelfServiceTests
{
    private static readonly TenantId Acme = TenantId.Parse("acme");

    [TearDown]
    public void ClearAmbientTenant() => LatticeActiveTenantContext.Current = null;

    private static LatticeTenantSelfService RefusedService(
        FakeTenantRegistry registry, StandingReadEngine engine, LatticeSubject? subject)
    {
        // The resolver refuses the assertion (the fence admits only an active tenant).
        var resolver = new FakeTenantContextResolver(default);
        var membership = subject is null ? null : new FixedMembershipContext(subject.Value);
        return new LatticeTenantSelfService(resolver, engine, registry, membership);
    }

    [Test]
    public async Task GetCurrentTenant_suspended_tenant_admin_reads_its_standing()
    {
        var registry = new FakeTenantRegistry();
        registry.Seed(SeededRecord("acme", TenantStatus.Suspended));
        var engine = new StandingReadEngine(("alice", "acme"));
        LatticeActiveTenantContext.Current = Acme;

        var descriptor = await RefusedService(registry, engine, new LatticeSubject("alice")).GetCurrentTenantAsync();

        Assert.Multiple(() =>
        {
            Assert.That(descriptor.TenantId, Is.EqualTo("acme"));
            Assert.That(descriptor.Status, Is.EqualTo(TenantLifecycleStatus.Suspended));
            Assert.That(descriptor.IsDefault, Is.False);
        });
    }

    [Test]
    public async Task GetCurrentTenant_suspended_tenant_delegated_group_member_reads_its_standing()
    {
        var registry = new FakeTenantRegistry();
        registry.Seed(SeededRecord("acme", TenantStatus.Suspended));
        var engine = new StandingReadEngine(("group:entra-sales", "acme"));
        LatticeActiveTenantContext.Current = Acme;

        var descriptor = await RefusedService(
            registry, engine, new LatticeSubject("dave", ["entra-sales"])).GetCurrentTenantAsync();

        Assert.Multiple(() =>
        {
            Assert.That(descriptor.Status, Is.EqualTo(TenantLifecycleStatus.Suspended));
            Assert.That(engine.LastGroups, Is.EqualTo(new[] { "entra-sales" }), "the caller's groups reach the rule");
        });
    }

    [Test]
    public async Task GetCurrentTenant_non_member_and_unregistered_tenant_get_the_same_generic_denial()
    {
        var registry = new FakeTenantRegistry();
        registry.Seed(SeededRecord("acme", TenantStatus.Suspended));
        var engine = new StandingReadEngine(("alice", "acme"));

        LatticeActiveTenantContext.Current = Acme;
        var nonMember = await CaptureDenialAsync(RefusedService(registry, engine, new LatticeSubject("bob")));

        LatticeActiveTenantContext.Current = TenantId.Parse("ghost");
        var unregistered = await CaptureDenialAsync(RefusedService(registry, engine, new LatticeSubject("alice")));

        Assert.Multiple(() =>
        {
            Assert.That(nonMember.GetType(), Is.EqualTo(unregistered.GetType()));
            Assert.That(nonMember.Message, Is.EqualTo(unregistered.Message));
            Assert.That(nonMember.Message, Is.EqualTo(new LatticeTenantAccessDeniedException().Message));
            Assert.That(nonMember.Message, Does.Not.Contain("acme"));
        });
    }

    [Test]
    public async Task GetCurrentTenant_admitted_subject_of_an_active_tenant_the_resolver_refused_is_denied()
    {
        // The exception reports a non-active tenant only; an active tenant the
        // resolver refused is not its to report.
        var registry = new FakeTenantRegistry();
        registry.Seed(SeededRecord("acme"));
        var engine = new StandingReadEngine(("alice", "acme"));
        LatticeActiveTenantContext.Current = Acme;

        var denial = await CaptureDenialAsync(RefusedService(registry, engine, new LatticeSubject("alice")));

        Assert.That(denial, Is.TypeOf<LatticeTenantAccessDeniedException>());
    }

    [Test]
    public async Task GetCurrentTenant_anonymous_caller_of_a_suspended_tenant_is_denied_without_consulting_the_rule()
    {
        var registry = new FakeTenantRegistry();
        registry.Seed(SeededRecord("acme", TenantStatus.Suspended));
        var engine = new StandingReadEngine(("alice", "acme"));
        LatticeActiveTenantContext.Current = Acme;

        var denial = await CaptureDenialAsync(RefusedService(registry, engine, subject: null));

        Assert.Multiple(() =>
        {
            Assert.That(denial, Is.TypeOf<LatticeTenantAccessDeniedException>());
            Assert.That(engine.Calls, Is.Zero);
        });
    }

    [Test]
    public async Task GetCurrentTenant_suspended_admin_is_still_refused_the_data_plane_answers()
    {
        // The exception is confined to the standing read: the enumeration, which
        // reports what the caller may act on, still honours the resolver's denial.
        var registry = new FakeTenantRegistry();
        registry.Seed(SeededRecord("acme", TenantStatus.Suspended));
        var engine = new StandingReadEngine(("alice", "acme"));
        LatticeActiveTenantContext.Current = Acme;
        var service = RefusedService(registry, engine, new LatticeSubject("alice"));

        await Assert.ThatAsync(
            () => service.ListAccessibleTenantsAsync(),
            Throws.TypeOf<LatticeTenantAccessDeniedException>());
    }

    [Test]
    public async Task GetCurrentTenant_engine_without_a_standing_read_rule_fails_closed()
    {
        // FakeTenantPolicyEngine inherits the interface default, which denies.
        var registry = new FakeTenantRegistry();
        registry.Seed(SeededRecord("acme", TenantStatus.Suspended));
        LatticeActiveTenantContext.Current = Acme;

        var denial = await CaptureDenialAsync(Service(registry, default, ["acme"], new LatticeSubject("alice")));

        Assert.That(denial, Is.TypeOf<LatticeTenantAccessDeniedException>());
    }

    private static async Task<Exception> CaptureDenialAsync(LatticeTenantSelfService service)
    {
        try
        {
            await service.GetCurrentTenantAsync();
        }
        catch (Exception ex)
        {
            return ex;
        }

        Assert.Fail("Expected a denial.");
        throw new InvalidOperationException("unreachable");
    }

    /// <summary>
    /// A policy engine whose standing-read rule admits a fixed set of
    /// (subject-or-<c>group:</c>id, tenant) pairs and whose active-tenant fence
    /// refuses everything, as it does for a suspended tenant.
    /// </summary>
    private sealed class StandingReadEngine(params (string Subject, string Tenant)[] admitted) : ITenantPolicyEngine
    {
        public int Calls { get; private set; }

        public IReadOnlyCollection<string>? LastGroups { get; private set; }

        public long CurrentEpoch => 0;

        public IReadOnlyList<TenantId> ResolveAllowedTenants(string subjectId) => [];

        public TenantAccessDecision ValidateActiveTenant(string subjectId, TenantId activeTenant)
            => TenantAccessDecision.Deny("fenced");

        public TenantAccessDecision ValidateTenantStandingRead(
            string subjectId, IReadOnlyCollection<string> groupIds, TenantId tenant)
        {
            Calls++;
            LastGroups = groupIds;
            var allowed = admitted.Any(a => a.Tenant == tenant.Value
                && (a.Subject == subjectId || groupIds.Any(g => a.Subject == "group:" + g)));
            return allowed ? TenantAccessDecision.Allow() : TenantAccessDecision.Deny("not admitted");
        }

        public TenantAccessDecision ResolveCrossTenantGrant(
            TenantId sourceTenant, TenantId targetTenant, string scope, TenantGrantOperations operation)
            => throw new NotSupportedException();
    }
}
