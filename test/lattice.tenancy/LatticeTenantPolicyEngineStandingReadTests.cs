using static Orleans.Lattice.Tenancy.Tests.TenantPolicyTestData;

namespace Orleans.Lattice.Tenancy.Tests;

/// <summary>
/// Unit tests for <see cref="LatticeTenantPolicyEngine.ValidateTenantStandingRead"/>,
/// the narrow read-only rule that lets a suspended tenant's own admins read its
/// standing (issue #6414). The rule must admit exactly the subjects the
/// active-tenant fence would admit were the tenant active, while the fence itself
/// keeps refusing a suspended tenant to everyone.
/// </summary>
[TestFixture]
public sealed class LatticeTenantPolicyEngineStandingReadTests
{
    private const string ClusterGroup = "entra-sales";

    private static readonly TenantId Acme = TenantId.Parse("acme");

    private static async Task<LatticeTenantPolicyEngine> EngineAsync(
        DelegatedTenantAccessFlag? flag, params TenantRecord[] records)
    {
        var registry = new FakeTenantRegistry();
        registry.Records.AddRange(records);
        return new LatticeTenantPolicyEngine(await TenantPolicyEpochTestCluster.LeasedAsync(registry, flag));
    }

    [Test]
    public async Task ValidateTenantStandingRead_admits_the_admin_of_a_suspended_tenant_the_fence_refuses()
    {
        var engine = await EngineAsync(null, Record("acme", TenantStatus.Suspended, admins: ["alice"]));

        Assert.Multiple(() =>
        {
            Assert.That(engine.ValidateTenantStandingRead("alice", [], Acme).Allowed, Is.True);
            Assert.That(engine.ValidateActiveTenant("alice", Acme).Allowed, Is.False, "the data-plane fence is unchanged");
            Assert.That(engine.ValidateActiveTenant("alice", [], Acme).Allowed, Is.False);
        });
    }

    [Test]
    public async Task ValidateTenantStandingRead_denies_a_non_member_of_a_suspended_tenant()
    {
        var engine = await EngineAsync(null, Record("acme", TenantStatus.Suspended, admins: ["alice"]));

        Assert.That(engine.ValidateTenantStandingRead("bob", [], Acme).Allowed, Is.False);
    }

    [Test]
    public async Task ValidateTenantStandingRead_denies_an_unregistered_tenant_and_the_uninitialised_value()
    {
        var engine = await EngineAsync(null, Record("beta", TenantStatus.Suspended, admins: ["alice"]));

        Assert.Multiple(() =>
        {
            Assert.That(engine.ValidateTenantStandingRead("alice", [], Acme).Allowed, Is.False);
            Assert.That(engine.ValidateTenantStandingRead("alice", [], default).Allowed, Is.False);
        });
    }

    [Test]
    public async Task ValidateTenantStandingRead_admits_a_delegated_group_member_only_while_the_flag_is_on()
    {
        var flag = new DelegatedTenantAccessFlag(true);
        var registry = new FakeTenantRegistry();
        registry.Records.Add(Record("acme", TenantStatus.Suspended, admins: ["alice"], members: [ClusterGroup, "carol"]));
        var maintainer = await TenantPolicyEpochTestCluster.LeasedAsync(registry, flag);
        var engine = new LatticeTenantPolicyEngine(maintainer);

        Assert.Multiple(() =>
        {
            Assert.That(engine.ValidateTenantStandingRead("dave", [ClusterGroup], Acme).Allowed, Is.True, "group member");
            Assert.That(engine.ValidateTenantStandingRead("carol", [], Acme).Allowed, Is.True, "direct member");
            Assert.That(engine.ValidateActiveTenant("carol", [], Acme).Allowed, Is.False, "the fence still refuses");
        });

        flag.Set(false);
        await maintainer.BackgroundRebuild;

        Assert.Multiple(() =>
        {
            Assert.That(engine.ValidateTenantStandingRead("dave", [ClusterGroup], Acme).Allowed, Is.False, "off, members are inert");
            Assert.That(engine.ValidateTenantStandingRead("carol", [], Acme).Allowed, Is.False);
            Assert.That(engine.ValidateTenantStandingRead("alice", [], Acme).Allowed, Is.True, "the exact-id admin still reads");
        });
    }

    [Test]
    public async Task ValidateTenantStandingRead_null_arguments_throw()
    {
        var engine = await EngineAsync(null, Record("acme", admins: ["alice"]));

        Assert.Multiple(() =>
        {
            Assert.That(() => engine.ValidateTenantStandingRead(null!, [], Acme), Throws.ArgumentNullException);
            Assert.That(() => engine.ValidateTenantStandingRead("alice", null!, Acme), Throws.ArgumentNullException);
        });
    }

    [Test]
    public void ValidateTenantStandingRead_interface_default_fails_closed()
    {
        ITenantPolicyEngine engine = new DefaultOnlyEngine();

        Assert.Multiple(() =>
        {
            Assert.That(engine.ValidateTenantStandingRead("alice", [], Acme).Allowed, Is.False);
            Assert.That(() => engine.ValidateTenantStandingRead(null!, [], Acme), Throws.ArgumentNullException);
        });
    }

    /// <summary>An engine that inherits every default interface member.</summary>
    private sealed class DefaultOnlyEngine : ITenantPolicyEngine
    {
        public long CurrentEpoch => 0;

        public IReadOnlyList<TenantId> ResolveAllowedTenants(string subjectId) => [];

        public TenantAccessDecision ValidateActiveTenant(string subjectId, TenantId activeTenant)
            => TenantAccessDecision.Allow();

        public TenantAccessDecision ResolveCrossTenantGrant(
            TenantId sourceTenant, TenantId targetTenant, string scope, TenantGrantOperations operation)
            => TenantAccessDecision.Allow();
    }
}
