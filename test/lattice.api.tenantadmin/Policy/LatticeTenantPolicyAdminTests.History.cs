using Orleans.Lattice.Api.State;
using Orleans.Lattice.Auth;
using static Orleans.Lattice.Api.TenantAdmin.Tests.Policy.TenantPolicyTestSupport;

namespace Orleans.Lattice.Api.TenantAdmin.Tests.Policy;

/// <summary>Tenant rule change history read through the reserved policy tree.</summary>
public sealed partial class LatticeTenantPolicyAdminTests
{
    [Test]
    public async Task GetRuleHistory_reads_the_tenant_confined_catalog_key_in_the_policy_tree()
    {
        var harness = new Harness();
        harness.Store.Seed(TenantRule(Tenant, "r1", "orders"));

        var page = await harness.Create().GetRuleHistoryAsync(Tenant, "r1", 25, "tok");

        Assert.Multiple(() =>
        {
            Assert.That(page.Status, Is.EqualTo(StateQueryStatus.Found));
            Assert.That(harness.History.Reads, Has.Count.EqualTo(1));
            var read = harness.History.Reads.Single();
            Assert.That(read.TreeId, Is.EqualTo(LatticeAuthReservedTrees.PolicyTreeId));
            Assert.That(read.Key, Is.EqualTo("t/acme/orders\u001ftenant:acme:r1"));
            Assert.That(read.Limit, Is.EqualTo(25));
            Assert.That(read.ContinuationToken, Is.EqualTo("tok"));
        });
    }

    [Test]
    public async Task GetRuleHistory_returns_key_not_found_without_reading_for_an_unknown_rule()
    {
        var harness = new Harness();

        var page = await harness.Create().GetRuleHistoryAsync(Tenant, "missing", 25, null);

        Assert.Multiple(() =>
        {
            Assert.That(page.Status, Is.EqualTo(StateQueryStatus.KeyNotFound));
            Assert.That(harness.History.Reads, Is.Empty);
        });
    }

    [Test]
    public async Task GetRuleHistory_never_addresses_another_tenants_rule()
    {
        var harness = new Harness();
        harness.Store.Seed(TenantRule(OtherTenant, "r1", "orders"));

        var page = await harness.Create().GetRuleHistoryAsync(Tenant, "r1", 25, null);

        Assert.Multiple(() =>
        {
            Assert.That(page.Status, Is.EqualTo(StateQueryStatus.KeyNotFound));
            Assert.That(harness.History.Reads, Is.Empty);
        });
    }

    [Test]
    public async Task GetRuleHistory_never_addresses_an_operator_rule()
    {
        var harness = new Harness();
        harness.Store.Seed(OperatorRule("r1", "t/acme/orders"));

        var page = await harness.Create().GetRuleHistoryAsync(Tenant, "r1", 25, null);

        Assert.Multiple(() =>
        {
            Assert.That(page.Status, Is.EqualTo(StateQueryStatus.KeyNotFound));
            Assert.That(harness.History.Reads, Is.Empty);
        });
    }

    [TestCase(0, 1)]
    [TestCase(-5, 1)]
    [TestCase(1000, 200)]
    public async Task GetRuleHistory_clamps_the_page_size(int requested, int expected)
    {
        var harness = new Harness();
        harness.Store.Seed(TenantRule(Tenant, "r1", "orders"));

        await harness.Create().GetRuleHistoryAsync(Tenant, "r1", requested, null);

        Assert.That(harness.History.Reads.Single().Limit, Is.EqualTo(expected));
    }

    [Test]
    public void GetRuleHistory_fails_closed_without_a_history_reader()
    {
        var harness = new Harness { WithHistory = false };
        harness.Store.Seed(TenantRule(Tenant, "r1", "orders"));

        Assert.That(
            async () => await harness.Create().GetRuleHistoryAsync(Tenant, "r1", 25, null),
            Throws.InvalidOperationException);
    }

    [TestCase(null)]
    [TestCase("")]
    public void GetRuleHistory_rejects_a_missing_rule_id(string? ruleId) =>
        Assert.That(
            async () => await new Harness().Create().GetRuleHistoryAsync(Tenant, ruleId!, 25, null),
            Throws.InstanceOf<ArgumentException>());
}
