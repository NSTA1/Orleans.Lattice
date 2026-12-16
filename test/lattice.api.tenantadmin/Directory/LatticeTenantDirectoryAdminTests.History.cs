using Orleans.Lattice.Api.State;

namespace Orleans.Lattice.Api.TenantAdmin.Tests.Directory;

/// <summary>Tenant group change history read through the reserved groups tree.</summary>
public sealed partial class LatticeTenantDirectoryAdminTests
{
    [Test]
    public async Task GetGroupHistoryAsync_reads_the_composed_tenant_group_key_in_the_groups_tree()
    {
        var harness = Build(Alice);

        var page = await harness.Admin.GetGroupHistoryAsync(Tenant, "eng", 30, "tok");

        Assert.Multiple(() =>
        {
            Assert.That(page.Status, Is.EqualTo(StateQueryStatus.Found));
            var read = harness.History.Reads.Single();
            Assert.That(read.TreeId, Is.EqualTo("sys-membership-groups"));
            Assert.That(read.Key, Is.EqualTo("t/acme/eng"));
            Assert.That(read.Limit, Is.EqualTo(30));
            Assert.That(read.ContinuationToken, Is.EqualTo("tok"));
        });
    }

    [TestCase(0, 1)]
    [TestCase(5000, 200)]
    public async Task GetGroupHistoryAsync_clamps_the_page_size(int requested, int expected)
    {
        var harness = Build(Alice);

        await harness.Admin.GetGroupHistoryAsync(Tenant, "eng", requested, null);

        Assert.That(harness.History.Reads.Single().Limit, Is.EqualTo(expected));
    }

    [Test]
    public void GetGroupHistoryAsync_rejects_an_invalid_group_name_before_reading()
    {
        var harness = Build(Alice);

        Assert.Multiple(() =>
        {
            Assert.That(
                async () => await harness.Admin.GetGroupHistoryAsync(Tenant, "bad/name", 30, null),
                Throws.InstanceOf<ArgumentException>());
            Assert.That(harness.History.Reads, Is.Empty);
        });
    }
}
