using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.Auth;

namespace Orleans.Lattice.Api.Auth.Tests;

public sealed partial class AuthAdminPolicyTests
{
    private const string PolicyTree = "sys-auth-policy";

    private async Task<EntryHistoryPage> PolicyHistoryAsync(string treeId, string ruleId, int minimumRevisions)
    {
        var key = $"{treeId}\u001f{ruleId}";
        var lattice = _fixture.SiloServices.GetRequiredService<IGrainFactory>().GetGrain<ILattice>(PolicyTree);
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (true)
        {
            EntryHistoryPage page;
            using (LatticeAccessGateContext.EnterSystemOrigin())
            {
                page = await lattice.ScanEntryHistoryAsync(key, null, null, 50, null);
            }

            if (page.Revisions.Count >= minimumRevisions || DateTime.UtcNow > deadline)
            {
                return page;
            }

            await Task.Delay(100);
        }
    }

    [Test]
    public async Task PutRuleAsync_and_RemoveRuleAsync_as_admin_record_the_admin_as_history_principal()
    {
        const string tree = "policy-author";
        var rule = AllowUserKey("r-author", Subject, tree, "k1", LatticeOperation.Read);

        using (AsAdmin())
        {
            await _fixture.Admin.PutRuleAsync(rule);
            await _fixture.Admin.RemoveRuleAsync(tree, "r-author");
        }

        var page = await PolicyHistoryAsync(tree, "r-author", minimumRevisions: 2);

        Assert.That(page.Revisions, Has.Count.EqualTo(2));
        Assert.That(page.Revisions.Select(r => r.Principal),
            Is.All.EqualTo(AuthAdminClusterFixture.BootstrapAdmin),
            "both the upsert and the removal record the server-resolved subject");
    }

    [Test]
    public async Task PutRuleAsync_on_store_outside_facade_records_no_history_principal()
    {
        const string tree = "policy-no-author";
        await _fixture.GrantAsync(AllowUserKey("r-direct", Subject, tree, "k1", LatticeOperation.Read));

        var page = await PolicyHistoryAsync(tree, "r-direct", minimumRevisions: 1);

        Assert.That(page.Revisions, Has.Count.EqualTo(1));
        Assert.That(page.Revisions[0].Principal, Is.Null);
    }

    [Test]
    public async Task PutRuleAsync_with_caller_supplied_author_key_records_resolved_subject()
    {
        const string tree = "policy-spoof";
        var rule = AllowUserKey("r-spoof", Subject, tree, "k1", LatticeOperation.Read);

        using (AsAdmin())
        {
            Orleans.Runtime.RequestContext.Set("ol.author", "mallory");
            try
            {
                await _fixture.Admin.PutRuleAsync(rule);
            }
            finally
            {
                Orleans.Runtime.RequestContext.Remove("ol.author");
            }
        }

        var page = await PolicyHistoryAsync(tree, "r-spoof", minimumRevisions: 1);

        Assert.That(page.Revisions[0].Principal, Is.EqualTo(AuthAdminClusterFixture.BootstrapAdmin),
            "the facade overwrites any ambient author with the subject it resolved itself");
    }
}
