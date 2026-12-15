using Orleans.Lattice.Auth;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Membership;

namespace Orleans.Lattice.Tenancy.Tests;

/// <summary>
/// Drift guard for the control-plane replay-gate exemption (#6483, #6499). Core lattice
/// cannot see the membership, auth, and tenancy tree-name constants, so it exempts their
/// policy trees from the replay gate by literal name. A rename on either side would silently
/// put a control-plane tree back behind the gate, where a busy data plane starves it.
/// </summary>
[TestFixture]
[Category("Unit")]
public sealed class ControlPlaneReplayGateExemptionDriftGuardTests
{
    [TestCase(MembershipConstants.GroupsTree)]
    [TestCase(MembershipConstants.EdgesTree)]
    [TestCase(AuthConstants.PolicyTree)]
    [TestCase(TenantTreeNames.RegistryTree)]
    public void A_control_plane_policy_tree_replays_outside_the_gate(string treeId)
    {
        Assert.That(BPlusLeafGrain.IsReplayGateExempt(treeId), Is.True);
    }

    [TestCase(MembershipConstants.GroupsHistoryView)]
    [TestCase(MembershipConstants.EdgesHistoryView)]
    [TestCase(AuthConstants.AuditTree)]
    [TestCase(AuthConstants.AdminAuditTree)]
    [TestCase(AuthConstants.PolicyHistoryView)]
    [TestCase(TenantTreeNames.RegistryHistoryView)]
    [TestCase(TenantTreeNames.UsageTree)]
    [TestCase(TenantTreeNames.OverageTree)]
    public void A_control_plane_tree_that_grows_with_traffic_stays_gated(string treeId)
    {
        Assert.That(BPlusLeafGrain.IsReplayGateExempt(treeId), Is.False);
    }
}
