using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Replication.Tests;

/// <summary>
/// Drift guard for the runtime replication configuration's replay-gate exemption (#6483).
/// Core lattice exempts the tree by literal name, so a rename here would silently put it
/// back behind the gate, where data-plane replays after a silo loss starve the read that
/// decides which trees replicate.
/// </summary>
[TestFixture]
[Category("Unit")]
public sealed class ReplicationConfigReplayGateExemptionDriftGuardTests
{
    [Test]
    public void The_replication_config_tree_replays_outside_the_gate()
    {
        Assert.That(BPlusLeafGrain.IsReplayGateExempt(LatticeSystemTreeNames.ReplicationConfig), Is.True);
    }
}
