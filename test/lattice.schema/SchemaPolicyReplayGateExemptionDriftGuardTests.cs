using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Schema.Tests;

/// <summary>
/// Drift guard for the schema policy trees' replay-gate exemption. Core lattice exempts
/// them by literal name, so a rename here would silently put them back behind the gate,
/// where data-plane replays after a silo loss starve every governed write's policy read.
/// The growing schema trees must stay gated.
/// </summary>
[TestFixture]
[Category("Unit")]
public sealed class SchemaPolicyReplayGateExemptionDriftGuardTests
{
    [Test]
    public void The_schema_policy_trees_replay_outside_the_gate()
    {
        Assert.Multiple(() =>
        {
            Assert.That(BPlusLeafGrain.IsReplayGateExempt(SchemaConstants.PolicyTree), Is.True);
            Assert.That(BPlusLeafGrain.IsReplayGateExempt(SchemaConstants.VersionConfigTree), Is.True);
        });
    }

    [Test]
    public void The_growing_schema_trees_stay_replay_gated()
    {
        Assert.Multiple(() =>
        {
            Assert.That(BPlusLeafGrain.IsReplayGateExempt(SchemaConstants.DeadLetterTree), Is.False);
            Assert.That(BPlusLeafGrain.IsReplayGateExempt(SchemaConstants.PolicyHistoryView), Is.False);
        });
    }
}
