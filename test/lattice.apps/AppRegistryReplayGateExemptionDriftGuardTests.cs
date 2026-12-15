using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Apps.Tests;

/// <summary>
/// Drift guard for the app registry's replay-gate exemption (#6483, #6499). Core lattice
/// exempts the registry by literal name, so a rename here would silently put it back behind
/// the gate, where a busy data plane starves every app-scoped authorization read.
/// </summary>
[TestFixture]
[Category("Unit")]
public sealed class AppRegistryReplayGateExemptionDriftGuardTests
{
    [Test]
    public void The_app_registry_replays_outside_the_gate()
    {
        Assert.That(BPlusLeafGrain.IsReplayGateExempt(AppRegistryTreeNames.RegistryTree), Is.True);
    }
}
