using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Backup.Tests;

/// <summary>
/// Drift guard for the backup catalog's replay-gate exemption (#6483). Core lattice exempts
/// the catalog by literal name, so a rename here would silently put it back behind the gate,
/// where data-plane replays after a silo loss starve backup listing. The data-sized backup
/// trees must stay gated.
/// </summary>
[TestFixture]
[Category("Unit")]
public sealed class BackupCatalogReplayGateExemptionDriftGuardTests
{
    [Test]
    public void The_backup_catalog_replays_outside_the_gate()
    {
        Assert.That(BPlusLeafGrain.IsReplayGateExempt(BackupConstants.CatalogTree), Is.True);
    }

    [Test]
    public void The_growing_backup_trees_stay_replay_gated()
    {
        Assert.Multiple(() =>
        {
            Assert.That(BPlusLeafGrain.IsReplayGateExempt(BackupConstants.StoreTree), Is.False);
            Assert.That(BPlusLeafGrain.IsReplayGateExempt(BackupConstants.HealthTree), Is.False);
            Assert.That(BPlusLeafGrain.IsReplayGateExempt(BackupConstants.CatalogHistoryView), Is.False);
            Assert.That(BPlusLeafGrain.IsReplayGateExempt(BackupConstants.CatalogIndexView), Is.False);
        });
    }
}
