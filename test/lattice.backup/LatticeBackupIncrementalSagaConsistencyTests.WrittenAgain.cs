namespace Orleans.Lattice.Backup.Tests;

public sealed partial class LatticeBackupIncrementalSagaConsistencyTests
{
    /// <summary>
    /// Issue #7105: a batch writes two keys, and one of them is written again, or deleted, before the increment. The
    /// increment holds the batch's older row after the newer one, and both come into one restore batch.
    /// </summary>
    [Test]
    public async Task A_key_written_again_after_a_batch_is_restored_with_its_newest_value(
        [Values] bool deleted, [Values(1, LatticeRestoreRequest.DefaultApplyBatchSize)] int applyBatchSize)
    {
        var treeId = TreeName("again");
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        var (_, k0, k1) = await PickKeysOnDifferentShardsAsync(tree);
        await tree.SetAsync(k0, Bytes("pre"));
        var baseBackup = await Capture.CaptureAsync(new LatticeBackupCaptureRequest("base", BackupScopeSelector.WholeTree(treeId)));
        await tree.SetManyAtomicAsync([new(k0, Bytes("batch")), new(k1, Bytes("batch"))]);
        if (deleted) await tree.DeleteAsync(k0);
        else await tree.SetAsync(k0, Bytes("newest"));
        Assert.That(await tree.GetAsync(k0), Is.EqualTo(deleted ? null : Bytes("newest")), "precondition: the source");

        var increment = await Incremental.CaptureIncrementalAsync(
            new LatticeBackupIncrementalCaptureRequest("inc", BackupScopeSelector.WholeTree(treeId), baseBackup.BackupId));
        var target = $"{treeId}-restored-{applyBatchSize}";
        await Restore.RestoreAsync(new LatticeRestoreRequest(increment.BackupId, targetTreeId: target, applyBatchSize: applyBatchSize));

        var restored = _cluster.GrainFactory.GetGrain<ILattice>(target);
        Assert.Multiple(async () =>
        {
            Assert.That(increment.Manifest.Kind, Is.EqualTo(BackupKind.Incremental), "precondition: an increment, not a full backup");
            Assert.That(await restored.GetAsync(k0), Is.EqualTo(deleted ? null : Bytes("newest")));
            Assert.That(await restored.GetAsync(k1), Is.EqualTo(Bytes("batch")));
        });
    }
}
