using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Backup.Tests;

public sealed partial class LatticeBackupRestoreIntegrationTests
{
    // Issue #6547: a restore result resolved from the cross-cluster saga registry
    // carries the saga id, not the operation id the engine armed the previous
    // tree's retained redirect under. Reverting it must still release that
    // redirect and the revert's alias-change reservation.
    [Test]
    public async Task Reverting_a_restore_whose_result_carries_a_different_operation_id_serves_the_previous_tree()
    {
        await _fixture.InitializeAsync();
        await _fixture.GrainFactory.GetGrain<ILattice>(Source).SetAsync("key", Bytes("backup"));
        var backup = await _fixture.Capture.CaptureAsync(
            new LatticeBackupCaptureRequest("resolved-opid-revert", BackupScopeSelector.WholeTree(Source)));
        const string target = "resolved-opid-revert-live";
        await _fixture.GrainFactory.GetGrain<ILattice>(target).SetAsync("key", Bytes("original"));
        var restore = await _fixture.Restore.RestoreAsync(
            new LatticeRestoreRequest(backup.BackupId, target, mode: LatticeRestoreMode.ShadowCutover));
        var resolved = restore with { OperationId = "restore-saga-" + Guid.NewGuid().ToString("N") };

        await _fixture.Restore.RevertRestoreAsync(resolved);

        var registry = _fixture.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        var entry = (await registry.GetEntryAsync(target))!;
        var value = await _fixture.GrainFactory.GetGrain<ILattice>(target).GetAsync("key");
        Assert.Multiple(() =>
        {
            Assert.That(entry.PhysicalTreeId ?? target, Is.EqualTo(restore.PreviousPhysicalTreeId));
            Assert.That(value, Is.EqualTo(Bytes("original")));
        });
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var deletion = _fixture.GrainFactory.GetGrain<ITreeDeletionGrain>(target);
        await deletion.BeginAliasChangeAsync("next-operation");
        await deletion.EndAliasChangeAsync("next-operation");
    }
}
