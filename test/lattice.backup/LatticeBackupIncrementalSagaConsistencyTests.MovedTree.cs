using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Backup.Tests;

public sealed partial class LatticeBackupIncrementalSagaConsistencyTests
{
    /// <summary>
    /// Issue #7110: an online resize, and a restore by a switch to a copy, give the tree a new physical copy,
    /// whose writes go to a log of its own. An increment has to read that one.
    /// </summary>
    [Test]
    public async Task An_increment_holds_what_was_written_after_the_tree_moved_to_another_copy(
        [Values("resize", "cutover")] string move, [Values] bool baseAfterTheMove)
    {
        var treeId = TreeName(move);
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        await tree.SetAsync("changed", Bytes("old"));
        await tree.SetAsync("deleted", Bytes("old"));
        var baseBackup = await Capture.CaptureAsync(new LatticeBackupCaptureRequest("base", BackupScopeSelector.WholeTree(treeId)));
        var before = (await tree.GetRoutingAsync(forceRefresh: true)).PhysicalTreeId;
        if (move == "resize") await ResizeAsync(tree, treeId);
        else await Restore.RestoreAsync(new LatticeRestoreRequest(baseBackup.BackupId, targetTreeId: treeId, mode: LatticeRestoreMode.ShadowCutover));
        Assert.That((await tree.GetRoutingAsync(forceRefresh: true)).PhysicalTreeId, Is.Not.EqualTo(before), "precondition: the tree has moved");
        await tree.SetAsync("between", Bytes("old"));
        if (baseAfterTheMove)
            baseBackup = await Capture.CaptureAsync(new LatticeBackupCaptureRequest("base2", BackupScopeSelector.WholeTree(treeId)));
        await tree.SetAsync("changed", Bytes("new"));
        await tree.SetAsync("added", Bytes("new"));
        await tree.DeleteAsync("deleted");

        var increment = await Incremental.CaptureIncrementalAsync(
            new LatticeBackupIncrementalCaptureRequest("inc", BackupScopeSelector.WholeTree(treeId), baseBackup.BackupId));
        await Restore.RestoreAsync(new LatticeRestoreRequest(increment.BackupId, targetTreeId: $"{treeId}-restored"));

        var restored = _cluster.GrainFactory.GetGrain<ILattice>($"{treeId}-restored");
        Assert.Multiple(async () =>
        {
            // Only a base of the present copy can carry an increment.
            Assert.That(increment.Manifest.Kind, Is.EqualTo(baseAfterTheMove ? BackupKind.Incremental : BackupKind.Full));
            Assert.That(await restored.GetAsync("between"), Is.EqualTo(Bytes("old")), "between");
            Assert.That(await restored.GetAsync("changed"), Is.EqualTo(Bytes("new")), "changed");
            Assert.That(await restored.GetAsync("added"), Is.EqualTo(Bytes("new")), "added");
            Assert.That(await restored.ExistsAsync("deleted"), Is.False, "deleted");
        });
    }

    /// <summary>
    /// The log is that of the present copy, and so is the pin that keeps it. A second increment resumes
    /// where the first one ended. The old copy's log is the longer one here: with its offsets an increment
    /// would skip the writes. When the tree moves on, the pin goes from the copy it has left.
    /// </summary>
    [Test]
    public async Task Increments_after_a_resize_pin_the_log_of_the_present_copy()
    {
        var treeId = TreeName("pin");
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        for (var i = 0; i < 10; i++)
        {
            await tree.SetAsync("k1", Bytes($"{i}"));
            await tree.SetAsync("k2", Bytes($"{i}"));
        }

        await ResizeAsync(tree, treeId);
        var physical = (await tree.GetRoutingAsync(forceRefresh: true)).PhysicalTreeId;
        var backup = await Capture.CaptureAsync(new LatticeBackupCaptureRequest("base", BackupScopeSelector.WholeTree(treeId)));
        for (var i = 1; i <= 2; i++)
        {
            await tree.SetAsync($"k{i}", Bytes("new"));
            backup = await IncrementAsync(treeId, backup.BackupId);
            Assert.That((backup.Manifest.Kind, backup.Manifest.ConsistencyCut.WalTreeId), Is.EqualTo((BackupKind.Incremental, physical)));
            Assert.That(backup.Manifest.KeyDescriptors.Select(k => k.Key), Is.EqualTo(new[] { $"k{i}" }));
        }

        var pins = SiloServices.GetRequiredService<IWalCursorRegistry>();
        Assert.That((await pins.SnapshotAsync(physical)).Select(c => c.ConsumerId), Does.Contain($"backup:{treeId}"));
        Assert.That((await pins.SnapshotAsync(treeId)).Select(c => c.ConsumerId), Does.Not.Contain($"backup:{treeId}"));

        await ResizeAsync(tree, treeId);
        Assert.That((await IncrementAsync(treeId, backup.BackupId)).Manifest.Kind, Is.EqualTo(BackupKind.Full));
        Assert.That((await pins.SnapshotAsync(physical)).Select(c => c.ConsumerId), Does.Not.Contain($"backup:{treeId}"));
    }

    /// <summary>
    /// A resize is undone: the tree is on its old copy again. What was written to the new one is gone from
    /// the tree, and a backup must hold what the tree holds.
    /// </summary>
    [Test]
    public async Task A_backup_after_an_undone_resize_holds_what_the_tree_holds([Values] bool baseFromTheResizedCopy)
    {
        var treeId = TreeName("undone");
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        await tree.SetAsync("k", Bytes("old"));
        var backup = await Capture.CaptureAsync(new LatticeBackupCaptureRequest("base", BackupScopeSelector.WholeTree(treeId)));
        await ResizeAsync(tree, treeId);
        await tree.SetAsync("k", Bytes("resized"));
        if (baseFromTheResizedCopy)
            backup = await Capture.CaptureAsync(new LatticeBackupCaptureRequest("base2", BackupScopeSelector.WholeTree(treeId)));
        await _cluster.GrainFactory.GetGrain<ITreeResizeGrain>(treeId).UndoResizeAsync();
        Assert.That(await tree.GetAsync("k"), Is.EqualTo(Bytes("old")), "precondition: undone");
        await tree.SetAsync("after", Bytes("new"));

        var next = await IncrementAsync(treeId, backup.BackupId);
        await Restore.RestoreAsync(new LatticeRestoreRequest(next.BackupId, targetTreeId: $"{treeId}-restored"));

        var restored = _cluster.GrainFactory.GetGrain<ILattice>($"{treeId}-restored");
        Assert.That(await restored.GetAsync("k"), Is.EqualTo(Bytes("old")));
        Assert.That(await restored.GetAsync("after"), Is.EqualTo(Bytes("new")));
    }

    /// <summary>The tree moves after the capture has asked for its copy, and before it reads the log.</summary>
    [Test]
    public async Task A_tree_that_moves_during_the_capture_gets_a_full_backup()
    {
        var treeId = TreeName("during");
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        await tree.SetAsync("k", Bytes("old"));
        var baseBackup = await Capture.CaptureAsync(new LatticeBackupCaptureRequest("base", BackupScopeSelector.WholeTree(treeId)));
        SagaCallGate.BeforeNextCaptureGate(async () =>
        {
            await ResizeAsync(tree, treeId);
            await tree.SetAsync("k", Bytes("new"));
        });

        var next = await IncrementAsync(treeId, baseBackup.BackupId);
        await Restore.RestoreAsync(new LatticeRestoreRequest(next.BackupId, targetTreeId: $"{treeId}-restored"));

        Assert.That(next.Manifest.Kind, Is.EqualTo(BackupKind.Full));
        Assert.That(
            (await SiloServices.GetRequiredService<IWalCursorRegistry>().SnapshotAsync(treeId)).Select(c => c.ConsumerId),
            Does.Not.Contain($"backup:{treeId}"), "the pin on the copy it has left");
        Assert.That(await _cluster.GrainFactory.GetGrain<ILattice>($"{treeId}-restored").GetAsync("k"), Is.EqualTo(Bytes("new")));
    }

    /// <summary>
    /// A full backup reads the heads of the log, and only then is its tree resized: its rows are those of the
    /// new copy. The resize is undone. The backup must not pass for one of the old copy.
    /// </summary>
    [Test]
    public async Task A_full_backup_whose_tree_moved_before_the_scan_carries_no_increment([Values] bool set)
    {
        var treeId = TreeName("between");
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        await tree.SetAsync("a", Bytes("old"));
        await tree.SetAsync("b", Bytes("old"));
        var other = TreeName("between-other");
        await _cluster.GrainFactory.GetGrain<ILattice>(other).SetAsync("k", Bytes("old"));
        var moved = false;
        async Task MoveAsync()
        {
            await ResizeAsync(tree, treeId);
            await tree.SetAsync("a", Bytes("resized"));
            await tree.DeleteAsync("b");
            moved = true;
        }

        // A set reads the heads of every member before its fence. A single tree takes its gate only in the open.
        if (set) SagaCallGate.BeforeNextCaptureGate(MoveAsync);
        else SagaCallGate.BeforeNextSnapshotOpen(MoveAsync);
        var scope = BackupScopeSelector.WholeTree(treeId);
        var baseBackup = set
            ? (await Capture.CaptureSetAsync(new LatticeBackupSetCaptureRequest("set", [scope, BackupScopeSelector.WholeTree(other)], crossTreeConsistent: true)))
                .Members.Single(m => m.Manifest.Scope.TreeId == treeId)
            : await Capture.CaptureAsync(new LatticeBackupCaptureRequest("base", scope));
        Assert.That(moved, Is.True, "precondition: the tree has moved during the capture");
        Assert.That((await RestoreAsync(baseBackup, "a", "b")).Values, Is.EqualTo(new[] { "resized", null }), "precondition: the rows of the new copy");
        await _cluster.GrainFactory.GetGrain<ITreeResizeGrain>(treeId).UndoResizeAsync();
        await tree.SetAsync("c", Bytes("new"));

        var next = await IncrementAsync(treeId, baseBackup.BackupId);
        await Restore.RestoreAsync(new LatticeRestoreRequest(next.BackupId, targetTreeId: $"{treeId}-next"));

        var restored = _cluster.GrainFactory.GetGrain<ILattice>($"{treeId}-next");
        Assert.Multiple(async () =>
        {
            Assert.That(next.Manifest.Kind, Is.EqualTo(BackupKind.Full));
            Assert.That(await restored.GetAsync("a"), Is.EqualTo(Bytes("old")), "a");
            Assert.That(await restored.GetAsync("b"), Is.EqualTo(Bytes("old")), "b");
            Assert.That(await restored.GetAsync("c"), Is.EqualTo(Bytes("new")), "c");
        });
    }

    /// <summary>A manifest of v10.6.0 or earlier does not say from which copy it was taken.</summary>
    [TestCase(false, false)]
    [TestCase(true, false)]
    [TestCase(true, true)]
    public async Task Only_a_base_of_the_present_copy_carries_an_increment(bool namesTheCopy, bool namesItsRegistration)
    {
        var treeId = TreeName("unnamed");
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        await tree.SetAsync("k", Bytes("old"));
        var baseBackup = (await Capture.CaptureAsync(new LatticeBackupCaptureRequest("base", BackupScopeSelector.WholeTree(treeId)))).Manifest;
        var cut = baseBackup.ConsistencyCut;
        Assert.That((cut.WalTreeId, cut.WalTreeLineage), Is.EqualTo((treeId, cut.WalTreeLineage)).And.Not.EqualTo((treeId, (Guid?)null)), "precondition");
        var stored = baseBackup with
        {
            ConsistencyCut = cut with { WalTreeId = namesTheCopy ? treeId : null, WalTreeLineage = namesItsRegistration ? cut.WalTreeLineage : null },
        };
        await SiloServices.GetRequiredService<ILatticeBackupSink>().WriteManifestAsync(stored);
        await tree.SetAsync("k", Bytes("new"));
        var pins = SiloServices.GetRequiredService<IWalCursorRegistry>();
        await pins.ReportCursorAsync(treeId, $"backup:{treeId}", HybridLogicalClock.Zero, new HybridLogicalClock { WallClockTicks = 1 });

        var next = await IncrementAsync(treeId, baseBackup.Id);

        Assert.That(next.Manifest.Kind, Is.EqualTo(namesItsRegistration ? BackupKind.Incremental : BackupKind.Full));
        Assert.That((await pins.SnapshotAsync(treeId)).Single(c => c.ConsumerId == $"backup:{treeId}").BlockedAtHlc, Is.Null, "nothing is held back");
    }

    private async Task ResizeAsync(ILattice tree, string treeId)
    {
        await tree.ResizeAsync(64, 64);
        var resize = _cluster.GrainFactory.GetGrain<ITreeResizeGrain>(treeId);
        for (var i = 0; i < 100 && !await tree.IsResizeCompleteAsync(); i++) await resize.RunResizePassAsync();
        Assert.That(await tree.IsResizeCompleteAsync(), Is.True, "precondition: the resize has ended");
    }
}
