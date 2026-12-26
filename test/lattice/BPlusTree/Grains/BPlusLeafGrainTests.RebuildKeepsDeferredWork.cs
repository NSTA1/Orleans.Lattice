using System.Text;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// Issues #6961 and #6964 together. A rebuild resets the checkpoint, so a drive that overlaps
    /// it used to take every recorded entry for one the log still serves, and dropped it. The
    /// stored snapshot lacks an undecided prepare and the log is trimmed, so the entry is its only copy.
    /// </summary>
    [Test]
    public async Task Drive_overlapping_a_rebuild_keeps_the_records_the_stored_snapshot_lacks()
    {
        var saga = Guid.NewGuid();
        var (leaf, key) = DeferredWorkLeaf.WithCommittedSaga(saga);
        leaf.Wal[0] = new GrowingWal();
        await leaf.ActivateAsync();
        Assert.That(leaf.Stored!.UnappliedReplayRecords, Is.Not.Empty, "precondition: the stored snapshot lacks the undecided prepare");
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        leaf.Wal[1].TrimThrough(2);
        leaf.Wal[1].GrowTo(3, _ => BuildCommittedSet(DeferredWorkKey(1, 2), DeferredWorkValue("later"), hlcPhysical: 400));

        var persisting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        leaf.State.BeforeWrite = () => { persisting.TrySetResult(); return release.Task; };
        var rebuild = leaf.Grain.RebuildProjectionFromWalAsync();
        await persisting.Task.WaitAsync(TimeSpan.FromSeconds(10));
        var drive = leaf.Grain.DriveStarvedCheckpointAsync();
        await Task.WhenAny(drive, Task.Delay(TimeSpan.FromMilliseconds(300)));
        leaf.State.BeforeWrite = null;
        release.TrySetResult();
        await rebuild;
        await drive;

        await leaf.ActivateAsync();
        leaf.Wal[0].GrowTo(1, _ => BuildTerminal(saga, committed: true));
        await leaf.Grain.ApplyTxTerminalAsync(saga, committed: true);

        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue("saga")));
    }
}