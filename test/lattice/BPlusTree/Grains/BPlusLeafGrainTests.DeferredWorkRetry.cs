using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A replay that is interrupted after it has applied a deferred record, and is tried again by the
/// same activation. Where the log is trimmed, the second attempt replaces the leaf's rows with the
/// stored snapshot, and the first attempt's effects go with them.
/// </summary>
public partial class BPlusLeafGrainTests
{
    public enum DeferredRecord { Commit, RangeDelete }

    [Test]
    public async Task Deferred_record_an_interrupted_replay_applied_survives_the_retry_that_reloads_the_snapshot(
        [Values] DeferredRecord deferred, [Values] bool secondAttemptIsStored)
    {
        var (saga, undecided) = (Guid.NewGuid(), Guid.NewGuid());
        var (key, other) = (DeferredWorkKey(1), DeferredWorkKey(1, 1));
        var expected = deferred == DeferredRecord.Commit ? DeferredWorkValue("v") : null;
        var leaf = new DeferredWorkLeaf();
        leaf.Wal[0].GrowTo(1, _ => deferred == DeferredRecord.Commit
            ? BuildTerminal(saga, committed: true)
            : BuildDeleteRange(key, key + "\0", hlcPhysical: 300, treeId: MaterialiserTreeId));
        leaf.Wal[1].GrowTo(3, o => o switch
        {
            1 => BuildCommittedSet(other, DeferredWorkValue("other"), hlcPhysical: 90),
            2 when deferred == DeferredRecord.Commit => BuildPreparedSet(saga, key, DeferredWorkValue("v"), hlcPhysical: 100) with { PrepareStampOriginal = true },
            2 => BuildCommittedSet(key, DeferredWorkValue("v"), hlcPhysical: 100),
            _ => BuildPreparedSet(undecided, DeferredWorkKey(1, 2), DeferredWorkValue("undecided"), hlcPhysical: 120) with { PrepareStampOriginal = true },
        });

        // The snapshot taken before the deferred records are applied is kept; the one the
        // interrupted attempt offers after them is not.
        var interrupted = false;
        leaf.OnSave = _ => interrupted ? LeafSnapshotSaveOutcome.Declined : LeafSnapshotSaveOutcome.Kept;
        leaf.Registry.GetStatusForSettlementAsync(undecided).Returns(_ =>
        {
            if (interrupted)
                return Task.FromResult(TxStatus.InFlight);
            interrupted = true;
            Assert.That(leaf.Stored?.UnappliedReplayRecords, Is.Not.Empty, "precondition: the stored snapshot claims past what it lacks");
            leaf.Wal[1].TrimThrough(1);
            throw new OperationCanceledException("the attempt is interrupted");
        });
        Assert.CatchAsync(() => leaf.ActivateAsync());
        Assert.That(interrupted, Is.True, "precondition: the first attempt applied the deferred record");
        if (secondAttemptIsStored)
            leaf.OnSave = null;

        // The first request still meets the interrupted attempt; the next one starts another.
        Assert.ThrowsAsync<LatticeSaturatedException>(() => leaf.Grain.GetAsync(key));
        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(expected), "the second attempt");
        Assert.That(await leaf.Grain.GetAsync(other), Is.EqualTo(DeferredWorkValue("other")));

        leaf.OnSave = null;
        for (var restart = 0; restart < 2; restart++)
        {
            await leaf.RestartAsync(cleanly: true);
            Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(expected), $"restart {restart}");
        }
    }
}
