using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Backup.Tests;

public sealed partial class LatticeBackupIncrementalSagaConsistencyTests
{
    /// <summary>
    /// A batch adds to a counter, and another one, prepared later, deletes it or writes a value. The leaf divides, the first one ends on the new leaf, and
    /// that leaf logs the row it makes of it. The increment has that row, and a restore goes by its stamp, which has to be older than the second batch's
    /// (issue #7131).
    /// </summary>
    [Test]
    public async Task What_an_older_batch_has_added_on_a_new_leaf_is_not_restored_over_a_later_one([Values("delete", "value")] string later, [Values] bool incrementBetween)
    {
        const string key = "m";
        var treeId = TreeName("raised");
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(treeId, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 16 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        await tree.SetAsync(key, Counter(8));

        var addIsPrepared = SagaCallGate.HoldNextPrepared();
        var add = _cluster.GrainFactory.BeginAtomicWrite($"add-{Guid.NewGuid():N}").ForTree(treeId).Set(await tree.PnCounter(key).StageIncrementAsync("batch", 2)).CommitAsync();
        await WithTimeout(addIsPrepared.Entered.Task, "the change was never prepared");
        var secondIsPrepared = SagaCallGate.HoldNextPrepared();
        var batch = _cluster.GrainFactory.BeginAtomicWrite($"later-{Guid.NewGuid():N}").ForTree(treeId);
        var second = (later == "delete" ? batch.Delete(key) : batch.Set(key, Counter(4))).CommitAsync();
        await WithTimeout(secondIsPrepared.Entered.Task, "the later batch was never prepared");

        var root = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/0");
        var leaf = await root.GetLeafIdForKeyAsync(key);
        for (var i = 0; await root.GetLeafIdForKeyAsync(key) == leaf; i++)
        {
            Assert.That(i, Is.LessThan(60), "precondition: the leaf divides");
            await tree.SetAsync($"a{i:D2}", Bytes("filler"));
        }

        var backup = await Capture.CaptureAsync(new LatticeBackupCaptureRequest("base", BackupScopeSelector.WholeTree(treeId)));
        addIsPrepared.Release.TrySetResult();
        await WithTimeout(add, "the change never ended");
        if (incrementBetween)
        {
            backup = await IncrementAsync(treeId, backup.BackupId);
            Assert.That(await RestoredAsync("between"), Is.EqualTo(10));
        }

        secondIsPrepared.Release.TrySetResult();
        await WithTimeout(second, "the later batch never ended");
        backup = await IncrementAsync(treeId, backup.BackupId);

        var expected = later == "delete" ? (int?)null : 4;
        Assert.That(Number(await tree.GetAsync(key)), Is.EqualTo(expected), "the source");
        Assert.That(await RestoredAsync("last"), Is.EqualTo(expected), "restored");

        async Task<int?> RestoredAsync(string name)
        {
            await Restore.RestoreAsync(new LatticeRestoreRequest(backup.BackupId, targetTreeId: $"{treeId}-{name}"));
            return Number(await _cluster.GrainFactory.GetGrain<ILattice>($"{treeId}-{name}").GetAsync(key));
        }

        static byte[] Counter(int amount)
        {
            var counter = new PnCounter();
            counter.Increment("before", amount);
            return CrdtShape.ForPnCounter().SerializeState(counter);
        }

        static int? Number(byte[]? value) => value is null ? null : (int)((PnCounter)CrdtShape.ForPnCounter().DeserializeState(value)).Value;
    }
}
