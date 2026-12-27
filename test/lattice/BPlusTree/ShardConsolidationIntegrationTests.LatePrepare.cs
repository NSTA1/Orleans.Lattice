using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A merge back onto the shard that a split took a slot from, while the slot's owner holds a
/// prepare whose batch the registry does not know. A prepare without its original stamp makes such
/// a merge wait (issue #6987), so these carry theirs.
/// </summary>
public partial class ShardConsolidationIntegrationTests
{
    /// <summary>Issue #6996: the batch was given up, and the key was deleted later.</summary>
    [Test]
    public async Task A_deleted_key_stays_deleted_when_the_owner_still_has_a_prepare_of_a_forgotten_batch()
    {
        const int Source = 3;
        var (treeId, tree, newShard, victim) = await SplitOldRowsAsync("cons-late-prepare", Source);
        await PrepareOnAsync(treeId, newShard, Guid.NewGuid(), victim);
        await DeleteAndReapAsync(treeId, tree, newShard, victim);

        HasWaitedForBatches.In(treeId);
        await RunFoldAsync(treeId, newShard, Source);

        Assert.That((await GetMapAsync(treeId)).Resolve(victim), Is.EqualTo(Source), "precondition: the merge finished");
        Assert.That(await tree.GetAsync(victim), Is.Null);
    }

    /// <summary>
    /// The batch committed, but its outcome has reached only the shard that no longer owns the key.
    /// That shard's row is then the only copy of the value.
    /// </summary>
    [Test]
    public async Task A_committed_value_survives_a_merge_when_only_the_receiver_has_it()
    {
        const int Source = 3;
        var (treeId, tree, newShard, victim) = await SplitOldRowsAsync("cons-only-copy", Source);
        await DeleteAndReapAsync(treeId, tree, newShard, victim);
        var txid = Guid.NewGuid();
        await PrepareOnAsync(treeId, newShard, txid, victim);
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            await _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/{Source}")
                .AppendTxTerminalAsync(txid, committed: true, new Dictionary<string, byte[]> { [victim] = NewValue });
        }

        HasWaitedForBatches.In(treeId);
        await RunFoldAsync(treeId, newShard, Source);

        Assert.That((await GetMapAsync(treeId)).Resolve(victim), Is.EqualTo(Source), "precondition: the merge finished");
        Assert.That(await tree.GetAsync(victim), Is.EqualTo(NewValue));
    }

    /// <summary>A tree of two-hour-old rows, one shard of which has been split, and a key that moved.</summary>
    private async Task<(string TreeId, ILattice Tree, int NewShard, string Victim)> SplitOldRowsAsync(string prefix, int source)
    {
        var treeId = $"{prefix}-{Guid.NewGuid():N}";
        var tree = await _fixture.CreateTreeAsync(treeId);
        var rows = await PopulateTwoHoursAgoAsync(treeId, "orphan", 250);
        var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{treeId}/{source}");
        await split.SplitAsync(sourceShardIndex: source);
        await split.RunSplitPassAsync();
        var map = await GetMapAsync(treeId);
        var newShard = map.GetPhysicalShardIndices().Max();
        return (treeId, tree, newShard, rows.Keys.First(k => map.Resolve(k) == newShard));
    }

    private async Task PrepareOnAsync(string treeId, int shard, Guid txid, string key)
    {
        LatticeTransactionContext.Set(txid);
        try
        {
            using (LatticeAccessGateContext.EnterSystemOrigin())
            using (LatticePreparedContext.BeginScope())
            {
                LatticeOriginalPrepareStampContext.StampPreparedRoute($"{treeId}/{shard}");
                await _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/{shard}").SetAsync(key, NewValue);
            }
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }
    }

    private async Task DeleteAndReapAsync(string treeId, ILattice tree, int owner, string key)
    {
        Assert.That(await tree.DeleteAsync(key), Is.True);
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            var leaf = await _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/{owner}").GetLeafIdForKeyAsync(key);
            var result = await _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(leaf!.Value).CompactTombstonesAsync(TimeSpan.Zero);
            Assert.That(result.EntriesRemoved, Is.GreaterThanOrEqualTo(1), "precondition: compaction removed the delete");
        }
    }
}
