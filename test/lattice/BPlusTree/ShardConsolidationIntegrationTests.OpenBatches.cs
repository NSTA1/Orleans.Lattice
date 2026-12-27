using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree;

public partial class ShardConsolidationIntegrationTests
{
    /// <summary>
    /// Issue #7023. A batch has been open for two hours. The key's owner has lost its prepare, and the batch's end has reached
    /// only the shard that gave the key away. Then the two shards are merged. That shard's row is two hours old and the only copy
    /// of a confirmed value. The merge waits until the batch has ended on the owner too.
    /// </summary>
    [Test]
    public async Task A_value_of_a_batch_that_was_open_for_two_hours_survives_a_merge_between_its_two_ends()
    {
        const int Source = 3;
        var (treeId, tree, newShard, victim) = await SplitOldRowsAsync("cons-long-batch", Source);
        await DeleteAndReapAsync(treeId, tree, newShard, victim);
        var batch = Guid.NewGuid();
        var registry = TxRegistryRouting.GetRegistry(_cluster.GrainFactory, treeId, batch);
        await registry.RegisterParticipantsAsync(batch, [Source, newShard]);
        await registry.MarkCommittedAsync(batch);
        await EndOnAsync(Source);

        var fold = Consolidator(treeId, newShard);
        await fold.StartAsync(Source);
        for (var i = 0; i < 8; i++)
            await fold.RunConsolidationPassAsync();
        Assert.That((await fold.GetProgressAsync()).Phase, Is.EqualTo(ShardConsolidationPhase.Drain), "it waits for the batch");

        await EndOnAsync(newShard);
        await registry.ForgetAsync(batch);
        for (var i = 0; i < 64 && !await fold.IsIdleAsync(); i++)
            await fold.RunConsolidationPassAsync();

        Assert.That((await GetMapAsync(treeId)).Resolve(victim), Is.EqualTo(Source), "precondition: the merge finished");
        Assert.That(await tree.GetAsync(victim), Is.EqualTo(NewValue));

        async Task EndOnAsync(int shard)
        {
            var stamp = new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.AddHours(-2).AddMinutes(5).Ticks };
            using (LatticeAccessGateContext.EnterSystemOrigin())
            using (LatticeOriginalPrepareStampContext.With(new Dictionary<string, HybridLogicalClock> { [victim] = stamp }))
            {
                await _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/{shard}")
                    .AppendTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [victim] = NewValue });
            }
        }
    }
}
