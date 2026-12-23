using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree;

public partial class ShardConsolidationIntegrationTests
{
    /// <summary>
    /// Issue #6991. A batch of an older build leaves a copy of all its keys on the shard that one of
    /// its shards once split off. Merging another of them into that shard must not bring such a key back after it was deleted, whether
    /// or not compaction has removed the delete, nor lose a key that only the copy's shard wrote.
    /// </summary>
    [TestCase(false)]
    [TestCase(true)]
    public async Task A_deleted_key_stays_deleted_when_its_shard_merges_into_one_that_holds_a_stray_copy(bool reaped)
    {
        var (treeId, tree, newShard, onNewShard) = await SplitAndPickMovedKeyAsync("cons-stray");
        var map = await GetMapAsync(treeId);
        var donor = newShard - 1;
        var victim = Enumerable.Range(0, 250).Select(i => $"orphan-{i:D5}").First(k => map.Resolve(k) == donor);
        var splitOff = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/{newShard}");
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            var stray = Encoding.UTF8.GetBytes("stray");
            if (reaped)
            {
                // Older than the grace period, as it is once compaction can have removed the delete.
                await splitOff.MergeManyAsync(
                    new() { [victim] = LwwValue<byte[]>.Create(stray, new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.AddDays(-2).Ticks }) },
                    isCrossShardMigration: false);
            }
            else
            {
                await splitOff.AppendTxTerminalAsync(Guid.NewGuid(), committed: true, new Dictionary<string, byte[]> { [victim] = stray });
            }

            Assert.That(await splitOff.GetRawEntryAsync(victim), Is.Not.Null, "precondition: the stray copy exists");
        }

        var count = await tree.CountAsync();
        Assert.That(await tree.DeleteAsync(victim), Is.True);
        if (reaped)
        {
            using (LatticeAccessGateContext.EnterSystemOrigin())
            {
                var leaf = await _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/{donor}").GetLeafIdForKeyAsync(victim);
                var result = await _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(leaf!.Value).CompactTombstonesAsync(TimeSpan.Zero);
                Assert.That(result.EntriesRemoved, Is.GreaterThanOrEqualTo(1), "precondition: compaction removed the delete");
            }
        }

        var writtenBefore = await tree.GetAsync(onNewShard);
        await RunFoldAsync(treeId, donor, newShard);
        Assert.That((await GetMapAsync(treeId)).Resolve(victim), Is.EqualTo(newShard), "precondition: the merge finished");

        var value = await tree.GetAsync(victim);
        Assert.That(value is null ? null : Encoding.UTF8.GetString(value), Is.Null);
        Assert.That(await tree.GetAsync(onNewShard), Is.EqualTo(writtenBefore));
        Assert.That(await tree.CountAsync(), Is.EqualTo(count - 1));
    }

    /// <summary>
    /// Two merges in a row. The first puts a tombstone just above an old copy of the deleted key.
    /// The second merges that shard into the one that keeps a newer copy from before a split.
    /// </summary>
    [Test]
    public async Task A_deleted_key_stays_deleted_when_the_second_of_two_merges_meets_a_newer_old_copy()
    {
        const int Source = 2, Middle = 3;
        var treeId = $"cons-twice-{Guid.NewGuid():N}";
        var tree = await _fixture.CreateTreeAsync(treeId);
        await PopulateTwoHoursAgoAsync(treeId, "orphan", 250);
        var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{treeId}/{Source}");
        await split.SplitAsync(sourceShardIndex: Source);
        await split.RunSplitPassAsync();
        var before = await GetMapAsync(treeId);
        var newShard = before.GetPhysicalShardIndices().Max();
        var victim = Enumerable.Range(0, 250).Select(i => $"orphan-{i:D5}").First(k => before.Resolve(k) == newShard);
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            await _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/{Middle}").MergeManyAsync(
                new() { [victim] = LwwValue<byte[]>.Create([1], new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.AddDays(-2).Ticks }) },
                isCrossShardMigration: false);
        }

        Assert.That(await tree.DeleteAsync(victim), Is.True);
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            var leaf = await _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/{newShard}").GetLeafIdForKeyAsync(victim);
            var result = await _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(leaf!.Value).CompactTombstonesAsync(TimeSpan.Zero);
            Assert.That(result.EntriesRemoved, Is.GreaterThanOrEqualTo(1), "precondition: compaction removed the delete");
        }

        await RunFoldAsync(treeId, newShard, Middle);
        Assert.That(await tree.GetAsync(victim), Is.Null, "after the first merge");
        await RunFoldAsync(treeId, Middle, Source);

        Assert.That((await GetMapAsync(treeId)).Resolve(victim), Is.EqualTo(Source), "precondition: the second merge finished");
        Assert.That(await tree.GetAsync(victim), Is.Null, "after the second merge");
    }
}
