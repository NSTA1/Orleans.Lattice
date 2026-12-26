using System.Diagnostics;
using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests.BPlusTree;

public partial class ShardConsolidationIntegrationTests
{
    /// <summary>
    /// A shard near the end of a merge refuses the slots it gives away before the map names their
    /// new owner. A batch with a key there is retried until the map changes, and every attempt logs
    /// the batch's other keys again, so the attempts must be few however long that takes (#7018).
    /// </summary>
    [Test]
    public async Task A_batch_that_waits_for_a_frozen_shard_does_not_flood_the_log([Values] bool atomic, [Values] bool overtaken)
    {
        var treeId = $"cons-frozen-{Guid.NewGuid():N}";
        var registry = _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync(treeId, new TreeRegistryEntry { MaxLeafKeys = 128, ShardCount = FourShardClusterFixture.TestShardCount });
        var tree = _cluster.Client.GetGrain<ILattice>(treeId);
        await PopulateAsync(tree, "filler", 40);
        var map = await GetMapAsync(treeId);
        var keys = Enumerable.Range(0, 4).Select(s => Enumerable.Range(0, 1000).Select(i => $"tx-{i:D4}").First(k => map.Resolve(k) == s)).ToArray();
        var slots = Enumerable.Range(0, map.Slots.Length).Where(s => map.Slots[s] == FoldDonor).ToArray();
        var donor = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/{FoldDonor}");
        using var system = LatticeAccessGateContext.EnterSystemOrigin();

        async Task<long> RecordsAsync()
        {
            long sum = 0;
            for (var p = 0; p < 16; p++)
                sum += await _cluster.GrainFactory.GetGrain<IWalShardGrain>($"{treeId}/{p}").GetNextSequenceAsync(CancellationToken.None);
            return sum;
        }

        await donor.BeginSplitAsync(FoldSurvivor, slots, map.Slots.Length);
        var before = await RecordsAsync();
        var batch = keys.Select(k => new KeyValuePair<string, byte[]>(k, Encoding.UTF8.GetBytes("new"))).ToList();
        var clock = new Stopwatch();
        Task write;
        async Task FreezeAsync() => await donor.SealMovedSlotsAndEnterRejectAsync(slots, map.Slots.Length);
        Task Start()
        {
            clock.Start();
            return atomic ? tree.SetManyAtomicAsync(batch) : tree.SetManyAsync(batch);
        }

        if (overtaken)
        {
            write = Start();
            await FreezeAsync();
        }
        else
        {
            await FreezeAsync();
            write = Start();
        }

        await Task.WhenAny(write, Task.Delay(TimeSpan.FromSeconds(3)));
        if (!overtaken) Assert.That(write.IsCompleted, Is.False, "the frozen shard has to hold the batch");
        var records = await RecordsAsync() - before;
        // Two attempts without a pause, seven while the pause grows to a second, then one a second. Each
        // logs at most a record per key, and a terminal per shard if the batch ended before the freeze.
        var attempts = 9 + (int)Math.Ceiling(clock.Elapsed.TotalSeconds);
        Assert.That(records, Is.LessThanOrEqualTo((attempts * keys.Length) + 8));

        Assert.That(await registry.ReassignSlotsAsync(treeId, slots, FoldSurvivor, map, treeId), Is.Not.Null);
        await write.WaitAsync(TimeSpan.FromSeconds(60));
        await AssertAllReadableAsync(tree, batch.ToDictionary(e => e.Key, e => e.Value), "after the map changed");
    }
}
