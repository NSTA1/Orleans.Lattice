using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

public sealed partial class LeafRestartBelowInFlightAppendIntegrationTests
{
    /// <summary>What happens to the restarted leaf while the earlier append is still in flight.</summary>
    public enum Meanwhile
    {
        Nothing,
        Drive,
        Division,
        LogTrim,
    }

    /// <summary>
    /// A leaf that opened below the append must leave its own position there. Whatever moves the
    /// position, or the log's start, past it loses the acknowledged records for good: they are
    /// then missing after the append has landed and every leaf has restarted.
    /// </summary>
    [Test]
    public async Task Acknowledged_records_survive_what_a_leaf_does_while_an_earlier_append_is_in_flight(
        [Values] bool firstRecordOfThePartition, [Values] Meanwhile meanwhile)
    {
        var id = $"meanwhile-{firstRecordOfThePartition}-{meanwhile}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 2, MaxLeafKeys = 8 });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        var keys = Enumerable.Range(0, 1000).Select(i => $"k-{i:D4}").ToArray();
        var held = keys.First(key => map.Resolve(key) == 1);
        var own = keys.Where(key => map.Resolve(key) == 0).Take(14).ToArray();
        var original = Encoding.UTF8.GetBytes(Original);
        var expected = new SortedDictionary<string, string> { [own[0]] = Original, [own[1]] = Original };
        await tree.GetAsync(own[0]);
        await tree.GetAsync(held);
        if (!firstRecordOfThePartition)
        {
            await tree.SetAsync(own[^1], original);
            await tree.SetAsync(held, original);
        }

        var reached = HoldingWal.Hold(id, held);
        var pending = tree.SetAsync(held, Encoding.UTF8.GetBytes(Fresh));
        await reached.WaitAsync(Patience);
        await tree.SetAsync(own[0], original).WaitAsync(Patience);
        await tree.SetAsync(own[1], original).WaitAsync(Patience);
        if (!firstRecordOfThePartition)
        {
            await tree.DeleteAsync(own[^1]).WaitAsync(Patience);
            expected[own[^1]] = "absent";
        }

        await RestartLeavesAsync();
        await AssertHoldsAsync("while the earlier append is in flight");

        switch (meanwhile)
        {
            case Meanwhile.Drive:
                await (await LeavesAsync())[0].DriveStarvedCheckpointAsync().WaitAsync(Patience);
                break;
            case Meanwhile.Division:
                foreach (var key in own[2..^1])
                {
                    await tree.SetAsync(key, original).WaitAsync(Patience);
                    expected[key] = Original;
                }

                var deadline = DateTime.UtcNow + Patience;
                while ((await LeavesAsync()).Count == 1 && DateTime.UtcNow < deadline)
                    await Task.Delay(50);
                Assert.That(await LeavesAsync(), Has.Count.GreaterThan(1), "precondition: the leaf divided");
                break;
            case Meanwhile.LogTrim:
                await RestartLeavesAsync();
                await AssertHoldsAsync("after a second restart");
                await ((InProcessSiloHandle)_cluster.Primary!).SiloHost.Services.GetRequiredService<ILatticeWalGc>().RunOnceAsync(id);
                break;
        }

        await AssertHoldsAsync($"after {meanwhile}");
        HoldingWal.Release();
        await pending.WaitAsync(Patience);
        await RestartLeavesAsync();
        await AssertHoldsAsync("once the append has landed and every leaf has restarted");

        async Task<List<IBPlusLeafGrain>> LeavesAsync()
        {
            var leaves = new List<IBPlusLeafGrain>();
            var next = await _cluster.Client.GetGrain<IShardRootGrain>($"{id}/0").GetLeftmostLeafIdAsync();
            while (next is { } leafId)
            {
                leaves.Add(_cluster.Client.GetGrain<IBPlusLeafGrain>(leafId));
                next = await leaves[^1].GetNextSiblingAsync().WaitAsync(Patience);
            }

            return leaves;
        }

        async Task RestartLeavesAsync()
        {
            foreach (var leaf in await LeavesAsync())
                await leaf.ForceDeactivateAsync();
            await Task.Delay(500);
        }

        async Task AssertHoldsAsync(string when) =>
            Assert.That(await ReadAsync(tree, [.. expected.Keys]), Is.EqualTo(expected.Values), when);
    }
}
