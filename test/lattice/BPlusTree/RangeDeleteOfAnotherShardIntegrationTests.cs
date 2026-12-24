using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A range delete is stamped above the clock of every leaf in its range. A leaf that had nothing to
/// delete does not take that stamp over, so its next write can lie below it: where the silos' clocks
/// differ, or, as here, where a leaf of another shard is ahead. The write is acknowledged after the
/// delete has ended, and must stay when its leaf reads the other shard's record (issue #7052).
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class RangeDeleteOfAnotherShardIntegrationTests
{
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [Test]
    public async Task A_write_acknowledged_after_a_range_delete_stays([Values("one", "many", "atomic")] string write, [Values] bool leafOpensAgain)
    {
        var id = $"two-shards-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(id, new TreeRegistryEntry { ShardCount = 2 });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        var map = (await tree.GetRoutingAsync()).Map;
        var keys = Enumerable.Range(0, 200).Select(static i => $"k-{i:D3}").ToArray();
        var other = keys.First(key => map.Resolve(key) == 0);
        var mine = keys.Where(key => map.Resolve(key) == 1).Take(12).ToArray();
        var shards = Enumerable.Range(0, 2).Select(shard => _cluster.Client.GetGrain<IShardRootGrain>($"{id}/{shard}")).ToArray();
        await shards[0].MergeManyAsync(new() { [other] = LwwValue<byte[]>.Create("ahead"u8.ToArray(), new() { WallClockTicks = DateTime.UtcNow.AddMinutes(1).Ticks }) });
        await tree.SetAsync(mine[0], "before"u8.ToArray());
        await tree.DeleteAsync(mine[0]);

        Assert.That(await tree.DeleteRangeAsync("k-", "k-999"), Is.EqualTo(1), "precondition: only the other shard has something to delete");
        KeyValuePair<string, byte[]>[] values = [.. mine.Select(static key => KeyValuePair.Create(key, "after"u8.ToArray()))];
        switch (write)
        {
            case "one":
                foreach (var (key, value) in values)
                    await tree.SetAsync(key, value);
                break;
            case "many":
                await tree.SetManyAsync([.. values]);
                break;
            default:
                await tree.SetManyAtomicAsync([.. values]);
                break;
        }

        var leaf = _cluster.Client.GetGrain<IBPlusLeafGrain>((await shards[1].GetLeftmostLeafIdAsync())!.Value);
        if (leafOpensAgain)
        {
            await leaf.ForceDeactivateAsync();
            await Task.Delay(500);
        }

        await leaf.DriveStarvedCheckpointAsync();

        var lost = new List<string>();
        foreach (var key in mine)
        {
            if (await tree.GetAsync(key) is not { } value || Encoding.UTF8.GetString(value) != "after")
                lost.Add(key);
        }

        Assert.That(lost, Is.Empty);
        Assert.That(await tree.GetAsync(other), Is.Null, "the delete itself stands");
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
        }
    }
}
