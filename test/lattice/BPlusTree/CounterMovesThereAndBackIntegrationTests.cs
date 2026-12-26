using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A shard split moves counters, and a shard merge brings them back to the shard that still holds their old rows
/// (issue #7049). What was deleted in between stays deleted, and what was added counts.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class CounterMovesThereAndBackIntegrationTests
{
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(2);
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
    public async Task Counters_deleted_on_the_other_shard_come_back_with_only_what_was_added_since([Values] bool range)
    {
        var id = $"there-and-back-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1 });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        var keys = Enumerable.Range(0, 32).Select(static i => $"k-{i:D3}").ToArray();
        foreach (var key in keys)
            await tree.GCounter(key).IncrementAsync("before", 8);

        await SplitAsync(id);
        var map = await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(id);
        var other = map!.Slots.Max();
        await tree.GetRoutingAsync(forceRefresh: true);
        Assert.That(keys.Count(key => map.Resolve(key) == other), Is.GreaterThan(4), "precondition: some have moved");

        var deleted = keys.Where(static (_, i) => i % 2 == 0).ToHashSet();
        if (range)
        {
            deleted = [.. keys[..16]];
            await tree.DeleteRangeAsync(keys[0], keys[16]);
        }
        else
        {
            foreach (var key in deleted)
                await tree.DeleteAsync(key);
        }

        foreach (var key in keys)
            await tree.GCounter(key).IncrementAsync("after", 5);

        await MergeAsync(id, other, 0);
        await tree.GetRoutingAsync(forceRefresh: true);
        foreach (var key in keys)
            await tree.GCounter(key).IncrementAsync("back", 2);

        var wrong = new List<string>();
        foreach (var key in keys)
        {
            var amount = await tree.GCounter(key).ValueAsync();
            var expected = deleted.Contains(key) ? 7 : 15;
            if (amount != expected)
                wrong.Add($"{key} on {map.Resolve(key)}: {amount}, not {expected}");
        }

        Assert.That(wrong, Is.Empty);
    }

    private async Task SplitAsync(string id)
    {
        var split = _cluster.Client.GetGrain<ITreeShardSplitGrain>($"{id}/0");
        await split.SplitAsync(0);
        await split.RunSplitPassAsync();
        Assert.That(await split.IsIdleAsync(), Is.True, "the split completed");
    }

    private async Task MergeAsync(string id, int donor, int survivor)
    {
        var merge = _cluster.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/{donor}");
        await merge.StartAsync(survivor);
        for (var pass = 0; pass < 50 && !await merge.IsIdleAsync(); pass++)
            await merge.RunConsolidationPassAsync();
        Assert.That(await merge.IsIdleAsync(), Is.True, "the merge completed");
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder) =>
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name)).UseInMemoryReminderService();
    }
}
