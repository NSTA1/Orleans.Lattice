using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>A clean-up visits the leaves that deletes have marked. Those of an atomic batch have to mark theirs too.</summary>
[TestFixture]
[Category("Integration")]
public sealed class BatchDeletesAreCleanedUpIntegrationTests
{
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    private static readonly TimeSpan Grace = TimeSpan.FromSeconds(3);

    [Test]
    public async Task A_deleted_row_is_removed_although_other_leaves_see_deletes_too(
        [Values("single", "range", "one tree", "several trees")] string how)
    {
        var id = $"batch-deletes-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 4 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(id);
        for (var i = 10; i < 30; i++)
            await tree.SetAsync($"k-{i}", [1]);
        var shard = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{id}/0");
        var clean = _cluster.GrainFactory.GetGrain<ITombstoneCompactionGrain>(id);
        async Task<LwwEntry?> RowAsync(string key) => (await shard.GetRawEntriesIncludingTombstonesAsync([key]))[0];
        await clean.RunCompactionPassAsync();

        await (how switch
        {
            "single" => tree.DeleteAsync("k-10"),
            "range" => tree.DeleteRangeAsync("k-10", "k-11"),
            "one tree" => tree.SetManyAtomicAsync([], ["k-10"], $"op-{id}"),
            _ => (Task)_cluster.GrainFactory.BeginAtomicWrite($"op-{id}").ForTree(id).Delete("k-10").CommitAsync(),
        });
        Assert.That((await RowAsync("k-10"))?.IsTombstone, Is.True, "precondition: it is deleted");
        await Task.Delay(Grace + TimeSpan.FromMilliseconds(200));
        await tree.DeleteAsync("k-29");
        await clean.RunCompactionPassAsync();

        Assert.That(await RowAsync("k-10"), Is.Null);
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(options => options.TombstoneGracePeriod = Grace);
            siloBuilder.UseInMemoryReminderService();
        }
    }
}
