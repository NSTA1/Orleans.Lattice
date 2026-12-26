using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>A compaction pass visits the leaves that deletes have marked. It has to come to every deleted row in the end.</summary>
[TestFixture]
[Category("Integration")]
public sealed class CompactionVisitsIntegrationTests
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

    /// <summary>From now on a pass over the tree takes a row for old enough once it was deleted this long ago.</summary>
    private void SetGracePeriod(string id, TimeSpan grace) =>
        _cluster.Silos.OfType<InProcessSiloHandle>().Single().SiloHost.Services
            .GetRequiredService<IOptionsMonitor<LatticeOptions>>().Get(id).TombstoneGracePeriod = grace;

    private async Task<(ILattice Tree, IShardRootGrain Shard, ITombstoneCompactionGrain Clean)> TreeWithSeveralLeavesAsync(string id)
    {
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 4 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(id);
        for (var i = 10; i < 30; i++)
            await tree.SetAsync($"k-{i}", [1]);
        return (tree, _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{id}/0"), _cluster.GrainFactory.GetGrain<ITombstoneCompactionGrain>(id));
    }

    private static async Task<LwwEntry?> RowAsync(IShardRootGrain shard, string key) =>
        (await shard.GetRawEntriesIncludingTombstonesAsync([key]))[0];

    /// <summary>
    /// A pass comes round once in a grace period, so it usually meets a deleted row while it is still too young. The leaf
    /// is visited again then, also when by that time only another leaf of the shard has seen deletes (issue #7144).
    /// </summary>
    [Test]
    public async Task A_deleted_row_is_removed_although_other_leaves_see_deletes_too(
        [Values("single", "range", "one tree", "several trees")] string how, [Values] bool passWhileYoung)
    {
        var id = $"batch-deletes-{Guid.NewGuid():N}";
        var (tree, shard, clean) = await TreeWithSeveralLeavesAsync(id);
        SetGracePeriod(id, TimeSpan.FromHours(1));
        await clean.RunCompactionPassAsync();

        await (how switch
        {
            "single" => tree.DeleteAsync("k-10"),
            "range" => tree.DeleteRangeAsync("k-10", "k-11"),
            "one tree" => tree.SetManyAtomicAsync([], ["k-10"], $"op-{id}"),
            _ => (Task)_cluster.GrainFactory.BeginAtomicWrite($"op-{id}").ForTree(id).Delete("k-10").CommitAsync(),
        });
        if (passWhileYoung)
            await clean.RunCompactionPassAsync();
        Assert.That((await RowAsync(shard, "k-10"))?.IsTombstone, Is.True, "precondition: it is deleted, and too young to go");
        await tree.DeleteAsync("k-29");
        SetGracePeriod(id, TimeSpan.Zero);
        await clean.RunCompactionPassAsync();

        Assert.That((await RowAsync(shard, "k-10"), await RowAsync(shard, "k-29")), Is.EqualTo(((LwwEntry?)null, (LwwEntry?)null)));
        Assert.That((await shard.GetDirtyLeavesSinceLastCompactionAsync()).DirtyLeaves, Is.Empty, "a mark goes with the last deleted row");
    }

    /// <summary>Neither marks its leaf, so they go when the shard is walked in full.</summary>
    [Test]
    public async Task Expired_rows_and_deletes_of_another_region_are_removed_within_eight_passes()
    {
        var id = $"unmarked-{Guid.NewGuid():N}";
        var (tree, shard, clean) = await TreeWithSeveralLeavesAsync(id);
        await tree.SetAsync("k-10", [2], TimeSpan.FromMilliseconds(100));
        await _cluster.GrainFactory.GetGrain<IReplicationApplyGrain>(id)
            .ApplyDeleteAsync("k-15", new() { WallClockTicks = DateTimeOffset.UtcNow.UtcTicks }, "peer", sourceVectorClock: null);
        Assert.That((await RowAsync(shard, "k-15"))?.IsTombstone, Is.True, "precondition: it is deleted");
        await TestPoll.UntilAsync(async () => await tree.GetAsync("k-10") is null, "the key to expire");
        SetGracePeriod(id, TimeSpan.Zero);

        var passes = 0;
        while (await RowAsync(shard, "k-10") is not null || await RowAsync(shard, "k-15") is not null)
        {
            Assert.That(++passes, Is.LessThanOrEqualTo(8));
            await tree.DeleteAsync($"k-{20 + passes}");
            await clean.RunCompactionPassAsync();
        }

        Assert.That(passes, Is.GreaterThan(1), "precondition: a pass that only visits marked leaves does not find them");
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
