using System.Text;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Batches that change counters and sets of a tree that declares no kind of value (issue #7094). A change is added to
/// what the key holds when the batch commits, whatever else was written since it was staged.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class StagedChangesOfAnUndeclaredTreeIntegrationTests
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

    [Test]
    public async Task Changes_that_batches_staged_before_others_committed_are_all_there([Values] bool reopened)
    {
        var id = await TreeAsync();
        var tree = Tree(id);
        await tree.GCounter("n").IncrementAsync("before", 8);
        var one = await tree.GCounter("n").StageIncrementAsync("one", 2);
        var two = await tree.GCounter("n").StageIncrementAsync("two", 16);
        var amy = await tree.OrSet("s").StageAddAsync(Bytes("amy"), "one");
        var bob = await tree.OrSet("s").StageAddAsync(Bytes("bob"), "two");
        await tree.GCounter("n").IncrementAsync("meanwhile", 4);

        await CommitAsync(id, one, amy);
        await CommitAsync(id, two, bob);
        if (reopened)
            await Shard(id).ReopenLeavesAsync(_cluster.GrainFactory);

        Assert.That(await tree.GCounter("n").ValueAsync(), Is.EqualTo(30));
        Assert.That((await tree.OrSet("s").GetAsync()).Elements().Select(Encoding.UTF8.GetString), Is.EquivalentTo(new[] { "amy", "bob" }));
    }

    [TestCase(true, 10)]
    [TestCase(false, null)]
    public async Task A_change_from_another_region_that_comes_after_its_batch_has_ended_is_added_to_a_counter_only(bool counter, long? expected)
    {
        var id = await TreeAsync();
        var tree = Tree(id);
        var staged = await tree.GCounter("n").StageIncrementAsync("peer", 2);
        if (counter)
            await tree.GCounter("n").IncrementAsync("before", 8);
        else
            await tree.SetAsync("n", Bytes("plain"));

        var batch = Guid.NewGuid();
        var from = _cluster.GrainFactory.GetGrain<IReplicationApplyGrain>(id);
        var stamp = new HybridLogicalClock { WallClockTicks = DateTimeOffset.UtcNow.AddMinutes(-1).UtcTicks };
        await from.ApplyTxTerminalAsync(batch, committed: true, shardIndex: 0, stamp, "peer", atomicShardCount: 1);
        await from.ApplyPreparedSetAsync(
            "n", staged.Value, stamp, "peer", sourceVectorClock: null, expiresAtTicks: 0, batch, atomicBatchSize: 1, atomicBatchIndex: 0, staged.Delta, staged.Mode);

        if (expected is { } amount)
            Assert.That(await tree.GCounter("n").ValueAsync(), Is.EqualTo(amount));
        else
            Assert.That(await tree.GetAsync("n"), Is.EqualTo(Bytes("plain")), "it is newer than the batch");
    }

    private async Task<string> TreeAsync()
    {
        var id = $"undeclared-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1 });
        return id;
    }

    private async Task CommitAsync(string id, params LatticeStagedCrdtWrite[] staged)
    {
        var outcome = await _cluster.GrainFactory.BeginAtomicWrite($"add-{Guid.NewGuid():N}").ForTree(id).SetMany(staged).CommitAsync();
        Assert.That(outcome, Is.EqualTo(CrossTreeAtomicWriteOutcome.Committed));
    }

    private ILattice Tree(string id) => _cluster.GrainFactory.GetGrain<ILattice>(id);

    private IShardRootGrain Shard(string id) => _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{id}/0");

    private static byte[] Bytes(string text) => Encoding.UTF8.GetBytes(text);

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
        }
    }
}
