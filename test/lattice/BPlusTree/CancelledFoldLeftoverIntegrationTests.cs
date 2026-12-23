using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A shard fold that is cancelled leaves the rows it has already copied on the receiving shard.
/// The tree must read as if the fold had never started.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class CancelledFoldLeftoverIntegrationTests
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
    public async Task A_key_deleted_after_a_fold_was_cancelled_stays_deleted([Values] bool cancelled, [Values] bool range)
    {
        var id = $"cancelled-fold-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 2, MaxLeafKeys = 4 });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        var keys = Enumerable.Range(0, 160).Select(i => $"k-{i:D3}").ToArray();
        foreach (var key in keys)
        {
            await tree.SetAsync(key, "v0"u8.ToArray());
        }

        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        var donated = keys.Where(key => map.Resolve(key) == 1).ToArray();
        var (deleted, updated) = (donated[0], donated[1]);
        if (cancelled)
        {
            var fold = _cluster.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/1");
            await fold.StartAsync(0);
            await tree.SetAsync(deleted, "v1"u8.ToArray());
            await tree.SetAsync(updated, "v1"u8.ToArray());
            Assert.That(await fold.CancelAsync(), Is.True, "precondition: the fold can still be cancelled");
            for (var pass = 0; pass < 50 && !await fold.IsIdleAsync(); pass++)
            {
                await fold.RunConsolidationPassAsync();
            }

            Assert.That((await fold.GetProgressAsync()).Cancelled, Is.True, "precondition: the fold was cancelled");
        }

        await (range ? (Task)tree.DeleteRangeAsync(deleted, deleted + "\0") : tree.DeleteAsync(deleted));
        await tree.SetAsync(updated, "v2"u8.ToArray());

        var scanned = new Dictionary<string, string>();
        await foreach (var entry in tree.ScanEntriesAsync())
        {
            scanned[entry.Key] = Encoding.UTF8.GetString(entry.Value);
        }

        var backwards = new List<string>();
        await foreach (var key in tree.ScanKeysAsync(reverse: true))
        {
            backwards.Add(key);
        }

        var count = await tree.CountAsync();
        var many = await tree.GetManyAsync([deleted, updated]);
        TestContext.Out.WriteLine(
            $"cancelled {cancelled}, range {range}: get {(await tree.GetAsync(deleted) is null ? "absent" : "PRESENT")}, many {(many.ContainsKey(deleted) ? "PRESENT" : "absent")}, "
            + $"scan {(scanned.TryGetValue(deleted, out var value) ? "PRESENT " + value : "absent")}, reverse {(backwards.Contains(deleted) ? "PRESENT" : "absent")}, "
            + $"count {count} of {keys.Length - 1}; updated {scanned.GetValueOrDefault(updated)}");
        Assert.Multiple(() =>
        {
            Assert.That(scanned.Keys, Does.Not.Contain(deleted), "a scan");
            Assert.That(backwards, Does.Not.Contain(deleted), "a reverse scan");
            Assert.That(count, Is.EqualTo(keys.Length - 1), "a count");
            Assert.That(scanned.GetValueOrDefault(updated), Is.EqualTo("v2"), "an updated key");
        });
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(options => options.ConsolidationDrainLeavesPerPass = 1);
            siloBuilder.UseInMemoryReminderService();
        }
    }
}