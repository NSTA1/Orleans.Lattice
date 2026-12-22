using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A range delete's later pass over a shard a split has just created (#6962) is fenced there
/// before it walks: by the open range-delete window's token, although the window was opened
/// before the shard existed (#6941), and by a marker of its own when the window is off.
/// </summary>
/// <param name="window">Whether range deletes share a window.</param>
[TestFixture(true)]
[TestFixture(false)]
[Category("Integration")]
public sealed class RangeDeleteStaleMapWindowIntegrationTests(bool window)
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);

    private TestCluster _cluster = null!;

    private IGrainStorage Storage =>
        ((InProcessSiloHandle)_cluster.Primary!).SiloHost.Services.GetRequiredKeyedService<IGrainStorage>(LatticeOptions.StorageProviderName);

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        if (!window)
        {
            builder.AddSiloBuilderConfigurator<NoWindowConfigurator>();
        }

        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [TearDown]
    public void TearDown() => RangeDeleteWalkHook.Disarm();

    [Test]
    public async Task A_later_pass_is_fenced_on_a_shard_new_to_the_window_before_it_walks_it()
    {
        var id = $"stale-map-window-{window}";
        var registry = _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1 });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        var keys = Enumerable.Range(0, 32).Select(i => $"k-{i:D2}").ToArray();
        foreach (var key in keys)
        {
            await tree.SetAsync(key, Encoding.UTF8.GetBytes("v"));
        }

        await tree.DeleteRangeAsync("a", "b");
        var opened = (await _cluster.ReadRangeDeleteFenceAsync(Storage, id)).Window?.IntentId;
        Assert.That(opened, window ? Is.Not.Null : Is.Null, "precondition: a window is open only when it is on");

        var target = -1;
        List<HandOffMarkerRange>? fencedBy = null;
        RangeDeleteWalkHook.Arm(
            id,
            async () =>
            {
                var split = _cluster.Client.GetGrain<ITreeShardSplitGrain>($"{id}/0");
                await split.SplitAsync(0).WaitAsync(Limit);
                await split.RunSplitPassAsync().WaitAsync(Limit);
                target = (await registry.GetShardMapAsync(id))!.GetPhysicalShardIndices().Single(shard => shard != 0);
            },
            async shard =>
            {
                if (shard == target)
                {
                    var marker = (await HandOffMarkerRows.ReadShardAsync(Storage, id, shard)).State;
                    fencedBy = [.. marker!.Open.Values.Where(open => open.Token.StartsWith("rd:", StringComparison.Ordinal))];
                }
            });

        await tree.DeleteRangeAsync("k-00", "k-99").WaitAsync(Limit);

        Assert.That(fencedBy, Is.Not.Null, "the later pass walked the new shard");
        var open = fencedBy!.Single();
        if (window)
        {
            var fence = await _cluster.ReadRangeDeleteFenceAsync(Storage, id);
            Assert.That(open.Token, Is.EqualTo(TreeRangeDeleteFenceGrain.MarkerToken(opened!.Value)), "the window's one token");
            Assert.That(fence.Intents[opened.Value].Shards, Does.Contain(target), "an older fence closes only the shards recorded here");
        }
        else
        {
            Assert.That((open.LowInclusive, open.HighExclusive), Is.EqualTo(("k-00", "k-99")), "a marker of the pass's own intent");
        }

        foreach (var key in keys)
        {
            Assert.That(await tree.GetAsync(key), Is.Null, key);
        }
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<RangeDeleteWalkHook>();
        }
    }

    private sealed class NoWindowConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder) =>
            siloBuilder.ConfigureLattice(options => options.RangeDeleteWindowIdleTimeout = TimeSpan.Zero);
    }
}
