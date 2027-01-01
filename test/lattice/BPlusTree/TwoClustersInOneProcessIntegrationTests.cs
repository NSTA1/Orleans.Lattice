using System.Text;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Two clusters that run in one process, as two regions in one program do, have trees of the same name, and a shard's
/// first leaf then has the same grain id in both. What a leaf tells the grains beside it must reach its own cluster
/// only: otherwise the cluster whose leaf opened first goes on answering from an old picture.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class TwoClustersInOneProcessIntegrationTests
{
    private TestCluster _first = null!;
    private TestCluster _second = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        _first = await DeployAsync();
        _second = await DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        foreach (var cluster in new[] { _first, _second })
        {
            await cluster.StopAllSilosAsync();
            await cluster.DisposeAsync();
        }
    }

    [Test]
    public async Task A_read_has_the_write_before_it_while_the_other_cluster_has_the_same_leaf_open()
    {
        var name = $"both-{Guid.NewGuid():N}";
        var (first, second) = (await TreeAsync(_first, name), await TreeAsync(_second, name));
        await first.SetAsync("key", Bytes("0"));
        await second.SetAsync("key", Bytes("other"));

        for (var i = 1; i <= 10; i++)
        {
            await first.SetAsync("key", Bytes($"{i}"));
            Assert.That(Text(await first.GetAsync("key")), Is.EqualTo($"{i}"), "a read by key");
            Assert.That(await ScanAsync(first), Is.EqualTo(new[] { $"key={i}" }), "a scan");
        }

        Assert.That(Text(await second.GetAsync("key")), Is.EqualTo("other"));
    }

    [Test]
    public async Task Each_cluster_has_all_keys_of_a_new_tree_in_a_consistent_snapshot([Values] bool inFirst)
    {
        var tree = await TreeAsync(inFirst ? _first : _second, $"snapshot-{Guid.NewGuid():N}");
        for (var i = 0; i < 40; i++)
            await tree.SetAsync($"key-{i:D4}", Bytes($"{i}"));

        var cursor = await tree.OpenSnapshotEntryCursorAsync();
        var found = new List<string>();
        while (true)
        {
            var page = await tree.NextEntriesAsync(cursor, 16);
            found.AddRange(page.Entries.Select(static entry => entry.Key));
            if (!page.HasMore)
                break;
        }

        await tree.CloseCursorAsync(cursor);
        Assert.That(found, Has.Count.EqualTo(40));
    }

    private static async Task<TestCluster> DeployAsync()
    {
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        var cluster = builder.Build();
        await cluster.DeployAsync();
        return cluster;
    }

    private static async Task<ILattice> TreeAsync(TestCluster cluster, string name)
    {
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(name, new TreeRegistryEntry { MaxLeafKeys = 4, ShardCount = 4 });
        return cluster.Client.GetGrain<ILattice>(name);
    }

    private static async Task<List<string>> ScanAsync(ILattice tree)
    {
        var found = new List<string>();
        await foreach (var entry in tree.ScanEntriesAsync())
            found.Add($"{entry.Key}={Text(entry.Value)}");
        return found;
    }

    private static byte[] Bytes(string text) => Encoding.UTF8.GetBytes(text);

    private static string? Text(byte[]? value) => value is null ? null : Encoding.UTF8.GetString(value);

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(options => options.DigestCoalescingWindowMs = 0);
            siloBuilder.UseInMemoryReminderService();
        }
    }
}