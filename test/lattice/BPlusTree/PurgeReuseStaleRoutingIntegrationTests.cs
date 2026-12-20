using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A tree re-created after a purge serves every write it acknowledged, whichever
/// router took it (issue #6903). The routing tier is a stateless worker whose
/// activations each cache the routing pair they last resolved, and a purge never
/// reaches them: before the fix, a router still holding the purged tree's map wrote
/// the re-created tree's keys onto the shards that map named, the first write of the
/// reused id lifted their purge tombstones, and every router that resolved the new
/// registration afterwards looked for those keys elsewhere - all 26 point reads missed
/// while <see cref="ILattice.CountAsync"/>, which visits every shard, still counted
/// them. The fixture covers the reuse itself and its interplay with a registration of
/// another shape, an atomic-write saga, a reshard (a topology shift) and a resize (an
/// alias onto a new physical copy).
/// </summary>
/// <remarks>
/// Every test reads back through a routing pair resolved after the re-creation
/// (<see cref="ILattice.GetRoutingAsync(bool, CancellationToken)"/> with a forced
/// refresh), which is what any router that did not take the writes holds. Which
/// activation takes each call is the runtime's choice; in a quiet cluster it is the
/// one that served the tree before its purge, so the writes are routed by the purged
/// tree's map, as the failure needed. The assertions hold either way.
/// </remarks>
[TestFixture]
[Category("Integration")]
public sealed class PurgeReuseStaleRoutingIntegrationTests
{
    private const int PurgedShards = 2;

    private ClusterFixture _fixture = null!;
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        _fixture = new ClusterFixture();
        await _fixture.InitializeAsync();
        _cluster = _fixture.Cluster;
        await _cluster.WaitForRoutedIncarnationGateAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown() => await _fixture.DisposeAsync();

    private ILatticeRegistry Registry => _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);

    private static IEnumerable<string> Keys() => Enumerable.Range('a', 26).Select(c => ((char)c).ToString());

    private static Task RegisterAsync(ILatticeRegistry registry, string name, int shards) =>
        registry.RegisterAsync(name, new TreeRegistryEntry
        {
            MaxLeafKeys = 1024,
            MaxInternalChildren = 16,
            ShardCount = shards,
        });

    private static async Task WriteAsync(ILattice tree, string value)
    {
        foreach (var key in Keys())
        {
            await tree.SetAsync(key, Encoding.UTF8.GetBytes(value));
        }
    }

    /// <summary>
    /// Registers <paramref name="name"/> with <see cref="PurgedShards"/> shards, writes
    /// every key through one router so it caches that map, then deletes and purges the
    /// tree.
    /// </summary>
    private async Task<ILattice> PurgedTreeAsync(string name)
    {
        await RegisterAsync(Registry, name, PurgedShards);
        var tree = _cluster.Client.GetGrain<ILattice>(name);
        await WriteAsync(tree, "purged");
        Assert.That((await Registry.GetEntryAsync(name))?.RecreatedAfterPurge, Is.False,
            "precondition: a tree registered for the first time is no re-creation");

        await tree.DeleteTreeAsync();
        await tree.PurgeTreeAsync();
        var deletion = _cluster.Client.GetGrain<ITreeDeletionGrain>(name);
        await TestPoll.UntilAsync(
            async () => (await deletion.GetDeletionStatusAsync()).PurgeComplete,
            "the purge to complete",
            timeout: TimeSpan.FromSeconds(60));
        return tree;
    }

    /// <summary>
    /// Every key reads <paramref name="value"/> through a routing pair resolved now,
    /// whose map has <paramref name="shards"/> shards.
    /// </summary>
    private static async Task AssertServedByAFreshRouterAsync(ILattice tree, string value, int shards)
    {
        var routing = await tree.GetRoutingAsync(forceRefresh: true);
        var missing = new List<string>();
        foreach (var key in Keys())
        {
            var read = await tree.GetAsync(key);
            if (read is null || Encoding.UTF8.GetString(read) != value)
            {
                missing.Add(key);
            }
        }

        var count = await tree.CountAsync();
        Assert.Multiple(() =>
        {
            Assert.That(routing.Map.GetPhysicalShardIndices(), Has.Count.EqualTo(shards),
                "the re-created tree's map");
            Assert.That(missing, Is.Empty,
                "a router that resolved the re-created tree reads every key acknowledged to it");
            Assert.That(count, Is.EqualTo(26));
        });
    }

    [Test]
    public async Task Writes_taken_by_a_router_holding_the_purged_trees_map_are_served_by_every_router()
    {
        const string Name = "reuse-stale-router";
        var tree = await PurgedTreeAsync(Name);

        await WriteAsync(tree, "recreated");

        var entry = await Registry.GetEntryAsync(Name);
        Assert.Multiple(() =>
        {
            Assert.That(entry?.RecreatedAfterPurge, Is.True, "the write re-created a purged id");
            Assert.That(entry?.ShardCount, Is.EqualTo(LatticeConstants.DefaultShardCount),
                "a write registers the reused id with the defaults, not the purged tree's shape");
        });
        await AssertServedByAFreshRouterAsync(tree, "recreated", LatticeConstants.DefaultShardCount);
    }

    [Test]
    public async Task A_router_that_resolved_the_unregistered_id_is_re_routed_once_it_is_registered_with_another_shape()
    {
        // The router resolves while the id has no row, so it holds the default map;
        // the id is then registered again with a shape neither router holds.
        const string Name = "reuse-guessed-map";
        const int RecreatedShards = 3;
        var tree = await PurgedTreeAsync(Name);
        var guessed = await tree.GetRoutingAsync(forceRefresh: true);
        Assert.That(guessed.Map.GetPhysicalShardIndices(), Has.Count.EqualTo(LatticeConstants.DefaultShardCount),
            "precondition: with no row the router resolves the default map");

        await RegisterAsync(Registry, Name, RecreatedShards);
        await WriteAsync(tree, "recreated");

        Assert.That((await Registry.GetEntryAsync(Name))?.RecreatedAfterPurge, Is.True,
            "an explicit registration of a purged id is a re-creation too");
        await AssertServedByAFreshRouterAsync(tree, "recreated", RecreatedShards);
    }

    [Test]
    public async Task An_atomic_write_to_the_re_created_tree_is_served_by_every_router()
    {
        const string Name = "reuse-atomic";
        var tree = await PurgedTreeAsync(Name);

        await tree.SetManyAtomicAsync(Keys()
            .Select(k => new KeyValuePair<string, byte[]>(k, Encoding.UTF8.GetBytes("atomic")))
            .ToList());

        await AssertServedByAFreshRouterAsync(tree, "atomic", LatticeConstants.DefaultShardCount);
    }

    [Test]
    public async Task A_reshard_of_the_re_created_tree_keeps_every_key_and_routes_writes_to_the_new_shards()
    {
        // Growing the shard count splits the re-created shards onto new ones, whose
        // seeds record the same incarnation; nothing routed under it is refused.
        const string Name = "reuse-reshard";
        const int Grown = 4;
        var tree = await PurgedTreeAsync(Name);
        await RegisterAsync(Registry, Name, PurgedShards);
        await WriteAsync(tree, "recreated");

        await tree.ReshardAsync(Grown);
        await TestPoll.UntilAsync(() => tree.IsReshardCompleteAsync(), "the reshard to complete",
            timeout: TimeSpan.FromSeconds(120));
        await AssertServedByAFreshRouterAsync(tree, "recreated", Grown);

        await WriteAsync(tree, "after-reshard");
        await AssertServedByAFreshRouterAsync(tree, "after-reshard", Grown);
    }

    [Test]
    public async Task A_resize_of_the_re_created_tree_routes_through_its_alias_and_keeps_every_key()
    {
        // A resize moves the logical id onto a new physical copy behind an alias. An
        // aliased pair is never stamped, and the copy's shards never check one.
        const string Name = "reuse-resize";
        var tree = await PurgedTreeAsync(Name);
        await RegisterAsync(Registry, Name, PurgedShards);
        await WriteAsync(tree, "recreated");

        await tree.ResizeAsync(512, 16);
        await TestPoll.UntilAsync(() => tree.IsResizeCompleteAsync(), "the resize to complete",
            timeout: TimeSpan.FromSeconds(120));
        var routing = await tree.GetRoutingAsync(forceRefresh: true);
        Assert.That(routing.PhysicalTreeId, Is.Not.EqualTo(Name), "precondition: the resize aliased the tree");
        await AssertServedByAFreshRouterAsync(tree, "recreated", PurgedShards);

        await WriteAsync(tree, "after-resize");
        await AssertServedByAFreshRouterAsync(tree, "after-resize", PurgedShards);
    }
}
