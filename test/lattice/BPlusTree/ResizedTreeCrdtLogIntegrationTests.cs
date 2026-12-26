using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.BPlusTree.PublicApiContract;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// #7034: after an online resize a tree lives in a copy with its own physical name, and its leaves
/// open from that copy's log. A direct CRDT change was logged under the logical name instead, so the
/// next opening of the leaf lost it, and the leaf took the offset in the other log for one in its own.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class ResizedTreeCrdtLogIntegrationTests
{
    private static readonly InMemoryWalStorageProvider SharedWal = new();

    [OneTimeSetUp]
    public void OneTimeSetUp() => ProcessScopeMemoryGrainStorage.Reset();

    [OneTimeTearDown]
    public void OneTimeTearDown() => ProcessScopeMemoryGrainStorage.Reset();

    [TearDown]
    public void TearDown() => StoppableStorage.Stopped = false;

    [TestCase("one")]
    [TestCase("batch")]
    [TestCase("set")]
    public async Task A_crdt_change_after_a_resize_survives_the_next_opening_of_its_leaf(string kind)
    {
        await using var cluster = await DeployAsync<SiloConfigurator>();
        var (id, tree) = await CreateAsync(cluster);
        await ChangeAsync(0);
        await ResizeAsync(cluster, id);

        for (var i = 1; i <= 5; i++) await ChangeAsync(i);
        Assert.That(await ReadAsync(), Is.EqualTo(6), "precondition: every change is applied");
        await ReopenAsync(cluster, id);

        Assert.That(await ReadAsync(), Is.EqualTo(6), "acknowledged changes were lost when the leaf opened again");
        await cluster.StopAllSilosAsync();

        Task ChangeAsync(int i) => kind switch
        {
            "one" => tree.GCounter("key").IncrementAsync("replica"),
            "batch" => tree.ApplyCrdtDeltaManyAsync([KeyValuePair.Create("key", CounterDelta($"replica-{i}"))], LatticeMergeMode.GCounter),
            _ => tree.OrSet("key").AddAsync(Encoding.UTF8.GetBytes($"element-{i}"), "replica"),
        };

        async Task<long> ReadAsync()
        {
            if (kind != "set") return await tree.GCounter("key").ValueAsync();
            var found = 0;
            for (var i = 0; i <= 5; i++) if (await tree.OrSet("key").ContainsAsync(Encoding.UTF8.GetBytes($"element-{i}"))) found++;
            return found;
        }
    }

    [Test]
    public async Task Ordinary_values_written_after_a_counter_of_a_resized_tree_survive_a_crash()
    {
        // Before the fix the counter's offset, high because the old log is long, became the leaf's
        // checkpoint. Ordinary values that then landed below it in the leaf's own log were skipped.
        await using var cluster = await DeployAsync<FastTickSiloConfigurator>();
        var (id, tree) = await CreateAsync(cluster);
        for (var i = 0; i < 300; i++) await tree.GCounter("key").IncrementAsync("replica");
        await ResizeAsync(cluster, id);
        await ReopenAsync(cluster, id);
        await tree.GCounter("key").IncrementAsync("replica");
        await Task.Delay(TimeSpan.FromSeconds(6));

        var keys = Enumerable.Range(0, 40).Select(i => $"plain-{i}").ToArray();
        foreach (var key in keys) await tree.SetAsync(key, "v"u8.ToArray());
        // A crash stores nothing more: the leaf goes away while storage refuses its writes.
        StoppableStorage.Stopped = true;
        await ReopenAsync(cluster, id);
        StoppableStorage.Stopped = false;

        var lost = new List<string>();
        foreach (var key in keys) if (await tree.GetAsync(key) is null) lost.Add(key);
        var counter = await tree.GCounter("key").ValueAsync();
        TestContext.Out.WriteLine($"ordinary values lost: {lost.Count} of {keys.Length}; counter {counter} of 301");
        await cluster.StopAllSilosAsync();
        Assert.Multiple(() =>
        {
            Assert.That(lost, Is.Empty, "acknowledged ordinary values were lost");
            Assert.That(counter, Is.EqualTo(301));
        });
    }

    private static async Task<TestCluster> DeployAsync<TConfigurator>() where TConfigurator : ISiloConfigurator, new()
    {
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<TConfigurator>();
        var cluster = builder.Build();
        await cluster.DeployAsync();
        return cluster;
    }

    private static async Task<(string Id, ILattice Tree)> CreateAsync(TestCluster cluster)
    {
        var id = $"resized-crdt-{Guid.NewGuid():N}";
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1 });
        return (id, cluster.Client.GetGrain<ILattice>(id));
    }

    private static async Task ResizeAsync(TestCluster cluster, string id)
    {
        var resize = cluster.Client.GetGrain<ITreeResizeGrain>(id);
        await resize.ResizeAsync(64, 64);
        for (var pass = 0; pass < 100 && !await resize.IsIdleAsync(); pass++) await resize.RunResizePassAsync();
        Assert.That(await PhysicalAsync(cluster, id), Is.Not.EqualTo(id), "precondition: the tree lives in the resize's copy");
    }

    private static Task<string> PhysicalAsync(TestCluster cluster, string id) =>
        cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).ResolveAsync(id);

    private static async Task ReopenAsync(TestCluster cluster, string id)
    {
        var leaf = await cluster.Client.GetGrain<IShardRootGrain>($"{await PhysicalAsync(cluster, id)}/0").GetLeftmostLeafIdAsync();
        await cluster.Client.GetGrain<IBPlusLeafGrain>(leaf!.Value).ForceDeactivateAsync();
        await Task.Delay(500);
    }

    private static byte[] CounterDelta(string replica) =>
        JsonLatticeSerializer<GCounterDelta>.Default.Serialize(
            new GCounterDelta { Increments = new Dictionary<string, long>(StringComparer.Ordinal) { [replica] = 1 } });

    private class SiloConfigurator : ISiloConfigurator
    {
        public virtual void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) =>
                silo.Services.AddKeyedSingleton<IGrainStorage>(name, (_, _) => new StoppableStorage(new ProcessScopeMemoryGrainStorage())));
            siloBuilder.AddWalStorage(_ => SharedWal);
            siloBuilder.UseInMemoryReminderService();
        }
    }

    private sealed class FastTickSiloConfigurator : SiloConfigurator
    {
        public override void Configure(ISiloBuilder siloBuilder)
        {
            base.Configure(siloBuilder);
            siloBuilder.ConfigureLattice(options => options.LeafSnapshotMaxCoverageLagSeconds = 1);
        }
    }

    /// <summary>Refuses writes while <see cref="Stopped"/>. Static because the silo runs in this process.</summary>
    private sealed class StoppableStorage(IGrainStorage inner) : IGrainStorage
    {
        public static volatile bool Stopped;

        public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
            inner.ReadStateAsync(stateName, grainId, grainState);

        public Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
            Stopped ? throw new IOException("storage is stopped") : inner.WriteStateAsync(stateName, grainId, grainState);

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
            Stopped ? throw new IOException("storage is stopped") : inner.ClearStateAsync(stateName, grainId, grainState);
    }
}