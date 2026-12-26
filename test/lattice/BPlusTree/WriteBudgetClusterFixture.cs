using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A two-silo cluster whose Lattice grain storage records every write, for the write budgets of
/// epic #6938. The WAL partition and pin-shard counts are those of the harness in
/// <c>benchmark/split-write-budget</c>.
/// </summary>
public sealed class WriteBudgetClusterFixture
{
    /// <summary>The WAL partitions of every tree.</summary>
    public const int WalPartitions = 8;

    /// <summary>The leaf capacity of every tree.</summary>
    public const int MaxLeafKeys = 8;

    // Static because TestCluster builds the silo configurator itself.
    private static WriteRecordingGrainStorage.Log _log = new();

    /// <summary>
    /// A tree whose range-delete window ends at the first reminder tick after its last delete,
    /// so a test can measure a whole burst by ticking the fence itself.
    /// </summary>
    public const string BurstTreeId = "write-budget-delete-burst";

    /// <summary>A tree whose batch writes run their leaf divisions themselves.</summary>
    public const string InlineSplitTreeId = "write-budget-split";

    /// <summary>A tree whose batch writes leave their leaf divisions to the shard root.</summary>
    public const string DeferredSplitTreeId = "write-budget-split-deferred";

    /// <summary>A tree whose leaf timers tick every second, so a test need not wait long for them.</summary>
    public const string NewLeafTreeId = "write-budget-new-leaf";

    /// <summary>The cluster under test.</summary>
    public TestCluster Cluster { get; private set; } = null!;

    /// <summary>The writes both silos made.</summary>
    internal WriteRecordingGrainStorage.Log Log => _log;

    /// <summary>Deploys the cluster.</summary>
    public async Task InitializeAsync()
    {
        _log = new();
        var builder = new TestClusterBuilder(2);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        Cluster = builder.Build();
        await Cluster.DeployAsync();
        await SharedInMemoryWal.AssertAllSilosShareOneWalAsync(Cluster);
    }

    /// <summary>Tears the cluster down.</summary>
    public async Task DisposeAsync()
    {
        await Cluster.StopAllSilosAsync();
        await Cluster.DisposeAsync();
    }

    /// <summary>Registers a tree with <paramref name="shardCount"/> shards and returns it.</summary>
    public async Task<ILattice> CreateTreeAsync(string treeId, int shardCount)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        var registry = Cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync(treeId, new TreeRegistryEntry { MaxLeafKeys = MaxLeafKeys, ShardCount = shardCount });
        return Cluster.Client.GetGrain<ILattice>(treeId);
    }

    /// <summary>
    /// A leaf's timer first ticks at a random moment of its period, and that tick can store a
    /// snapshot and more. With the default period of 10 s, about three splits in four had such
    /// writes of some leaf in their measurement; now the period is the coverage lag of 300 s.
    /// </summary>
    private static void KeepLeafTimersOut(LatticeOptions options) => options.LeafCheckpointStallCheckIntervalSeconds = 0;

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(o =>
            {
                o.WalPartitions = WalPartitions;
                o.WalMaterialiserPinShards = 8;
            });

            siloBuilder.ConfigureLattice(BurstTreeId, o => o.RangeDeleteWindowIdleTimeout = TimeSpan.FromTicks(1));

            siloBuilder.ConfigureLattice(InlineSplitTreeId, KeepLeafTimersOut);
            siloBuilder.ConfigureLattice(DeferredSplitTreeId, o =>
            {
                o.AsyncBatchLeafSplitCompletion = true;
                KeepLeafTimersOut(o);
            });

            siloBuilder.ConfigureLattice(NewLeafTreeId, o => o.LeafCheckpointStallCheckIntervalSeconds = 1);

            // Without the durable cursor reporter a newborn leaf seeds no birth pin.
            siloBuilder.AddWalCursorRegistry();
            siloBuilder.UseInMemoryReminderService();
            WriteRecordingGrainStorage.Decorate(siloBuilder.Services, LatticeOptions.StorageProviderName, _log);
        }
    }
}