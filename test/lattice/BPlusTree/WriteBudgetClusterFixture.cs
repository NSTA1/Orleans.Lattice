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

            // Without the durable cursor reporter a newborn leaf seeds no birth pin.
            siloBuilder.AddWalCursorRegistry();
            siloBuilder.UseInMemoryReminderService();
            WriteRecordingGrainStorage.Decorate(siloBuilder.Services, LatticeOptions.StorageProviderName, _log);
        }
    }
}