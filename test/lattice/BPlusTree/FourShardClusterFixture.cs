using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.TestingHost;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <param name="coverageLagTimer">
/// When <see langword="false"/>, disables the leaf coverage-lag timer
/// (<c>LeafSnapshotMaxCoverageLagSeconds = 0</c>). That timer flushes leaf checkpoints in the
/// background, which changes a leaf's projection hash and checkpoint offset between two
/// otherwise-adjacent reads; fixtures whose oracle compares two non-atomic reads opt out (#6226).
/// </param>
public sealed class FourShardClusterFixture(bool coverageLagTimer = true)
{
    public const string TreeName = "four-shard-tree";
    public const int TestShardCount = 4;
    public const int SmallMaxLeafKeys = 4;

    public TestCluster Cluster { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        var builder = new TestClusterBuilder();
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        if (!coverageLagTimer)
        {
            builder.AddSiloBuilderConfigurator<NoCoverageLagSiloConfigurator>();
        }
        Cluster = builder.Build();
        await Cluster.DeployAsync();
        await Cluster.WaitForAppendFenceGateAsync();
        await SharedInMemoryWal.AssertAllSilosShareOneWalAsync(Cluster);

        var registry = Cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync(TreeName, new TreeRegistryEntry
        {
            MaxLeafKeys = SmallMaxLeafKeys,
            ShardCount = TestShardCount,
        });
    }

    public async Task DisposeAsync()
    {
        await Cluster.StopAllSilosAsync();
        await Cluster.DisposeAsync();
    }

    /// <summary>
    /// Pre-registers <paramref name="treeId"/> in the tree registry with the fixture's
    /// pinned structural layout (<see cref="TestShardCount"/> shards, <see cref="SmallMaxLeafKeys"/>
    /// keys per leaf) and returns a grain reference to it. Tests that need a fresh per-test
    /// tree ID must call this instead of <c>GetGrain&lt;ILattice&gt;(...)</c> directly, otherwise
    /// the tree lazy-seeds from <see cref="LatticeConstants"/> defaults (64 shards / 128 keys
    /// per leaf) and a subsequent <c>ReshardAsync</c> to a smaller value starts a slow shrink
    /// across 64 shards instead of the grow the test meant.
    /// </summary>
    public async Task<ILattice> CreateTreeAsync(string treeId)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        var registry = Cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync(treeId, new TreeRegistryEntry
        {
            MaxLeafKeys = SmallMaxLeafKeys,
            ShardCount = TestShardCount,
        });
        RegisterDefaultOrMapShapes(treeId);
        return Cluster.Client.GetGrain<ILattice>(treeId);
    }

    /// <summary>
    /// Registers the OR-Map <c>(string, OrSet)</c> shape on every silo's
    /// <see cref="CrdtShapeRegistry"/> for the supplied tree id. The
    /// CRDT-accessor integration tests use this shape exclusively, and
    /// the producer-side delta-apply seam requires the descriptor to be
    /// resolvable at write time. Other OR-Map shapes can be registered
    /// per-test via <see cref="RegisterOrMapShape{TKey, TValue}(string)"/>.
    /// </summary>
    private void RegisterDefaultOrMapShapes(string treeId)
        => RegisterOrMapShape<string, OrSet>(treeId);

    /// <summary>
    /// Registers a per-test OR-Map shape on every silo's
    /// <see cref="CrdtShapeRegistry"/>. Mirrors the host-side
    /// <c>AddOrMapShape&lt;TKey, TValue&gt;</c> but runs after silo
    /// startup so tests can pick fresh tree ids per test method.
    /// </summary>
    public void RegisterOrMapShape<TKey, TValue>(string treeId)
        where TKey : notnull
        where TValue : ICrdt<TValue>, new()
    {
        foreach (var silo in Cluster.Silos.OfType<InProcessSiloHandle>())
        {
            var registry = silo.SiloHost.Services.GetRequiredService<CrdtShapeRegistry>();
            registry.Register(treeId, CrdtShape.ForOrMap<TKey, TValue>());
        }
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            // Pin DigestCoalescingWindowMs = 0 at the silo level.
            //
            // This fixture serves a large body of pre-coalescing-era
            // integration tests that issue synchronous
            // read-after-write digest oracles (e.g.
            // GetLeafProjectionDigestAsync immediately after SetAsync).
            // With the library default of 5 ms the parent's chained
            // digest is read before the leaf's one-shot publish timer
            // fires, causing those oracles to observe a pre-mutation
            // aggregate. Tests that genuinely need to exercise the
            // coalescing shape (publish-deferred-then-fires invariants)
            // use the dedicated CoalescingClusterFixture instead.
            //
            // ConfigureLattice (no tree name) uses ConfigureAll which
            // applies to every named options instance the resolver
            // pulls from IOptionsMonitor; this is the correct seam to
            // override the silo's default before any per-tree register.
            siloBuilder.ConfigureLattice(o => o.DigestCoalescingWindowMs = 0);
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.Services.AddSingleton<IIncomingGrainCallFilter, HasWaitedForBatches>();
        }
    }

    private sealed class NoCoverageLagSiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
            => siloBuilder.ConfigureLattice(o => o.LeafSnapshotMaxCoverageLagSeconds = 0);
    }
}
