using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Configuration;
using Orleans.Hosting;
using Orleans.Lattice;
using Orleans.TestingHost;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree;

public sealed class ClusterFixture
{
    public TestCluster Cluster { get; private set; } = null!;

    /// <summary>
    /// Runs the cluster's leaves in eager-claim mode (#5833): the pre-arm class held
    /// closed, as while a silo without it is in the cluster. For fixtures that assert the
    /// eager path; each keeps a pre-arm counterpart.
    /// </summary>
    public bool EagerAppendFenceClaims { get; init; }

    /// <summary>
    /// Runs the cluster with <see cref="LatticeOptions.RangeDeleteWindowIdleTimeout"/> at zero
    /// (#6941), so every range delete writes markers of its own on every shard, as v10.6.0 does.
    /// </summary>
    public bool NoRangeDeleteWindow { get; init; }

    public async Task InitializeAsync()
    {
        var builder = new TestClusterBuilder();
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        if (EagerAppendFenceClaims)
        {
            builder.AddSiloBuilderConfigurator<EagerAppendFenceSiloConfigurator>();
        }

        if (NoRangeDeleteWindow)
        {
            builder.AddSiloBuilderConfigurator<NoRangeDeleteWindowSiloConfigurator>();
        }

        builder.AddClientBuilderConfigurator<ClientConfigurator>();
        Cluster = builder.Build();
        await Cluster.DeployAsync();
        await SharedInMemoryWal.AssertAllSilosShareOneWalAsync(Cluster);
    }

    public async Task DisposeAsync()
    {
        await Cluster.StopAllSilosAsync();
        await Cluster.DisposeAsync();
    }

    /// <summary>
    /// Response timeout for both the client and the silos in the test cluster.
    /// The default is 30s, but a contended <c>ILatticeLockGrain.AcquireAsync</c>
    /// parks server-side for up to its <c>MaxWait</c> (the lease-reclaim test
    /// waits up to 2 min for a starved in-activation timer), and under a saturated
    /// CI run that timer can be scheduled late. A short ceiling therefore surfaces
    /// a legitimate long wait - or a starved-but-correct grant - as a false
    /// response timeout. Keeping this ceiling strictly above the largest test
    /// <c>MaxWait</c> removes that race without weakening any assertion (no test
    /// asserts on the ceiling).
    /// </summary>
    private static readonly TimeSpan ClusterResponseTimeout = TimeSpan.FromMinutes(3);

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.Services.Configure<SiloMessagingOptions>(o =>
            {
                o.ResponseTimeout = ClusterResponseTimeout;
                o.SystemResponseTimeout = ClusterResponseTimeout;
            });
        }
    }

    private sealed class NoRangeDeleteWindowSiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder) =>
            siloBuilder.ConfigureLattice(o => o.RangeDeleteWindowIdleTimeout = TimeSpan.Zero);
    }

    private sealed class ClientConfigurator : IClientBuilderConfigurator
    {
        public void Configure(IConfiguration configuration, IClientBuilder clientBuilder)
        {
            clientBuilder.Services.Configure<ClientMessagingOptions>(
                o => o.ResponseTimeout = ClusterResponseTimeout);
        }
    }
}
