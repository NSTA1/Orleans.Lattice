using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.Storage;

/// <summary>
/// Wiring proof for estate load shedding's maintenance consumers (epic #6907,
/// item #6915) on a real <c>AddLattice</c> silo: the consumers resolve the gate
/// and the storage-target resolver from their activation services, so this
/// fixture registers a gate that sheds every target and checks that the grains
/// of a running silo actually reach it - and that the operator's reads of the
/// same trees are never deferred.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class EstateMaintenanceSheddingIntegrationTests
{
    private static readonly ScriptedEstateLoadGate Gate = new() { ShedEverything = true };

    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<SheddingGateConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown() => await _cluster.DisposeAsync();

    [Test]
    public async Task Usage_polls_of_a_running_silo_reach_the_gate_and_operator_reads_are_never_deferred()
    {
        var treeId = $"shed-wiring-{Guid.NewGuid():N}";
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        await tree.SetAsync("k", [1, 2, 3]);
        var admin = _cluster.GrainFactory.GetGrain<ILatticeAdmin>(LatticeConstants.AdminGrainKey);
        var polling = _cluster.GrainFactory.GetGrain<ILatticeAdminPollingGrain>(LatticeConstants.AdminGrainKey);

        var before = Gate.AsksFor(EstateWorkKind.StorageUsagePoll).Count;
        await admin.PollWalUsageAsync();
        var afterWalPoll = Gate.AsksFor(EstateWorkKind.StorageUsagePoll);
        await polling.PollDeepUsageAsync();
        var afterDeepPoll = Gate.AsksFor(EstateWorkKind.StorageUsagePoll);

        var refreshed = await admin.RefreshStorageUsageAsync();
        var usage = await tree.GetStorageUsageAsync();
        var afterOperatorReads = Gate.AsksFor(EstateWorkKind.StorageUsagePoll).Count;

        Assert.Multiple(() =>
        {
            Assert.That(afterWalPoll.Skip(before).Select(a => a.Decision), Has.Some.EqualTo(EstateAdmissionDecision.Defer),
                "the WAL-usage grain of a running silo must reach the gate registered for it");
            Assert.That(afterDeepPoll.Skip(afterWalPoll.Count).SelectMany(a => a.Targets),
                Has.Some.EqualTo(ScriptedEstateLoadGate.GrainStateTarget),
                "the deep poll must ask for its shard fan-out on the silo's grain-state target");
            Assert.That(afterOperatorReads, Is.EqualTo(afterDeepPoll.Count), "operator and ordinary reads never ask the gate");
            Assert.That(refreshed.Trees.Single(t => t.TreeId == treeId).Partial, Is.False);
            Assert.That(usage.Partial, Is.False);
            Assert.That(usage.Stale, Is.False);
        });
    }

    private sealed class SheddingGateConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            // Registered before AddLattice, whose TryAdd then keeps it.
            siloBuilder.Services.AddSingleton<IEstateLoadGate>(Gate);
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            // The test drives every poll itself.
            siloBuilder.ConfigureLattice(o =>
            {
                o.StorageUsagePollInterval = TimeSpan.Zero;
                o.StorageUsageDeepPollInterval = TimeSpan.Zero;
            });
        }
    }
}
