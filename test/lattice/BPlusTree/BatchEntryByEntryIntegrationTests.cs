using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// An atomic batch on a silo with a merge observer. The leaf then writes the batch's entries one by one, and each has
/// to keep what the batch says of it (issue #7147).
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class BatchEntryByEntryIntegrationTests
{
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    [Test]
    public async Task A_key_the_batch_deletes_is_gone()
    {
        var tree = _cluster.GrainFactory.GetGrain<ILattice>($"one-by-one-{Guid.NewGuid():N}");
        await tree.SetAsync("deleted", [1]);
        await tree.SetManyAtomicAsync([new("kept", [2])], ["deleted"], Guid.NewGuid().ToString("N"));

        Assert.Multiple(async () =>
        {
            Assert.That(await tree.GetAsync("deleted"), Is.Null);
            Assert.That(await tree.GetAsync("kept"), Is.EqualTo(new byte[] { 2 }));
            Assert.That(await tree.CountAsync(), Is.EqualTo(1));
        });
    }

    [Test]
    public async Task Changes_of_a_counter_that_two_batches_staged_are_both_there([Values] bool declared)
    {
        var id = $"one-by-one-{Guid.NewGuid():N}";
        if (declared)
            Counters[id] = true;
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(id);
        var one = await tree.GCounter("n").StageIncrementAsync("one", 2);
        var two = await tree.GCounter("n").StageIncrementAsync("two", 16);
        foreach (var staged in new[] { one, two })
            await _cluster.GrainFactory.BeginAtomicWrite($"add-{Guid.NewGuid():N}").ForTree(id).Set(staged).CommitAsync();

        Assert.That(await tree.GCounter("n").ValueAsync(), Is.EqualTo(18));
    }

    /// <summary>A peer, a view and a backup tell by the index whether they have the whole batch.</summary>
    [Test]
    public async Task Each_entry_is_logged_with_its_place_in_the_batch()
    {
        var id = $"one-by-one-{Guid.NewGuid():N}";
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(id);
        await tree.SetManyAtomicAsync([new("a", [1]), new("b", [2]), new("c", [3])], ["d"], Guid.NewGuid().ToString("N"));

        var places = new List<(string, int, int)>();
        var partitions = (await _cluster.GrainFactory.GetLatticeRegistry().GetEntryAsync(id))!.WalPartitions ?? LatticeOptions.DefaultWalPartitions;
        for (var p = 0; p < partitions; p++)
        {
            var page = await _cluster.GrainFactory.GetGrain<IWalShardGrain>($"{id}/{p}").ReadAsync(0, 100, CancellationToken.None);
            places.AddRange(page.Entries.Select(static logged => logged.Entry).Where(static record => record.IsPrepared)
                .Select(static record => (record.Key, record.AtomicBatchIndex, record.AtomicBatchSize)));
        }

        Assert.That(places, Is.EquivalentTo(new[] { ("a", 0, 4), ("b", 1, 4), ("c", 2, 4), ("d", 3, 4) }));
    }

    private static readonly ConcurrentDictionary<string, bool> Counters = new(StringComparer.Ordinal);

    private sealed class DeclaredModes : ILatticeMergeModeResolver
    {
        public LatticeMergeMode? Resolve(string treeId) => Counters.ContainsKey(treeId) ? LatticeMergeMode.GCounter : null;
    }

    private sealed class Observer : ILatticeMergeObserver
    {
        public ValueTask<LatticeMergeOutcome> OnMergedAsync(in LatticeMergeContext ctx, CancellationToken ct) => new(LatticeMergeOutcome.Accept());
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.Services.AddSingleton<ILatticeMergeModeResolver, DeclaredModes>();
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.Services.Replace(ServiceDescriptor.Singleton<ILatticeMergeObserver, Observer>());
        }
    }
}
