using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.TestingHost;

namespace Orleans.Lattice.Replication.Tests;

/// <summary>
/// A range delete removes in a peer region what it removed where it was called, and nothing else, whichever
/// of its record and a key's record arrives first (issue #7055). One cluster stands for both regions: the
/// records one tree logged are applied to another tree as those of a different cluster.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class RangeDeleteOnPeerIntegrationTests
{
    private const string LocalClusterId = "rdp-site-a";
    private const string PeerOf = "rdp-site-b";
    private const string Start = "r-";
    private const string End = "r-~";

    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task SetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task TearDown()
    {
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    private IServiceProvider Services => _cluster.Silos.OfType<InProcessSiloHandle>().First().SiloHost.Services;

    /// <summary>
    /// The delete's stamp lies above the write of a key that was not there when it ran: another key's shard has
    /// a clock that is ahead. The region that acknowledged the write keeps the key, and so must the peer.
    /// </summary>
    [Test]
    public async Task A_key_written_after_a_range_delete_stays_in_the_peer([Values] bool keyArrivesFirst)
    {
        var id = $"rdp-origin-{Guid.NewGuid():N}";
        var origin = _cluster.Client.GetGrain<ILattice>(id);
        var (other, key) = await KeysOnTwoShardsAsync(origin);
        await _cluster.Client.GetGrain<IReplicationApplyGrain>(id).ApplySetAsync(
            other, [1], new() { WallClockTicks = DateTime.UtcNow.AddMinutes(1).Ticks }, PeerOf, sourceVectorClock: null, expiresAtTicks: 0);
        Assert.That(await origin.DeleteRangeAsync(Start, End), Is.EqualTo(1), "precondition: the delete found the other key");
        await origin.SetAsync(key, [3]);

        var peer = await ApplyToPeerAsync(id, key, keyArrivesFirst);

        Assert.That(await origin.GetAsync(key), Is.EqualTo(new byte[] { 3 }), "precondition: the region that wrote it");
        Assert.That(await peer.GetAsync(key), Is.EqualTo(new byte[] { 3 }));
    }

    /// <summary>The range delete found the key, so the peer deletes it, also if its write arrives afterwards.</summary>
    [Test]
    public async Task A_key_that_a_range_delete_removed_is_gone_in_the_peer([Values] bool keyArrivesFirst)
    {
        var id = $"rdp-origin-{Guid.NewGuid():N}";
        var origin = _cluster.Client.GetGrain<ILattice>(id);
        var (_, key) = await KeysOnTwoShardsAsync(origin);
        await origin.SetAsync(key, [3]);
        Assert.That(await origin.DeleteRangeAsync(Start, End), Is.EqualTo(1), "precondition: the delete found the key");

        var peer = await ApplyToPeerAsync(id, key, keyArrivesFirst);

        Assert.That(await peer.GetAsync(key), Is.Null);
    }

    private static async Task<(string Other, string Key)> KeysOnTwoShardsAsync(ILattice tree)
    {
        var map = (await tree.GetRoutingAsync()).Map;
        var keys = Enumerable.Range(0, 100).Select(static i => $"{Start}{i:D3}").ToArray();
        return (keys[0], keys.First(key => map.Resolve(key) != map.Resolve(keys[0])));
    }

    /// <summary>Applies what the origin logged of its own to a new tree: the key's writes before the range delete, or after it.</summary>
    private async Task<ILattice> ApplyToPeerAsync(string originTree, string key, bool keyArrivesFirst)
    {
        var records = new List<WalRecord>();
        var partitions = await Services.GetRequiredService<LatticeOptionsResolver>().GetWalPartitionsAsync(originTree);
        for (var partition = 0; partition < partitions; partition++)
        {
            var page = await _cluster.Client.GetGrain<IWalShardGrain>($"{originTree}/{partition}").ReadAsync(0, 1024, CancellationToken.None);
            records.AddRange(page.Entries.Select(static entry => entry.Entry).Where(static record => record.OriginClusterId != PeerOf));
        }

        Assert.That(records.Count(static record => record.Op == MutationKind.DeleteRange), Is.EqualTo(1), "precondition: the range delete's record");
        Assert.That(records.Count(record => record.Op == MutationKind.Set && record.Key == key), Is.EqualTo(1), "precondition: the key's record");
        var peer = $"rdp-peer-{Guid.NewGuid():N}";
        var applier = Services.GetRequiredService<IReplicationApplier>();
        foreach (var record in records.OrderBy(record => record.Op == MutationKind.DeleteRange == keyArrivesFirst))
            await applier.ApplyAsync(record with { TreeId = peer, OriginClusterId = PeerOf });

        return _cluster.Client.GetGrain<ILattice>(peer);
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddLatticeReplication(opts => opts.ClusterId = LocalClusterId);
            siloBuilder.Services.AddSingleton<ILatticeMergeModeResolver, AllowAllLwwRegisterResolver>();
        }
    }

    private sealed class AllowAllLwwRegisterResolver : ILatticeMergeModeResolver
    {
        public LatticeMergeMode? Resolve(string treeId) => LatticeMergeMode.LwwRegister;
    }
}
