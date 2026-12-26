using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Replication.Grains;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Replication.Tests;

/// <summary>
/// Issue #7026: a tree with counters or sets had keys deleted before it was replicated, and its log
/// still holds that. Once a tree is declared as a CRDT it refuses such deletes, and a peer cannot
/// order the old ones against the changes it is sent. So a new peer gets that time as a snapshot.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class NewPeerOfAnOlderCrdtTreeIntegrationTests
{
    private const string OldSite = "np-old";
    private const string NewSite = "np-new";
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(60);

    /// <summary>The trees each site has declared, and as what. Static, as the silos read it.</summary>
    private static readonly ConcurrentDictionary<(string Site, string Tree), LatticeMergeMode> Declared = new();

    private static IRemoteSnapshotTransport? Exports;
    private static Wire? ActiveWire;

    private TestCluster _old = null!;
    private TestCluster _new = null!;
    private Wire _wire = null!;

    [OneTimeSetUp]
    public async Task SetUp()
    {
        ActiveWire = _wire = new Wire();
        _old = await DeployAsync<OldSiteConfigurator>();
        Exports = new LatticeRemoteSnapshotService(
            new LatticeSnapshotProvider(_old.Client, new InMemoryWalCursorRegistry(), LatticeSnapshotProviderUnitTests.TestOptions()),
            new SiteContext(OldSite),
            NullLogger<LatticeRemoteSnapshotService>.Instance);
        _new = await DeployAsync<NewSiteConfigurator>();
        _wire.Receiver = Services(_new);
    }

    [OneTimeTearDown]
    public async Task TearDown()
    {
        foreach (var site in new[] { _new, _old })
        {
            if (site is null)
                continue;
            await site.StopAllSilosAsync();
            await site.DisposeAsync();
        }

        (Exports, ActiveWire) = (null, null);
        Declared.Clear();
    }

    [Test]
    public async Task Counter_deleted_before_the_tree_was_replicated_has_only_the_new_amount_on_a_new_peer([Values] How how)
    {
        var (tree, old, peer) = Arrange();
        await old.GCounter("k").IncrementAsync("w1", 2);
        await DeleteAsync(tree, old, "k", how);
        await old.GCounter("k").IncrementAsync("w2", 5);

        await ReplicateAsync(tree, LatticeMergeMode.GCounter);
        await old.GCounter("later").IncrementAsync("w1", 1);

        await UntilAsync(async () => await CounterAsync(peer, "later") == 1 && await CounterAsync(peer, "k") >= 5, "the peer to have both counters");
        await SettledAsync(tree, old, peer);
        Assert.That((await CounterAsync(old, "k"), await CounterAsync(peer, "k")), Is.EqualTo((5L, 5L)));
    }

    [Test]
    public async Task Key_deleted_before_the_tree_was_replicated_stays_deleted_on_a_new_peer([Values(How.OneKey, How.Range)] How how)
    {
        var (tree, old, peer) = Arrange();
        await old.GCounter("k").IncrementAsync("w1", 2);
        await DeleteAsync(tree, old, "k", how);

        await ReplicateAsync(tree, LatticeMergeMode.GCounter);
        await old.GCounter("later").IncrementAsync("w1", 1);

        await UntilAsync(async () => await CounterAsync(peer, "later") == 1, "the peer to have the later counter");
        await SettledAsync(tree, old, peer);
        Assert.That(await peer.GetAsync("k"), Is.Null);
    }

    [Test]
    public async Task Set_deleted_before_the_tree_was_replicated_has_only_the_new_members_on_a_new_peer([Values(How.OneKey, How.Range)] How how)
    {
        var (tree, old, peer) = Arrange();
        await old.OrSet("k").AddAsync([1], "w1");
        await DeleteAsync(tree, old, "k", how);
        await old.OrSet("k").AddAsync([2], "w2");

        await ReplicateAsync(tree, LatticeMergeMode.OrSet);
        await old.OrSet("later").AddAsync([3], "w1");

        await UntilAsync(async () => await peer.OrSet("later").ContainsAsync([3]) && await peer.OrSet("k").ContainsAsync([2]), "the peer to have both sets");
        await SettledAsync(tree, old, peer);
        Assert.That(await peer.OrSet("k").ContainsAsync([1]), Is.False);
    }

    /// <summary>While a tree is not replicated it takes deletes again, and the shipper goes on from where it was.</summary>
    [Test]
    public async Task Counter_deleted_while_replication_was_off_has_only_the_new_amount_on_the_peer([Values(How.OneKey, How.Range)] How how)
    {
        var (tree, old, peer) = Arrange();
        await ReplicateAsync(tree, LatticeMergeMode.GCounter);
        await old.GCounter("before").IncrementAsync("w1", 1);
        await UntilAsync(async () => await CounterAsync(peer, "before") == 1, "the peer to follow");

        Declared.TryRemove((OldSite, tree), out _);
        var consumers = _old.Client.GetGrain<IWalOffsetConsumerRegistryGrain>(tree);
        await UntilAsync(async () => (await consumers.GetConsumersAsync()).Count == 0, "the shipper to let go of the log");
        await old.GCounter("k").IncrementAsync("w1", 2);
        await DeleteAsync(tree, old, "k", how);
        await old.GCounter("k").IncrementAsync("w2", 5);
        await old.GCounter("before").IncrementAsync("w1", 3);

        await ReplicateAsync(tree, LatticeMergeMode.GCounter);
        await UntilAsync(async () => await CounterAsync(peer, "before") == 4 && await CounterAsync(peer, "k") >= 5, "the peer to have both counters");
        await SettledAsync(tree, old, peer);
        Assert.That(await CounterAsync(peer, "k"), Is.EqualTo(5));
    }

    /// <summary>What was never deleted needs no snapshot: as before, the peer reads the log from its start.</summary>
    [TestCase(LatticeMergeMode.GCounter)]
    [TestCase(LatticeMergeMode.LwwRegister)]
    public async Task Tree_without_a_deleted_counter_goes_to_a_new_peer_through_its_log(LatticeMergeMode mode)
    {
        var (tree, old, peer) = Arrange();
        if (mode == LatticeMergeMode.GCounter)
        {
            await old.GCounter("k").IncrementAsync("w1", 2);
        }
        else
        {
            await old.SetAsync("gone", [1]);
            await old.DeleteAsync("gone");
            await old.SetAsync("k", [2]);
        }

        await ReplicateAsync(tree, mode);

        await UntilAsync(async () => await peer.GetAsync("k") is not null, "the peer to have the key");
        Assert.That(_wire.Reseeds.ContainsKey(tree), Is.False, "no snapshot was asked for");
    }

    private (string Tree, ILattice Old, ILattice Peer) Arrange()
    {
        var tree = "new-peer-" + Guid.NewGuid().ToString("N")[..8];
        return (tree, _old.Client.GetGrain<ILattice>(tree), _new.Client.GetGrain<ILattice>(tree));
    }

    private async Task ReplicateAsync(string tree, LatticeMergeMode mode)
    {
        Declared[(NewSite, tree)] = mode;
        Declared[(OldSite, tree)] = mode;
        await _old.Client.GetGrain<IReplicationShipperGrain>($"{tree}/{NewSite}").EnsureActiveAsync(CancellationToken.None);
    }

    /// <summary>
    /// Until the peer has taken a snapshot, if one was asked for, and has everything that is in the log by now: a key that
    /// is written to each partition of the log at last has arrived.
    /// </summary>
    private async Task SettledAsync(string tree, ILattice old, ILattice peer)
    {
        if (_wire.Reseeds.ContainsKey(tree))
            await UntilAsync(() => Task.FromResult(_wire.Settled.ContainsKey(tree)), "the peer to be on the log again");

        string[] last = [.. Enumerable.Range(0, 1000).Select(static i => $"last-{i}")
            .DistinctBy(static key => WalPartitionHash.Compute(key, LatticeOptions.DefaultWalPartitions))];
        Assert.That(last, Has.Length.EqualTo(LatticeOptions.DefaultWalPartitions), "precondition: a key for each partition");
        foreach (var key in last)
        {
            if (Declared[(OldSite, tree)] == LatticeMergeMode.OrSet)
                await old.OrSet(key).AddAsync([9], "w1");
            else
                await old.GCounter(key).IncrementAsync("w1", 1);
        }

        foreach (var key in last)
            await UntilAsync(async () => await peer.GetAsync(key) is not null, "the peer to have what was written last to a partition");
    }

    public enum How { OneKey, Range, Batch, AnotherCluster }

    private Task DeleteAsync(string tree, ILattice old, string key, How how) => how switch
    {
        How.OneKey => old.DeleteAsync(key),
        How.Range => old.DeleteRangeAsync(key, key + "~"),
        How.Batch => old.SetManyAtomicAsync([], [key], "delete-" + tree),
        _ => ApplyDeleteOfAnotherClusterAsync(tree, key),
    };

    private async Task ApplyDeleteOfAnotherClusterAsync(string tree, string key)
    {
        using (LatticeSystemOrigin.Enter())
        {
            await _old.Client.GetGrain<IReplicationApplyGrain>(tree).ApplyDeleteAsync(
                key, new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.Ticks + TimeSpan.TicksPerSecond }, "np-third", sourceVectorClock: null);
        }
    }

    private static async Task<long> CounterAsync(ILattice tree, string key) => (long)await tree.GCounter(key).ValueAsync();

    private static Task UntilAsync(Func<Task<bool>> reached, string what) =>
        TestPoll.UntilAsync(reached, what, Patience, TimeSpan.FromMilliseconds(100));

    private static IServiceProvider Services(TestCluster site) =>
        site.Silos.OfType<InProcessSiloHandle>().First().SiloHost.Services;

    private static async Task<TestCluster> DeployAsync<TConfigurator>()
        where TConfigurator : ISiloConfigurator, new()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<TConfigurator>();
        var site = builder.Build();
        await site.DeployAsync();
        return site;
    }

    private static void Configure(ISiloBuilder silo, string site)
    {
        silo.AddLattice((builder, name) => builder.AddMemoryGrainStorage(name));
        silo.UseInMemoryReminderService();
        silo.AddLatticeReplication(options =>
        {
            options.ClusterId = site;
            options.ReplicationPeers = site == OldSite ? [NewSite] : [];
            // Each record in a batch of its own: in one batch, the shipper folds a key's changes before the peer sees them.
            options.ShipBatchSize = 1;
            options.ShipCursorWriteInterval = 1;
            options.ShipPhaseTimerPeriod = TimeSpan.FromMilliseconds(25);
            options.LivenessProbeInterval = TimeSpan.FromMilliseconds(200);
        });
        silo.Services.AddSingleton<ILatticeMergeModeResolver>(new SiteContext(site));
    }

    private sealed class OldSiteConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            NewPeerOfAnOlderCrdtTreeIntegrationTests.Configure(siloBuilder, OldSite);
            siloBuilder.Services.AddSingleton<IReplicationTransport>(_ => ActiveWire!);
        }
    }

    private sealed class NewSiteConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            NewPeerOfAnOlderCrdtTreeIntegrationTests.Configure(siloBuilder, NewSite);
            siloBuilder.Services.AddSingleton(Exports!);
        }
    }

    private sealed class SiteContext(string site) : ILatticeMergeModeResolver, ILatticeReplicationContext
    {
        public bool IsReplicationEnabled => true;

        public string LocalReplicaId => site;

        public LatticeMergeMode? Resolve(string treeId) => Declared.TryGetValue((site, treeId), out var mode) ? mode : null;

        public LatticeMergeMode? ResolveMergeMode(string treeId) => Resolve(treeId);
    }

    /// <summary>Hands each batch to the new site's applier, and a request for a snapshot to its responder, as a transport does.</summary>
    private sealed class Wire : IReplicationTransport
    {
        internal IServiceProvider Receiver { get; set; } = null!;

        internal ConcurrentDictionary<string, bool> Reseeds { get; } = new();

        internal ConcurrentDictionary<string, bool> Settled { get; } = new();

        public async Task<ReplicationAck> SendAsync(ReplicationBatch batch, CancellationToken cancellationToken)
        {
            long? imported = null;
            if (batch.ReseedAfterEpoch is { } after)
            {
                Reseeds[batch.TreeName] = true;
                imported = await Task.Run(
                    () => ReplicationReseedResponder.RespondAsync(
                        Receiver.GetRequiredService<IGrainFactory>(), batch.TreeName, batch.OriginClusterId, after, autoBootstrap: true, NullLogger.Instance),
                    cancellationToken).ConfigureAwait(false);
            }
            else if (Reseeds.ContainsKey(batch.TreeName))
            {
                Settled[batch.TreeName] = true;
            }

            if (batch.EncodedEnvelope is not { } envelope)
                return new ReplicationAck { Accepted = true, HighestAppliedHlc = HybridLogicalClock.Zero, BootstrapEpoch = imported };

            var encoder = Receiver.GetRequiredService<IWalRecordEncoder>();
            var records = envelope.EncodedEntries.ToArray()
                .Select(entry => encoder.Decode(entry.AsSpan(), batch.TreeName, envelope.Header.Mode))
                .ToArray();
            var applied = await Task.Run(
                () => Receiver.GetRequiredService<IReplicationApplier>().ApplyBatchAsync(records, cancellationToken),
                cancellationToken).ConfigureAwait(false);
            return new ReplicationAck { Accepted = !applied.Deferred, HighestAppliedHlc = applied.HighWaterMark, BootstrapEpoch = imported };
        }
    }
}
