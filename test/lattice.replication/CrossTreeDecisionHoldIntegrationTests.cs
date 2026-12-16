using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Replication.Grains;
using Orleans.Lattice.Testing;
using Orleans.TestingHost;

namespace Orleans.Lattice.Replication.Tests;

/// <summary>
/// Issue #4684: the origin must keep a cross-tree sub-saga's decision until
/// every peer of every participant tree has acknowledged past that
/// participant's terminal. A receiver that later imports one participant
/// settles the tree's arrival at its cross-tree barrier from the decision row
/// the export carries; once the row is purged the export carries bare
/// committed rows and a sibling that delegated to the barrier waits for ever.
/// Runs the real registry, the real cross-tree decision hold, its tracker and
/// enrolment grains and the real shippers, with a transport that stands in for
/// a peer acknowledging (or not) per tree.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class CrossTreeDecisionHoldIntegrationTests
{
    private const string LocalClusterId = "xth-site-a";
    private const string PeerClusterId = "xth-site-b";

    private TestCluster _cluster = null!;

    private IServiceProvider SiloServices => (_cluster.Primary as InProcessSiloHandle)?.SiloHost?.Services ?? throw new InvalidOperationException("The primary silo is not an in-process silo.");

    [OneTimeSetUp]
    public async Task SetUp()
    {
        PerTreeGatedTransport.Refused.Clear();
        _savedPurgeRefresh = CrossTreePurgeFrontierSourceGrain.RefreshInterval;
        _savedPurgeShip = ReplicationShipperGrain.PurgeFrontierInterval;
        CrossTreePurgeFrontierSourceGrain.RefreshInterval = TimeSpan.Zero;
        ReplicationShipperGrain.PurgeFrontierInterval = TimeSpan.FromMilliseconds(200);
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

        PerTreeGatedTransport.Refused.Clear();
        CrossTreePurgeFrontierSourceGrain.RefreshInterval = _savedPurgeRefresh;
        ReplicationShipperGrain.PurgeFrontierInterval = _savedPurgeShip;
    }

    private TimeSpan _savedPurgeRefresh;
    private TimeSpan _savedPurgeShip;

    private Task<System.Collections.Immutable.ImmutableDictionary<string, long>> PurgeFrontierAsync() =>
        _cluster.Client.GetGrain<ICrossTreePurgeFrontierSourceGrain>(ICrossTreePurgeFrontierSourceGrain.Key).GetAsync();

    [Test]
    public async Task The_purge_frontier_stays_below_a_stored_cross_tree_decision_and_passes_it_once_purged()
    {
        // Issue #4733: the origin advertises, per tree, a decision sequence
        // below every cross-tree decision it still stores; once a decision is
        // purged the frontier passes it, and a receiver drops its tombstone.
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var treeA = "xth-pf-a-" + suffix;
        var treeB = "xth-pf-b-" + suffix;
        var client = _cluster.Client;
        foreach (var tree in new[] { treeA, treeB })
        {
            await client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(
                tree, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 64, MaxInternalChildren = 4 });
            await client.GetGrain<IReplicationShipperGrain>($"{tree}/{PeerClusterId}").EnsureActiveAsync(CancellationToken.None);
        }

        await client.SetManyAtomicAsync(
            [
                new LatticeTreeBatch(treeA, [new("k", [1])]),
                new LatticeTreeBatch(treeB, [new("k", [2])]),
            ],
            "xth-pf-op-" + suffix);
        var txA = await CrossTreeSubSagaAsync(treeA);
        var txB = await CrossTreeSubSagaAsync(treeB);
        var registryA = TxRegistryRouting.GetRegistry(client, treeA, txA);
        var registryB = TxRegistryRouting.GetRegistry(client, treeB, txB);
        var sequenceA = (await registryA.GetCrossTreeMembershipsAsync([txA]))[txA].DecisionSequences![treeA];
        var sequenceB = (await registryB.GetCrossTreeMembershipsAsync([txB]))[txB].DecisionSequences![treeB];
        var whileStored = await PurgeFrontierAsync();

        await AwaitShippedAsync(treeA);
        await AwaitShippedAsync(treeB);
        await TrimAllAsync(treeA);
        await TrimAllAsync(treeB);
        await TestPoll.UntilAsync(
            async () =>
            {
                await AgeAndPruneAsync(registryB);
                await AgeAndPruneAsync(registryA);
                return await registryA.GetRecordedStatusAsync(txA) == TxStatus.InFlight
                    && await registryB.GetRecordedStatusAsync(txB) == TxStatus.InFlight;
            },
            "both sub-sagas' decisions to be purged",
            TimeSpan.FromSeconds(60));
        var afterPurge = await PurgeFrontierAsync();

        Assert.Multiple(() =>
        {
            Assert.That(sequenceA, Is.GreaterThan(0), "precondition: the decision is sequenced on tree A");
            Assert.That(whileStored.GetValueOrDefault(treeA, -1), Is.LessThan(sequenceA), "the frontier stays below a stored decision");
            Assert.That(whileStored.GetValueOrDefault(treeB, -1), Is.LessThan(sequenceB));
            Assert.That(afterPurge.GetValueOrDefault(treeA, -1), Is.GreaterThanOrEqualTo(sequenceA), "a purged decision is passed");
            Assert.That(afterPurge.GetValueOrDefault(treeB, -1), Is.GreaterThanOrEqualTo(sequenceB));
        });
    }

    [Test]
    public async Task A_pending_sequence_holds_the_purge_frontier_below_it_until_confirmed()
    {
        // Issued but not yet recorded where the frontier reads stored decisions:
        // the frontier must not pass it in between (#4733).
        var tree = "xth-pending-" + Guid.NewGuid().ToString("N")[..8];
        var sequences = _cluster.Client.GetGrain<ICrossTreeDecisionSequenceGrain>(tree);
        await _cluster.Client.GetGrain<ICrossTreePurgeFrontierSourceGrain>(ICrossTreePurgeFrontierSourceGrain.Key)
            .RegisterTreesAsync([tree]);
        var issued = await sequences.IssueAsync("xth-pending-op");
        var whilePending = await PurgeFrontierAsync();
        await sequences.ConfirmAsync("xth-pending-op");
        var afterConfirm = await PurgeFrontierAsync();

        Assert.Multiple(() =>
        {
            Assert.That(whilePending.GetValueOrDefault(tree, -1), Is.LessThan(issued), "a pending sequence holds the frontier below it");
            Assert.That(afterConfirm.GetValueOrDefault(tree, -1), Is.EqualTo(issued),
                "with nothing pending or stored the frontier is the counter");
        });
    }

    [Test]
    public async Task A_cross_tree_decision_stored_before_sequencing_holds_the_purge_frontier_below_zero()
    {
        var tree = "xth-legacy-" + Guid.NewGuid().ToString("N")[..8];
        var txid = Guid.NewGuid();
        var registry = TxRegistryRouting.GetRegistry(_cluster.Client, tree, txid);
        await _cluster.Client.GetGrain<ICrossTreePurgeFrontierSourceGrain>(ICrossTreePurgeFrontierSourceGrain.Key)
            .RegisterTreesAsync([tree]);
        await registry.RecordCrossTreeMembershipAsync(txid, "xth-legacy-op", [tree]);
        await registry.MarkCommittedAsync(txid);

        Assert.That((await PurgeFrontierAsync()).ContainsKey(tree), Is.False,
            "a stored decision without a sequence counts as 0, so no frontier is advertised for the tree");
    }

    [Test]
    public async Task A_shipper_advertises_the_cross_tree_purge_frontier_beside_its_batches()
    {
        var tree = "xth-advertise-" + Guid.NewGuid().ToString("N")[..8];
        var client = _cluster.Client;
        await client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(
            tree, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 64, MaxInternalChildren = 4 });
        await client.GetGrain<ICrossTreePurgeFrontierSourceGrain>(ICrossTreePurgeFrontierSourceGrain.Key).RegisterTreesAsync([tree]);
        await client.GetGrain<IReplicationShipperGrain>($"{tree}/{PeerClusterId}").EnsureActiveAsync(CancellationToken.None);

        await TestPoll.UntilAsync(
            async () =>
            {
                await client.GetGrain<ILattice>(tree).SetAsync("tick", [1]);
                return PerTreeGatedTransport.PurgeFrontiers.Values.Any(f => f.Frontiers.ContainsKey(tree));
            },
            "a batch to carry the cluster's cross-tree purge frontier",
            TimeSpan.FromSeconds(60));
    }

    [Test]
    public async Task A_cross_tree_sub_saga_decision_is_held_until_the_peer_of_its_sibling_tree_acknowledged_past_it()
    {
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var treeA = "xth-a-" + suffix;
        var treeB = "xth-b-" + suffix;
        var client = _cluster.Client;
        foreach (var tree in new[] { treeA, treeB })
        {
            await client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(
                tree, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 64, MaxInternalChildren = 4 });
            await client.GetGrain<IReplicationShipperGrain>($"{tree}/{PeerClusterId}").EnsureActiveAsync(CancellationToken.None);
        }

        await client.SetManyAtomicAsync(
            [
                new LatticeTreeBatch(treeA, [new("k", [1])]),
                new LatticeTreeBatch(treeB, [new("k", [2])]),
            ],
            "xth-op-" + suffix);
        var txA = await CrossTreeSubSagaAsync(treeA);
        var registryA = TxRegistryRouting.GetRegistry(client, treeA, txA);
        await AwaitShippedAsync(treeA);
        await AwaitShippedAsync(treeB);

        // Tree B's peer stops acknowledging, and tree B is written again: the
        // peer has not acknowledged everything tree B's log holds. Tree A's
        // own log is trimmed entirely, so on tree A's side nothing but the
        // cross-tree hold can keep its decision.
        PerTreeGatedTransport.Refused[treeB] = true;
        await client.GetGrain<ILattice>(treeB).SetAsync("late", [9]);
        await TrimAllAsync(treeA);

        for (var i = 0; i < 6; i++)
        {
            await AgeAndPruneAsync(registryA);
        }

        Assert.That(await registryA.GetRecordedStatusAsync(txA), Is.EqualTo(TxStatus.Committed),
            "tree A's cross-tree decision must outlive its retention while tree B's peer has not acknowledged past tree B's part");

        // The peer catches up on tree B, and tree B's log is trimmed past it:
        // every peer of every participant has acknowledged, so the decision goes.
        PerTreeGatedTransport.Refused.TryRemove(treeB, out _);
        await client.GetGrain<IReplicationShipperGrain>($"{treeB}/{PeerClusterId}").OnDoorbellAsync(CancellationToken.None);
        await AwaitShippedAsync(treeB);
        await TrimAllAsync(treeB);
        var txB = await CrossTreeSubSagaAsync(treeB);
        var registryB = TxRegistryRouting.GetRegistry(client, treeB, txB);

        await TestPoll.UntilAsync(
            async () =>
            {
                await AgeAndPruneAsync(registryB);
                await AgeAndPruneAsync(registryA);
                return await registryA.GetRecordedStatusAsync(txA) == TxStatus.InFlight;
            },
            "tree A's cross-tree decision to be purged once every peer of every participant acknowledged past it",
            TimeSpan.FromSeconds(60));
    }

    [Test]
    public async Task While_a_silo_predates_the_hold_nothing_is_released_and_no_export_is_served()
    {
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var treeA = "xth-pre-a-" + suffix;
        var treeB = "xth-pre-b-" + suffix;
        var client = _cluster.Client;
        foreach (var tree in new[] { treeA, treeB })
        {
            await client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(
                tree, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 64, MaxInternalChildren = 4 });
            await client.GetGrain<IReplicationShipperGrain>($"{tree}/{PeerClusterId}").EnsureActiveAsync(CancellationToken.None);
        }

        await client.SetManyAtomicAsync(
            [
                new LatticeTreeBatch(treeA, [new("k", [1])]),
                new LatticeTreeBatch(treeB, [new("k", [2])]),
            ],
            "xth-pre-op-" + suffix);
        var txA = await CrossTreeSubSagaAsync(treeA);
        var txB = await CrossTreeSubSagaAsync(treeB);
        var registryA = TxRegistryRouting.GetRegistry(client, treeA, txA);
        var registryB = TxRegistryRouting.GetRegistry(client, treeB, txB);
        await AwaitShippedAsync(treeA);
        await AwaitShippedAsync(treeB);
        await TrimAllAsync(treeA);
        await TrimAllAsync(treeB);

        // Every peer of every participant has acknowledged, but a silo of this
        // cluster predates the hold: it would purge on its own rules, so the
        // export of a tree could omit the decision. The hold releases nothing
        // and the export is deferred.
        var gate = SiloServices.GetRequiredService<CrossTreeExportGate>();
        var service = LatticeRemoteSnapshotService.Create(SiloServices);
        gate.AllSilosHonourOverrideForTesting = () => false;
        LatticeSnapshotExportDeferredException? deferred;
        try
        {
            for (var i = 0; i < 6; i++)
            {
                await AgeAndPruneAsync(registryB);
                await AgeAndPruneAsync(registryA);
            }

            Assert.That(await registryA.GetRecordedStatusAsync(txA), Is.EqualTo(TxStatus.Committed),
                "nothing is released while a silo predates the hold");
            deferred = Assert.ThrowsAsync<LatticeSnapshotExportDeferredException>(
                () => service.GetMetadataAsync(treeA, LocalClusterId, HybridLogicalClock.Zero));
        }
        finally
        {
            gate.AllSilosHonourOverrideForTesting = null;
        }

        Assert.That(LatticeBootstrapTransientFaultClassifier.IsTransient(deferred!), Is.True,
            "a deferred export is a transient fault the receiver retries");
        Assert.That((await service.GetMetadataAsync(treeA, LocalClusterId, HybridLogicalClock.Zero)).TreeName, Is.EqualTo(treeA),
            "the export is served once every silo honours the hold");
        await TestPoll.UntilAsync(
            async () =>
            {
                await AgeAndPruneAsync(registryB);
                await AgeAndPruneAsync(registryA);
                return await registryA.GetRecordedStatusAsync(txA) == TxStatus.InFlight;
            },
            "the decision to be purged once every silo honours the hold",
            TimeSpan.FromSeconds(60));
    }

    [Test]
    public async Task A_shipped_cross_tree_terminal_carries_the_full_decision_stamp_vector()
    {
        // Issue #4684: a receiver's barrier judges a participant's import
        // against that participant's decision stamp, so every terminal of the
        // operation carries every participant's stamp, read after the decision.
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var treeA = "xth-stamp-a-" + suffix;
        var treeB = "xth-stamp-b-" + suffix;
        var client = _cluster.Client;
        foreach (var tree in new[] { treeA, treeB })
        {
            await client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(
                tree, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 64, MaxInternalChildren = 4 });
            await client.GetGrain<IReplicationShipperGrain>($"{tree}/{PeerClusterId}").EnsureActiveAsync(CancellationToken.None);
        }

        // Tree A was exported before the write, so its stamp is not zero.
        await client.GetGrain<IReplicationExportEpochGrain>(treeA).AdvanceAsync();
        var epochA = await client.GetGrain<IReplicationExportEpochGrain>(treeA).GetAsync();
        await client.SetManyAtomicAsync(
            [
                new LatticeTreeBatch(treeA, [new("k", [1])]),
                new LatticeTreeBatch(treeB, [new("k", [2])]),
            ],
            "xth-stamp-op-" + suffix);

        await TestPoll.UntilAsync(
            () => PerTreeGatedTransport.StampedTerminals.ContainsKey(treeA) && PerTreeGatedTransport.StampedTerminals.ContainsKey(treeB),
            "both trees' cross-tree terminals to ship",
            TimeSpan.FromSeconds(30));

        Assert.Multiple(() =>
        {
            foreach (var tree in new[] { treeA, treeB })
            {
                var stamps = PerTreeGatedTransport.StampedTerminals[tree];
                Assert.That(stamps?.Keys, Is.EquivalentTo(new[] { treeA, treeB }), $"tree '{tree}''s terminal carries every participant's stamp");
                Assert.That(stamps?[treeA], Is.EqualTo(epochA), "a stamp is the participant's export epoch read after the decision");
            }
        });
    }

    [Test]
    public async Task A_vouching_shipper_ships_its_acknowledged_positions_on_its_log()
    {
        // Issue #4684, R1: a receiver passes a sibling's boundary on the
        // positions the sibling's shipper vouches it acknowledged, which ride
        // beside the watermark and only while the shipper vouches one.
        var tree = "xth-positions-" + Guid.NewGuid().ToString("N")[..8];
        var client = _cluster.Client;
        await client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(
            tree, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 64, MaxInternalChildren = 4 });
        var shipper = client.GetGrain<IReplicationShipperGrain>($"{tree}/{PeerClusterId}");
        await shipper.EnsureActiveAsync(CancellationToken.None);
        await client.GetGrain<ILattice>(tree).SetAsync("k", [1]);
        await AwaitShippedAsync(tree);
        var tails = await TailsAsync(tree);

        await TestPoll.UntilAsync(
            async () =>
            {
                await client.GetGrain<ILattice>(tree).SetAsync("tick", [1]);
                return PerTreeGatedTransport.VouchedPositions.TryGetValue(tree, out var vouched)
                    && vouched.CoversTails(tree, [.. tails]);
            },
            "a batch of the tree to carry the shipper's acknowledged positions on its log",
            TimeSpan.FromSeconds(60));
    }

    [Test]
    public void The_hold_compares_only_the_partitions_a_shipper_reads_and_holds_on_no_published_position()
    {
        Assert.Multiple(() =>
        {
            Assert.That(ReplicationCrossTreeDecisionHold.IsPast(null, [1, 1]), Is.False, "a detached shipper, or one bound elsewhere, holds");
            Assert.That(ReplicationCrossTreeDecisionHold.IsPast([], [1, 1]), Is.False, "a shipper that has not published holds");
            Assert.That(ReplicationCrossTreeDecisionHold.IsPast([1, 0], [1, 1]), Is.False);
            Assert.That(ReplicationCrossTreeDecisionHold.IsPast([1, 1], [1, 1]), Is.True);
            Assert.That(ReplicationCrossTreeDecisionHold.IsPast([2], [1, 5]), Is.True, "a partition the shipper does not read holds nothing");
        });
    }

    /// <summary>The txid of <paramref name="tree"/>'s sub-saga of the cross-tree write, from the registry membership.</summary>
    private async Task<Guid> CrossTreeSubSagaAsync(string tree)
    {
        var shards = TxRegistryRouting.ResolveShardCountFromServices(SiloServices);
        foreach (var key in TxRegistryRouting.EnumerateKeys(tree, shards))
        {
            var registry = _cluster.Client.GetGrain<ITxRegistryGrain>(key);
            var decided = await registry.SnapshotAsync();
            var memberships = await registry.GetCrossTreeMembershipsAsync([.. decided.Keys]);
            if (memberships.Count > 0)
            {
                return memberships.Keys.Single();
            }
        }

        Assert.Fail($"tree '{tree}' recorded no cross-tree sub-saga");
        return Guid.Empty;
    }

    private async Task<long[]> TailsAsync(string tree)
    {
        var partitions = await SiloServices.GetRequiredService<LatticeOptionsResolver>().GetWalPartitionsAsync(tree);
        var tails = new long[partitions];
        for (var p = 0; p < partitions; p++)
        {
            tails[p] = await _cluster.Client.GetGrain<IWalShardGrain>($"{tree}/{p}").GetNextSequenceAsync(CancellationToken.None);
        }

        return tails;
    }

    private async Task AwaitShippedAsync(string tree)
    {
        var tails = await TailsAsync(tree);
        var consumer = _cluster.Client.GetGrain<IReplicationShipperGrain>($"{tree}/{PeerClusterId}").AsReference<IWalOffsetConsumer>();
        await TestPoll.UntilAsync(
            async () => ReplicationCrossTreeDecisionHold.IsPast(await consumer.GetDurableReadPositionsAsync(tree), [.. tails]),
            $"the peer to acknowledge everything tree '{tree}' holds",
            TimeSpan.FromSeconds(30));
    }

    private async Task TrimAllAsync(string tree)
    {
        var tails = await TailsAsync(tree);
        var provider = WalProvider();
        for (var p = 0; p < tails.Length; p++)
        {
            if (tails[p] > 0)
            {
                await provider.TrimAsync(tree, p, tails[p] - 1, CancellationToken.None);
            }
        }
    }

    /// <summary>
    /// Waits out the retention and the guards' refresh intervals, then retires
    /// another saga on the registry: its forget refreshes the guards and prunes
    /// every tombstone that may go.
    /// </summary>
    private static async Task AgeAndPruneAsync(ITxRegistryGrain registry)
    {
        await Task.Delay(TimeSpan.FromMilliseconds(500));
        var other = Guid.NewGuid();
        await registry.MarkCommittedAsync(other);
        await registry.ForgetAsync(other);
    }

    private IWalStorageProvider WalProvider()
    {
        Assert.That(
            SiloServices.GetRequiredService<IWalStorageProviderCatalog>().TryGet(IWalStorageProviderCatalog.DefaultProviderKey, out var provider),
            Is.True);
        return provider!;
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.ConfigureLattice(o =>
            {
                o.TxDecisionRetention = TimeSpan.FromMilliseconds(300);
                // The test trims the logs itself.
                o.WalGcInterval = TimeSpan.Zero;
            });
            siloBuilder.AddLatticeReplication(o =>
            {
                o.ClusterId = LocalClusterId;
                o.ReplicationPeers = [PeerClusterId];
                o.ShipCursorWriteInterval = 1;
            });
            siloBuilder.Services.AddSingleton<IReplicationTransport, PerTreeGatedTransport>();
            siloBuilder.Services.AddSingleton<ILatticeMergeModeResolver, LwwResolver>();
        }
    }

    private sealed class LwwResolver : ILatticeMergeModeResolver
    {
        public LatticeMergeMode? Resolve(string treeId) => LatticeMergeMode.LwwRegister;
    }

    /// <summary>
    /// A peer that acknowledges every batch except those of a refused tree, and
    /// records the decision stamps each shipped cross-tree terminal carries.
    /// </summary>
    private sealed class PerTreeGatedTransport(IWalRecordEncoder encoder) : IReplicationTransport
    {
        public static readonly ConcurrentDictionary<string, bool> Refused = new(StringComparer.Ordinal);

        public static readonly ConcurrentDictionary<string, IReadOnlyDictionary<string, long>?> StampedTerminals = new(StringComparer.Ordinal);

        public static readonly ConcurrentDictionary<string, ReplicationAckedPositions> VouchedPositions = new(StringComparer.Ordinal);

        public static readonly ConcurrentDictionary<string, CrossTreePurgeFrontier> PurgeFrontiers = new(StringComparer.Ordinal);

        /// <summary>The receiver lineage this peer reports, so the shipper vouches a watermark.</summary>
        public static readonly Guid Lineage = Guid.Parse("4b2f8d0e-7c1a-4e3b-9a6d-2f5e8c1b0a97");

        public Task<ReplicationAck> SendAsync(ReplicationBatch batch, CancellationToken cancellationToken)
        {
            var accepted = !Refused.ContainsKey(batch.TreeName);
            if (batch.CrossTreePurgeFrontier is { } purge)
            {
                PurgeFrontiers[batch.TreeName] = purge;
            }

            if (accepted && batch.SourceFrontier?.AckedPositions is { } vouched)
            {
                VouchedPositions[batch.TreeName] = vouched;
            }

            if (accepted && batch.EncodedEnvelope is { } envelope)
            {
                foreach (var segment in envelope.EncodedEntries.Span)
                {
                    var record = encoder.Decode(segment.AsSpan(), batch.TreeName, envelope.Header.Mode);
                    if (record.Op is MutationKind.TxCommit or MutationKind.TxAbort && record.CrossTreeOperationId is not null)
                    {
                        StampedTerminals[batch.TreeName] = record.CrossTreeDecisionStamps;
                    }
                }
            }

            return Task.FromResult(new ReplicationAck
            {
                Accepted = accepted,
                HighestAppliedHlc = HybridLogicalClock.Zero,
                ReceiverLineage = Lineage,
            });
        }
    }
}
