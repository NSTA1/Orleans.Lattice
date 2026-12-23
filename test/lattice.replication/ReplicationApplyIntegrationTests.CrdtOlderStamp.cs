using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Replication.Tests;

/// <summary>
/// CRDT changes that reach a peer after the peer wrote the same key itself. Their stamps are older than
/// the peer's row. A batch of two or more used to be confirmed and then missing from the row.
/// </summary>
public partial class ReplicationApplyIntegrationTests
{
    [Test]
    public async Task ApplyBatchAsync_keeps_crdt_changes_older_than_the_peers_own_write(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.PnCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode)
    {
        var treeId = $"ri-older-batch-{mode}".ToLowerInvariant();
        TwoSiteClusterFixture.TreeModeOverrides[treeId] = mode;
        var author = _fixture.SiteA.Client.GetGrain<ILattice>(treeId);
        var peer = _fixture.SiteB.Client.GetGrain<ILattice>(treeId);

        await WriteAsync(author, "k", "site-a", 5);
        await WriteAsync(author, "m", "site-a", 1);
        await LeafWalReader.WaitForRecordsAsync(_fixture.SiteA.Client, treeId, r => r.Op == MutationKind.Set, minCount: 2);
        var records = (await LeafWalReader.ReadAllAsync(_fixture.SiteA.Client, treeId))
            .Where(r => r.Op == MutationKind.Set)
            .OrderBy(r => r.Timestamp)
            .Select(r => r with { OriginClusterId = TwoSiteClusterFixture.SiteAClusterId })
            .ToList();
        await WriteAsync(peer, "k", "site-b", 3);

        await CreateSiteBApplier().ApplyBatchAsync(records);
        Assert.That(await ReadAsync(peer, "k"), Is.EqualTo("3+5"));

        // A second applier has no memory of the first delivery, so the batch is folded again.
        await CreateSiteBApplier().ApplyBatchAsync(records);
        Assert.That(await ReadAsync(peer, "k"), Is.EqualTo("3+5"), "the same batch delivered twice changes nothing");

        var stored = (await LeafWalReader.ReadAllAsync(_fixture.SiteB.Client, treeId)).Where(r => r.Key == "k").ToList();
        Assert.That(
            stored.Count(r => ReplicationShipEligibility.IsShipEligible(r.OriginClusterId, r.Op, TwoSiteClusterFixture.SiteBClusterId)),
            Is.EqualTo(1), "only the peer's own write may be shipped back");

        Task WriteAsync(ILattice tree, string key, string replica, int n) => mode switch
        {
            LatticeMergeMode.GCounter => tree.GCounter(key).IncrementAsync(replica, n),
            LatticeMergeMode.PnCounter => tree.PnCounter(key).IncrementAsync(replica, n),
            _ => tree.OrSet(key).AddAsync([(byte)n], replica),
        };

        async Task<string> ReadAsync(ILattice tree, string key)
        {
            if (mode == LatticeMergeMode.OrSet)
            {
                var set = await tree.OrSet(key).GetAsync();
                return string.Join('+', new byte[] { 3, 5 }.Where(n => set.Contains([n])));
            }

            var value = mode == LatticeMergeMode.GCounter
                ? await tree.GCounter(key).ValueAsync()
                : (await tree.PnCounter(key).GetAsync()).Value;
            return value == 8 ? "3+5" : value.ToString();
        }
    }

    [Test]
    public async Task A_reseed_in_both_directions_brings_two_clusters_that_lost_each_others_changes_together()
    {
        const string treeId = "ri-older-reseed";
        TwoSiteClusterFixture.TreeModeOverrides[treeId] = LatticeMergeMode.GCounter;
        var a = _fixture.SiteA.Client.GetGrain<ILattice>(treeId);
        var b = _fixture.SiteB.Client.GetGrain<ILattice>(treeId);
        await a.GCounter("k").IncrementAsync("site-a", 5);
        await b.GCounter("k").IncrementAsync("site-b", 3);

        // A re-seed ships the whole state of a row. Both are stamped below the other side's row.
        var fromA = Row(await a.GetAsync("k"), TwoSiteClusterFixture.SiteAClusterId);
        var fromB = Row(await b.GetAsync("k"), TwoSiteClusterFixture.SiteBClusterId);
        await CreateApplier(_fixture.SiteB.Client, TwoSiteClusterFixture.SiteBClusterId).ApplyAsync(fromA);
        await CreateApplier(_fixture.SiteA.Client, TwoSiteClusterFixture.SiteAClusterId).ApplyAsync(fromB);

        Assert.That(
            (await a.GCounter("k").ValueAsync(), await b.GCounter("k").ValueAsync()),
            Is.EqualTo((8L, 8L)));

        static WalRecord Row(byte[]? state, string origin) => new()
        {
            TreeId = treeId,
            Op = MutationKind.Set,
            Key = "k",
            Value = state,
            Timestamp = Hlc(1_000),
            Mode = LatticeMergeMode.GCounter,
            OriginClusterId = origin,
        };

        static ReplicationApplier CreateApplier(IGrainFactory cluster, string clusterId)
        {
            var options = new LatticeReplicationOptions { ClusterId = clusterId };
            var monitor = Substitute.For<IOptionsMonitor<LatticeReplicationOptions>>();
            monitor.CurrentValue.Returns(options);
            monitor.Get(Arg.Any<string>()).Returns(options);
            return new ReplicationApplier(
                cluster, monitor, replicationContext: new OverridesReplicationContext(TwoSiteClusterFixture.TreeModeOverrides, clusterId));
        }
    }
}