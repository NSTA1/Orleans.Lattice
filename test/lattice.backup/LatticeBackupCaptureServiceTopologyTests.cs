using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Backup.Tests;

/// <summary>
/// Unit coverage for the structural topology a capture records: it follows the
/// tree's routing map rather than a count of shards, so it digests exactly the
/// physical shards the map names - by index, gaps included - and records the
/// map's own virtual slot count.
/// </summary>
public sealed class LatticeBackupCaptureServiceTopologyTests
{
    private static ShardMap FoldedMap()
    {
        // Physical shards {0, 2, 3} over 64 slots, shard 1's slots folded into shard 0.
        var slots = new int[64];
        for (var i = 0; i < slots.Length; i++)
        {
            var owner = i % 4;
            slots[i] = owner == 1 ? 0 : owner;
        }

        return new ShardMap { Slots = slots, Version = 3 };
    }

    private static ILattice LatticeOver(ShardMap map)
    {
        var lattice = Substitute.For<ILattice>();
        lattice.GetRoutingAsync(Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(new ValueTask<RoutingInfo>(new RoutingInfo("folded", map)));
        lattice.GetRoutingAsync(Arg.Any<CancellationToken>())
            .Returns(new ValueTask<RoutingInfo>(new RoutingInfo("folded", map)));
        lattice.GetLeafProjectionDigestForRangeAsync(
                Arg.Any<int>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>())
            .Returns(call => Task.FromResult(new LeafProjectionDigest
            {
                Hash = [(byte)call.ArgAt<int>(0)],
                Version = LeafProjectionDigest.CurrentVersion,
            }));

        // The digest read refuses an index the map does not hold, as the real
        // LatticeGrain does.
        lattice.GetLeafProjectionDigestForRangeAsync(
                1, Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new ArgumentOutOfRangeException("shardIndex"));
        return lattice;
    }

    [Test]
    public async Task BuildTopologyAsync_digests_the_physical_shards_the_routing_map_names()
    {
        var lattice = LatticeOver(FoldedMap());

        var topology = await LatticeBackupCaptureService.BuildTopologyAsync(lattice, null, null, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(topology.ShardCount, Is.EqualTo(3));
            Assert.That(topology.ShardRootDigests, Is.EqualTo(new[] { "00", "02", "03" }));
        });
        await lattice.DidNotReceive().GetLeafProjectionDigestForRangeAsync(
            1, Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task BuildTopologyAsync_records_the_virtual_slot_count_of_the_routing_map()
    {
        var lattice = LatticeOver(FoldedMap());

        var topology = await LatticeBackupCaptureService.BuildTopologyAsync(lattice, null, null, CancellationToken.None);

        Assert.That(topology.VirtualShardCount, Is.EqualTo(64));
    }

    [Test]
    public async Task BuildTopologyAsync_reads_a_refreshed_routing_map()
    {
        var lattice = LatticeOver(FoldedMap());

        await LatticeBackupCaptureService.BuildTopologyAsync(lattice, null, null, CancellationToken.None);

        await lattice.Received().GetRoutingAsync(true, Arg.Any<CancellationToken>());
    }

    [Test]
    public void BuildTopologyAsync_preserves_domain_faults_instead_of_recording_a_disabled_digest()
    {
        var lattice = LatticeOver(FoldedMap());
        var fault = new LeafProjectionStaleException("projection fell off the WAL");
        lattice.GetLeafProjectionDigestForRangeAsync(
                3, Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(fault);

        var actual = Assert.ThrowsAsync<LeafProjectionStaleException>(
            async () => await LatticeBackupCaptureService.BuildTopologyAsync(lattice, null, null, CancellationToken.None));
        Assert.That(actual, Is.SameAs(fault));
    }

    [Test]
    public async Task BuildTopologyAsync_overlaps_the_per_shard_digest_reads_and_keeps_shard_order()
    {
        var lattice = LatticeOver(FoldedMap());
        var lastShardStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        // Shard 0's read cannot finish until shard 3's read has been issued, so a
        // serial walk would never complete.
        lattice.GetLeafProjectionDigestForRangeAsync(
                0, Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>())
            .Returns(async _ =>
            {
                await lastShardStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));
                return new LeafProjectionDigest { Hash = [0], Version = LeafProjectionDigest.CurrentVersion };
            });
        lattice.GetLeafProjectionDigestForRangeAsync(
                3, Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                lastShardStarted.TrySetResult();
                return Task.FromResult(new LeafProjectionDigest { Hash = [3], Version = LeafProjectionDigest.CurrentVersion });
            });

        var topology = await LatticeBackupCaptureService.BuildTopologyAsync(lattice, null, null, CancellationToken.None);

        Assert.That(topology.ShardRootDigests, Is.EqualTo(new[] { "00", "02", "03" }));
    }

    [Test]
    public async Task BuildTopologyAsync_names_a_digest_placeholder_by_its_physical_shard_index()
    {
        var lattice = LatticeOver(FoldedMap());
        lattice.GetLeafProjectionDigestForRangeAsync(
                3, Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new InvalidOperationException("digest maintenance disabled"));

        var topology = await LatticeBackupCaptureService.BuildTopologyAsync(lattice, null, null, CancellationToken.None);

        Assert.That(topology.ShardRootDigests, Is.EqualTo(new[] { "00", "02", "nodigest-3" }));
    }

    [Test]
    public async Task BuildTopologyAsync_retries_a_transient_digest_timeout_instead_of_failing_the_capture()
    {
        // #6359: one shard digest read timing out under load used to end the whole
        // capture terminally. The read is idempotent, so it is retried.
        var lattice = LatticeOver(FoldedMap());
        lattice.GetLeafProjectionDigestForRangeAsync(
                2, Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>())
            .Returns(
                _ => Task.FromException<LeafProjectionDigest>(new TimeoutException("response timed out")),
                _ => Task.FromResult(new LeafProjectionDigest { Hash = [2], Version = LeafProjectionDigest.CurrentVersion }));

        var topology = await LatticeBackupCaptureService.BuildTopologyAsync(
            lattice, null, null, CancellationToken.None,
            retryBackoff: [TimeSpan.Zero, TimeSpan.Zero]);

        Assert.That(topology.ShardRootDigests, Is.EqualTo(new[] { "00", "02", "03" }));
        await lattice.Received(2).GetLeafProjectionDigestForRangeAsync(
            2, Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public void BuildTopologyAsync_surfaces_a_digest_timeout_that_outlasts_the_retry_budget()
    {
        var lattice = LatticeOver(FoldedMap());
        lattice.GetLeafProjectionDigestForRangeAsync(
                2, Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new TimeoutException("response timed out"));

        Assert.ThrowsAsync<TimeoutException>(async () => await LatticeBackupCaptureService.BuildTopologyAsync(
            lattice, null, null, CancellationToken.None,
            retryBackoff: [TimeSpan.Zero]));
    }
}
