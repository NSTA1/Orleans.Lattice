using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Estate load shedding of the background deep poll (epic #6907, item #6915):
/// <see cref="ILatticeStorageUsage.GetPolledReportAsync"/> defers the WAL scans
/// and the shard fan-out of shedding targets and serves their last figures with
/// their age, while every other read is never deferred.
/// </summary>
public sealed partial class LatticeStorageUsageGrainTests
{
    [Test]
    public async Task GetPolledReportAsync_serves_the_last_shard_and_wal_figures_while_their_targets_shed()
    {
        var clock = new VirtualTimeProvider();
        var gate = new ScriptedEstateLoadGate();
        var shardReads = 0;
        var walReads = 0;
        var grain = CreateGrain(
            shardCount: 2,
            walPartitions: 1,
            shardBehaviour: _ => { Interlocked.Increment(ref shardReads); return Usage(leaf: 10, snapshot: 5, liveKeys: 3); },
            walBehaviour: _ => { Interlocked.Increment(ref walReads); return Task.FromResult(100L); },
            options: new LatticeOptions { StorageUsageCacheTtl = TimeSpan.Zero },
            treeId: $"usage-shed-{Guid.NewGuid():N}",
            timeProvider: clock,
            activationServices: gate.Services());

        var measured = await grain.GetPolledReportAsync(CancellationToken.None);
        var readsWhileClean = (Shards: shardReads, Wal: walReads);

        gate.ShedEverything = true;
        clock.Advance(TimeSpan.FromMinutes(10));
        var served = await grain.GetPolledReportAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(measured.Stale, Is.False);
            Assert.That((shardReads, walReads), Is.EqualTo(readsWhileClean), "a shedding target is not read at all");
            Assert.That(served.LeafStateBytes, Is.EqualTo(measured.LeafStateBytes));
            Assert.That(served.SnapshotBytes, Is.EqualTo(measured.SnapshotBytes));
            Assert.That(served.LiveKeys, Is.EqualTo(measured.LiveKeys));
            Assert.That(served.WalRetainedBytes, Is.EqualTo(100L));
            Assert.That(served.TotalBytes, Is.EqualTo(measured.TotalBytes));
            Assert.That(served.Partial, Is.False);
            Assert.That(served.Stale, Is.True);
            Assert.That(served.OldestMeasuredAtUtc, Is.EqualTo(measured.SampledAt), "the report states how old the served figures are");
            Assert.That(
                gate.AsksFor(EstateWorkKind.StorageUsagePoll).TakeLast(2).Select(a => (a.Targets.Single(), a.Decision)),
                Is.EquivalentTo(new[]
                {
                    (ScriptedEstateLoadGate.WalTarget(), EstateAdmissionDecision.Defer),
                    (ScriptedEstateLoadGate.GrainStateTarget, EstateAdmissionDecision.Defer),
                }),
                "the WAL scan defers on its WAL target and the shard fan-out on the grain-state target");
        });
    }

    [Test]
    public async Task GetPolledReportAsync_with_no_figure_to_stand_in_publishes_and_caches_nothing()
    {
        var tree = $"usage-shed-{Guid.NewGuid():N}";
        var gate = new ScriptedEstateLoadGate { ShedEverything = true };
        var shardReads = 0;
        var grain = CreateGrain(
            shardCount: 2,
            walPartitions: 1,
            shardBehaviour: _ => { Interlocked.Increment(ref shardReads); return Usage(leaf: 10, snapshot: 5, liveKeys: 3); },
            walBehaviour: _ => Task.FromResult(100L),
            treeId: tree,
            activationServices: gate.Services());

        var deferred = await grain.GetPolledReportAsync(CancellationToken.None);
        var leafGaugeAfterDeferral = ReadGauge(LatticeMetrics.StorageLeafStateBytesName, tree);
        var readsAfterDeferral = shardReads;

        // An ordinary read inside the cache TTL: a deferred report was never
        // cached, so it measures afresh and is never itself deferred.
        var read = await grain.GetReportAsync(forceRefresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(deferred.Partial, Is.True);
            Assert.That(readsAfterDeferral, Is.Zero);
            Assert.That(leafGaugeAfterDeferral, Is.Null, "an under-counted report must not be published over the last poll's gauges");
            Assert.That(read.Partial, Is.False);
            Assert.That(read.LeafStateBytes, Is.EqualTo(20L));
            Assert.That(shardReads, Is.EqualTo(2));
            Assert.That(gate.Asks, Has.Count.EqualTo(2), "only the poll asked the gate; the ordinary read did not");
        });
    }

    [Test]
    public async Task GetReportAsync_is_never_deferred_while_shedding()
    {
        var gate = new ScriptedEstateLoadGate { ShedEverything = true };
        var walReads = 0;
        var grain = CreateGrain(
            shardCount: 1,
            walPartitions: 1,
            shardBehaviour: _ => Usage(leaf: 10, snapshot: 5, liveKeys: 3),
            walBehaviour: _ => { Interlocked.Increment(ref walReads); return Task.FromResult(100L); },
            options: new LatticeOptions { StorageUsageCacheTtl = TimeSpan.Zero },
            treeId: $"usage-shed-{Guid.NewGuid():N}",
            activationServices: gate.Services());

        var ordinary = await grain.GetReportAsync(forceRefresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(ordinary.Partial, Is.False);
            Assert.That(ordinary.Stale, Is.False);
            Assert.That(walReads, Is.GreaterThan(0));
            Assert.That(gate.Asks, Is.Empty, "only the background deep poll consults the estate load gate");
        });
    }
}
