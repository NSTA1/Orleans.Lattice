using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6900: the routing tier's prepared dispatch writes a saga's batch through
/// the <see cref="ILattice.SetManyAsync"/> path and reports the stamps every shard
/// passed back, tagged with the physical tree it wrote to - or nothing, whenever a
/// shard could not report or the batch was dispatched more than once.
/// </summary>
public partial class LatticeGrainTests
{
    private static readonly HybridLogicalClock PreparedStamp = new() { WallClockTicks = 9_000, Counter = 1 };

    private static (LatticeGrain Grain, IShardRootGrain Shard0, IShardRootGrain Shard1, List<KeyValuePair<string, byte[]>> Batch)
        CreateTwoShardPreparedDispatch(string treeId)
    {
        var (grain, factory, registry) = CreateGrainWithRegistry(treeId, shardCount: 2, virtualShardCount: 2);
        SetupCompactionGrain(factory, treeId);
        registry.GetShardMapAsync(treeId).Returns(Task.FromResult<ShardMap?>(new ShardMap { Slots = [0, 1], Version = 1 }));

        var shard0 = Substitute.For<IShardRootGrain>();
        var shard1 = Substitute.For<IShardRootGrain>();
        factory.GetGrain<IShardRootGrain>($"{treeId}/0", Arg.Any<string>()).Returns(shard0);
        factory.GetGrain<IShardRootGrain>($"{treeId}/1", Arg.Any<string>()).Returns(shard1);
        foreach (var shard in new[] { shard0, shard1 })
        {
            shard.SetManyPreparedAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>())
                .Returns(ci => Task.FromResult<Dictionary<string, HybridLogicalClock?>?>(
                    ((List<KeyValuePair<string, byte[]>>)ci[0]).ToDictionary(e => e.Key, _ => (HybridLogicalClock?)PreparedStamp)));
        }

        var batch = new List<KeyValuePair<string, byte[]>>
        {
            new(FindKeyForSlot(0, 2), [1]),
            new(FindKeyForSlot(1, 2), [2]),
        };
        return (grain, shard0, shard1, batch);
    }

    private static async Task<PreparedDispatchReport?> DispatchPreparedAsync(LatticeGrain grain, List<KeyValuePair<string, byte[]>> batch)
    {
        using (LatticePreparedContext.BeginScope())
        {
            return await grain.SetManyPreparedAsync(batch);
        }
    }

    [Test]
    public async Task A_prepared_dispatch_reports_every_shard_stamp_for_the_physical_tree_it_wrote_to()
    {
        const string treeId = "prepared-dispatch-report";
        var (grain, shard0, shard1, batch) = CreateTwoShardPreparedDispatch(treeId);

        var report = await DispatchPreparedAsync(grain, batch);

        Assert.That(report, Is.Not.Null);
        Assert.That(report!.PhysicalTreeId, Is.EqualTo(treeId));
        Assert.That(report.Stamps.Keys, Is.EquivalentTo(batch.Select(e => e.Key)), "both shards' stamps are merged");
        Assert.That(report.Stamps.Values, Has.All.EqualTo((HybridLogicalClock?)PreparedStamp));
        await shard0.DidNotReceiveWithAnyArgs().SetManyAsync(default!);
        await shard1.DidNotReceiveWithAnyArgs().SetManyAsync(default!);
    }

    [Test]
    public async Task A_dispatch_outside_a_saga_prepare_writes_the_batch_and_reports_nothing()
    {
        var (grain, shard0, shard1, batch) = CreateTwoShardPreparedDispatch("prepared-dispatch-plain");

        Assert.That(await grain.SetManyPreparedAsync(batch), Is.Null);
        await shard0.Received(1).SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>());
        await shard1.Received(1).SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>());
        await shard0.DidNotReceiveWithAnyArgs().SetManyPreparedAsync(default!);
    }

    [Test]
    public async Task A_shard_that_predates_the_report_takes_the_plain_batch_and_nothing_is_reported()
    {
        var (grain, shard0, shard1, batch) = CreateTwoShardPreparedDispatch("prepared-dispatch-old-shard");
        shard0.SetManyPreparedAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>())
            .ThrowsAsync(new TypeLoadException(WalAppendFenceMethodProbe.UnresolvedAliasPrefix + " 'ol.shard.setmanyprepared'"));

        var report = await DispatchPreparedAsync(grain, batch);

        Assert.That(report, Is.Null, "a shard on an older silo cannot report, so the saga reads the stamps back");
        await shard0.Received(1).SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>());
    }

    [Test]
    public async Task A_batch_re_dispatched_after_stale_routing_reports_nothing()
    {
        // The first dispatch may have bucketed keys on shards the second no longer
        // reaches, where the report cannot see them.
        var (grain, shard0, _, batch) = CreateTwoShardPreparedDispatch("prepared-dispatch-stale");
        shard0.SetManyPreparedAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>())
            .Returns(
                _ => Task.FromException<Dictionary<string, HybridLogicalClock?>?>(new StaleShardRoutingException(0, -1, -1)),
                ci => Task.FromResult<Dictionary<string, HybridLogicalClock?>?>(
                    ((List<KeyValuePair<string, byte[]>>)ci[0]).ToDictionary(e => e.Key, _ => (HybridLogicalClock?)PreparedStamp)));

        var report = await DispatchPreparedAsync(grain, batch);

        Assert.That(report, Is.Null);
    }

    [Test]
    public async Task A_shard_call_retried_after_an_activation_timeout_reports_nothing()
    {
        // The attempt before the retry may have applied some keys the retry does
        // not report.
        var (grain, shard0, _, batch) = CreateTwoShardPreparedDispatch("prepared-dispatch-shard-retry");
        shard0.SetManyPreparedAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>())
            .Returns(
                _ => Task.FromException<Dictionary<string, HybridLogicalClock?>?>(new ShardActivationTimeoutException("seed timed out")),
                ci => Task.FromResult<Dictionary<string, HybridLogicalClock?>?>(
                    ((List<KeyValuePair<string, byte[]>>)ci[0]).ToDictionary(e => e.Key, _ => (HybridLogicalClock?)PreparedStamp)));

        var report = await DispatchPreparedAsync(grain, batch);

        Assert.That(report, Is.Null);
        await shard0.Received(1).SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>());
    }
}
