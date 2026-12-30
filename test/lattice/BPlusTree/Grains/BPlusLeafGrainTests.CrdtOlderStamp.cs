using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A CRDT change whose stamp is not above its row's. The folded state used to be computed and then
/// dropped, because the row's old bytes won by their stamp.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static HybridLogicalClock OlderStampAt(long ticks) => new() { WallClockTicks = ticks, Counter = 0 };

    private static byte[] OlderStampDelta(string replica, long total) =>
        JsonLatticeSerializer<GCounterDelta>.Default.Serialize(
            new GCounterDelta { Increments = new Dictionary<string, long> { [replica] = total } });

    private static long OlderStampValue(byte[]? bytes) =>
        bytes is null ? 0 : JsonLatticeSerializer<GCounter>.Default.Deserialize(bytes).Value;

    private static async Task ApplyAtAsync(BPlusLeafGrain grain, HybridLogicalClock stamp, string replica, long total, bool batched, long expiresAtTicks = 0)
    {
        using (LatticeHlcOverrideContext.With(stamp))
        {
            if (batched)
                await grain.ApplyCrdtDeltaManyAsync([new("k", OlderStampDelta(replica, total))], LatticeMergeMode.GCounter);
            else
                await grain.ApplyCrdtDeltaAsync("k", LatticeMergeMode.GCounter, OlderStampDelta(replica, total), expiresAtTicks);
        }
    }

    [Test]
    public async Task CrdtApply_keeps_a_change_stamped_at_or_below_its_row([Values] bool batched, [Values(10L, 20L)] long stamp)
    {
        var writer = new FakeCommitLogWriter();
        var grain = CreateCrdtGrain(commitLog: writer);
        await ApplyAtAsync(grain, OlderStampAt(20), "b", 3, batched);

        await ApplyAtAsync(grain, OlderStampAt(stamp), "a", 5, batched);

        Assert.That(OlderStampValue(await grain.GetAsync("k")), Is.EqualTo(8));
        Assert.That(await grain.GetClockAsync(), Is.EqualTo((await grain.GetRawEntryAsync("k"))!.Value.Timestamp), "the next local write is stamped above the raised one");

        // An opening leaf folds the same records and must end up with the same state.
        var reopened = CreateCrdtGrain();
        foreach (var record in writer.Appended)
            ((ILeafProjection)reopened).Apply(WalRecordConverter.FromWalRecord(record));
        Assert.That(OlderStampValue(await reopened.GetAsync("k")), Is.EqualTo(8));
    }

    [Test]
    public async Task CrdtApply_keeps_a_local_change_on_a_row_merged_in_from_a_faster_clock()
    {
        var grain = CreateCrdtGrain();
        var counter = new GCounter();
        counter.Increment("b", 3);
        await grain.MergeManyAsync(new Dictionary<string, LwwValue<byte[]>>
        {
            ["k"] = LwwValue<byte[]>.Create(
                JsonLatticeSerializer<GCounter>.Default.Serialize(counter), OlderStampAt(DateTimeOffset.UtcNow.AddMinutes(1).Ticks)),
        });

        await grain.ApplyCrdtDeltaAsync("k", LatticeMergeMode.GCounter, OlderStampDelta("a", 5));

        Assert.That(OlderStampValue(await grain.GetAsync("k")), Is.EqualTo(8));
    }

    [Test]
    public async Task CrdtApply_on_a_deleted_row_shows_the_same_after_an_opening([Values] bool batched)
    {
        var writer = new FakeCommitLogWriter();
        var grain = CreateCrdtGrain(commitLog: writer);
        await ApplyAtAsync(grain, OlderStampAt(10), "b", 3, batched);
        using (LatticeHlcOverrideContext.With(OlderStampAt(20)))
            await grain.DeleteAsync("k");

        await ApplyAtAsync(grain, OlderStampAt(15), "a", 5, batched);

        var reopened = CreateCrdtGrain();
        foreach (var record in writer.Appended)
            ((ILeafProjection)reopened).Apply(WalRecordConverter.FromWalRecord(record));
        Assert.That(
            (OlderStampValue(await grain.GetAsync("k")), OlderStampValue(await reopened.GetAsync("k"))),
            Is.EqualTo((5L, 5L)));
    }

    // d the key is deleted at 20, p a plain value is written at 20, c another change is made at 30.
    [TestCase("d", 15, 0)]
    [TestCase("d", 20, 0, Description = "the delete wins a draw, as it does over a row")]
    [TestCase("d", 25, 5)]
    [TestCase("dc", 15, 3)]
    [TestCase("dc", 25, 8)]
    [TestCase("p", 15, 100)]
    [TestCase("pc", 15, 103)]
    [TestCase("pc", 25, 108)]
    [TestCase("c", 15, 8, Description = "nothing has replaced the row")]
    public async Task CrdtApply_does_not_add_another_clusters_change_from_before_the_delete_or_value_it_meets(string before, long madeAt, long expected)
    {
        Assert.That((await RunAsync(batched: false), await RunAsync(batched: true)), Is.EqualTo(((expected, expected), (expected, expected))));

        async Task<(long, long)> RunAsync(bool batched)
        {
            var writer = new FakeCommitLogWriter();
            var grain = CreateCrdtGrain(commitLog: writer);
            await ApplyAtAsync(grain, OlderStampAt(10), "b", 0, batched: false);
            foreach (var step in before)
            {
                using (LatticeHlcOverrideContext.With(OlderStampAt(20)))
                {
                    if (step == 'd')
                        await grain.DeleteAsync("k");
                    else if (step == 'p')
                        await grain.SetAsync("k", JsonLatticeSerializer<GCounter>.Default.Serialize(new GCounter { Increments = { ["plain"] = 100 } }));
                }

                if (step == 'c')
                    await ApplyAtAsync(grain, OlderStampAt(30), "b", 3, batched: false);
            }

            using (LatticeOriginContext.With("elsewhere"))
                await ApplyAtAsync(grain, OlderStampAt(madeAt), "a", 5, batched);

            var reopened = CreateCrdtGrain();
            foreach (var record in writer.Appended)
                ((ILeafProjection)reopened).Apply(WalRecordConverter.FromWalRecord(record));
            return (OlderStampValue(await grain.GetAsync("k")), OlderStampValue(await reopened.GetAsync("k")));
        }
    }

    [TestCase("here", 5, Description = "it was made just now, only its stamp is older")]
    [TestCase("elsewhere", 0)]
    public async Task CrdtApply_drops_an_older_change_only_if_it_names_another_cluster(string origin, long expected)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { ClusterId = "here" };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 3);
        var madeAt = (await it.Leaf.Grain.GetRawEntryAsync(it.Key))!.Value.Timestamp;
        await it.DeleteAsync();

        using (LatticeOriginContext.With(origin))
        using (LatticeHlcOverrideContext.With(madeAt))
            await it.Leaf.Grain.ApplyCrdtDeltaAsync(it.Key, LatticeMergeMode.GCounter, OlderStampDelta("a", 5));

        Assert.That(OlderStampValue(await it.Leaf.Grain.GetAsync(it.Key)), Is.EqualTo(expected));
    }

    /// <summary>
    /// The other cluster goes by the stamps, so a change that was made on its delete must have the newer one, also where the clock is behind.
    /// </summary>
    [Test]
    public async Task CrdtApply_on_a_delete_from_a_cluster_whose_clock_is_ahead_gets_a_newer_stamp_than_the_delete(
        [Values("reads on", "opens from the log", "opens from a snapshot", "moves to another leaf")] string how, [Values] bool hadRow, [Values] bool batched)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { ClusterId = "here", WritesInBatches = batched };
        await it.OpenAsync();
        if (hadRow)
            await it.WriteAsync(it.Key, 3);
        var deletedAt = new HybridLogicalClock { WallClockTicks = DateTimeOffset.UtcNow.AddMinutes(1).Ticks };
        var deletes = Guid.NewGuid();
        using (LatticeOriginContext.With("elsewhere"))
        using (LatticeHlcOverrideContext.With(deletedAt))
            await StageDeleteAsync(it, deletes);
        await it.CommitAsync(deletes);
        if (how == "moves to another leaf")
        {
            var row = LwwValue<byte[]>.Tombstone((await it.Leaf.Grain.GetRawEntryAsync(it.Key))!.Value.Timestamp) with { OriginClusterId = "elsewhere" };
            it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { ClusterId = "here", WritesInBatches = batched };
            await it.OpenAsync();
            await it.Leaf.Grain.MergeManyAsync(new Dictionary<string, LwwValue<byte[]>> { [it.Key] = row }, isCrossShardMigration: true);
        }
        else
        {
            await ReadAfterAsync(it, how, it.Key);
        }

        await it.WriteAsync(it.Key, 5);

        var change = it.Leaf.Wal.SelectMany(static log => log.Records).Last(record => record.Key == it.Key && record.Delta is not null);
        Assert.That(change.Timestamp, Is.GreaterThan(deletedAt));
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(5));
    }

    /// <summary>
    /// A shard's copy says that the key was deleted, and a batch's change that was prepared after that has ended here before the copy came. The leaf puts the
    /// copy above its row then, and notes a newer stamp for the delete than it has. Another cluster goes by the true one.
    /// </summary>
    [Test]
    public async Task CrdtApply_goes_by_the_true_stamp_of_a_copied_delete(
        [Values(-5, 5)] int madeAfterTheDelete, [Values("a delete", "a plain value")] string copied,
        [Values("stays open", "opens from the log", "opens from a snapshot", "opens from a snapshot twice")] string how)
    {
        var (it, deletedAt) = await LeafOfANewShardAsync(undeclared: false, aheadBy: 0);
        var had = copied == "a delete" ? 8 : 24;
        var batch = Guid.NewGuid();
        await PassOnChangeOfPeerAsync(it, batch, Later(deletedAt, 10), 8);
        await EndOfPeersBatchAsync(it, batch);
        if (copied == "a delete")
            await CopyFromOldShardAsync(it, LwwValue<byte[]>.Tombstone(deletedAt), deletedUpTo: null, batch);
        else
            await CopyFromOldShardAsync(it, LwwValue<byte[]>.Create(GCounterState(("v", 16)), deletedAt), deletedUpTo: deletedAt, batch);
        if (how.EndsWith("twice"))
            await ReadAfterAsync(it, how, it.Key);
        Assert.That(how == "stays open" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(had), "precondition");

        using (LatticeOriginContext.With("west"))
        using (LatticeHlcOverrideContext.With(Later(deletedAt, madeAfterTheDelete)))
            await it.Leaf.Grain.ApplyCrdtDeltaAsync(it.Key, LatticeMergeMode.GCounter, GCounterDeltaBytes("west", 5));

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(madeAfterTheDelete > 0 ? had + 5 : had));
    }

    /// <summary>The true stamp of a copied delete is not that of a later delete made here.</summary>
    [Test]
    public async Task CrdtApply_goes_by_a_later_delete_and_not_by_the_true_stamp_of_the_copied_one()
    {
        var (it, deletedAt) = await LeafOfANewShardAsync(undeclared: false, aheadBy: 0);
        var batch = Guid.NewGuid();
        await PassOnChangeOfPeerAsync(it, batch, Later(deletedAt, 10), 8);
        await EndOfPeersBatchAsync(it, batch);
        await CopyFromOldShardAsync(it, LwwValue<byte[]>.Tombstone(deletedAt), deletedUpTo: null, batch);
        await it.Leaf.Grain.DeleteAsync(it.Key);

        using (LatticeOriginContext.With("west"))
        using (LatticeHlcOverrideContext.With(Later(deletedAt, 5)))
            await it.Leaf.Grain.ApplyCrdtDeltaAsync(it.Key, LatticeMergeMode.GCounter, GCounterDeltaBytes("west", 5));

        Assert.That(await it.ReadAsync(it.Key), Is.Null);
    }

    /// <summary>A snapshot says a true stamp for a delete that is no longer the newest. It counts for nothing.</summary>
    [Test]
    public async Task CrdtApply_goes_by_the_newest_delete_if_a_snapshot_names_an_older_one([Values] bool isNamedForTheNewest)
    {
        var (it, deletedAt) = await LeafOfANewShardAsync(undeclared: false, aheadBy: 0);
        await CopyFromOldShardAsync(it, LwwValue<byte[]>.Tombstone(deletedAt), deletedUpTo: null);
        await it.PadAsync();
        await StoreSnapshotAsync(it);
        it.Leaf.Stored!.ReplacedAt = new() { [it.Key] = [isNamedForTheNewest ? deletedAt : Later(deletedAt, -5), Later(deletedAt, -20)] };
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();

        using (LatticeOriginContext.With("west"))
        using (LatticeHlcOverrideContext.With(Later(deletedAt, -10)))
            await it.Leaf.Grain.ApplyCrdtDeltaAsync(it.Key, LatticeMergeMode.GCounter, GCounterDeltaBytes("west", 5));

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(isNamedForTheNewest ? 5 : null));
    }

    [TestCase(false, 0, Description = "what the delete meets when it ends is all older")]
    [TestCase(true, 8, Description = "made after the delete, it keeps the row, as before (issue #7192)")]
    public async Task CrdtApply_leaves_another_clusters_change_to_the_batchs_delete_that_is_still_open(bool madeAfterThePrepare, long expected)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 3);
        var madeAt = (await it.Leaf.Grain.GetRawEntryAsync(it.Key))!.Value.Timestamp;
        var deletes = Guid.NewGuid();
        await StageDeleteAsync(it, deletes);
        if (madeAfterThePrepare)
            madeAt = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());

        using (LatticeOriginContext.With("elsewhere"))
        using (LatticeHlcOverrideContext.With(madeAt))
            await it.Leaf.Grain.ApplyCrdtDeltaAsync(it.Key, LatticeMergeMode.GCounter, OlderStampDelta("a", 5));
        await it.CommitAsync(deletes);
        var live = OlderStampValue(await it.Leaf.Grain.GetAsync(it.Key));
        await RebuildAsync(it);

        Assert.That((live, OlderStampValue(await it.Leaf.Grain.GetAsync(it.Key))), Is.EqualTo((expected, expected)));
    }

    [Test]
    public async Task CrdtApply_below_its_row_keeps_the_longer_lifetime()
    {
        var soon = DateTimeOffset.UtcNow.AddHours(1).Ticks;
        var late = DateTimeOffset.UtcNow.AddHours(2).Ticks;
        var grain = CreateCrdtGrain();
        await ApplyAtAsync(grain, OlderStampAt(20), "b", 3, batched: false, expiresAtTicks: late);

        await ApplyAtAsync(grain, OlderStampAt(10), "a", 5, batched: false, expiresAtTicks: soon);

        var row = await grain.GetRawEntryAsync("k");
        Assert.That((OlderStampValue(row!.Value.Value), row.Value.ExpiresAtTicks), Is.EqualTo((8L, late)));
    }
}
