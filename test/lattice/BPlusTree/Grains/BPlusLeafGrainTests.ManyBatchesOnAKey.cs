using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Very many batches and changes of one key stand in the part of the log that is read again. No change and no batch may have to look at all the others (issue #7131).
/// The tests count what is allocated, which does not depend on how busy the machine is: of ten times as much of both, ten times as much work is right, and a hundred
/// times as much is what growing with the product would be.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const int MostForTenTimesAsMuch = 30;

    [Test]
    public async Task A_backup_of_a_key_with_many_batches_costs_as_much_as_its_log_is_long([Values] bool haveEnded)
    {
        // Once before, for what is made only once.
        await CostAsync(5, 50);

        Assert.That(await CostAsync(200, 2_000), Is.LessThan(MostForTenTimesAsMuch * await CostAsync(20, 200)));

        async Task<double> CostAsync(int batches, int changes)
        {
            var it = await LeafWithManyBatchesOnAKeyAsync(batches, changes, haveEnded);
            var before = GC.GetTotalAllocatedBytes(precise: true);
            var held = FoldOf(it.Leaf.Wal, it.Key, clusterId: null);
            var cost = GC.GetTotalAllocatedBytes(precise: true) - before;
            Assert.That(it.Decode(held!), Is.EqualTo(255 | (haveEnded ? 0 : 256)));
            return cost;
        }
    }

    [Test]
    public async Task An_opening_with_many_batches_of_one_key_costs_as_much_as_its_log_is_long()
    {
        await CostAsync(5, 50);

        Assert.That(await CostAsync(200, 2_000), Is.LessThan(MostForTenTimesAsMuch * await CostAsync(20, 200)));

        static async Task<double> CostAsync(int batches, int changes)
        {
            var it = await LeafWithManyBatchesOnAKeyAsync(batches, changes, haveEnded: true);
            it.Leaf.Crash();
            var before = GC.GetTotalAllocatedBytes(precise: true);
            await it.Leaf.ActivateAsync();
            var cost = GC.GetTotalAllocatedBytes(precise: true) - before;
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(255));
            return cost;
        }
    }

    /// <summary>The changes are kept for the batch beside what they add up to. That may not cost as much as adding them up.</summary>
    [Test]
    public async Task A_backup_beside_one_batch_costs_hardly_more_than_without_it()
    {
        await CostAsync(1);

        Assert.That(await CostAsync(1), Is.LessThan(1.25 * await CostAsync(0)));

        static async Task<double> CostAsync(int batches)
        {
            var it = await LeafWithManyBatchesOnAKeyAsync(batches, 2_000, haveEnded: true);
            var before = GC.GetTotalAllocatedBytes(precise: true);
            FoldOf(it.Leaf.Wal, it.Key, clusterId: null);
            return GC.GetTotalAllocatedBytes(precise: true) - before;
        }
    }

    /// <summary>Most trees have neither counters nor batches. Their records are only stored, so no object is made for each.</summary>
    [Test]
    public async Task A_backup_of_plain_values_makes_no_object_for_each_record()
    {
        const int records = 4_000;
        await CostAsync(records);

        Assert.That(await CostAsync(2 * records) - await CostAsync(records), Is.LessThan(16 * records));

        static async Task<double> CostAsync(int records)
        {
            var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
            await it.OpenAsync();
            for (var i = 0; i < records; i++)
                await it.Leaf.Grain.SetAsync(it.Key, [1, 2, 3]);
            var before = GC.GetTotalAllocatedBytes(precise: true);
            FoldOf(it.Leaf.Wal, it.Key, clusterId: null);
            return GC.GetTotalAllocatedBytes(precise: true) - before;
        }
    }

    /// <summary>A snapshot of a leaf that has settled a change describes each open batch of the key.</summary>
    [Test]
    public async Task A_snapshot_beside_many_batches_of_one_key_costs_as_much_as_there_are()
    {
        await CostAsync(10);

        Assert.That(await CostAsync(1_000), Is.LessThan(MostForTenTimesAsMuch * await CostAsync(100)));

        static async Task<double> CostAsync(int batches)
        {
            var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
            await it.OpenAsync();
            for (var i = 0; i < batches; i++)
                await StageWholeCounterAsync(it, Guid.NewGuid(), 4);
            var settled = Guid.NewGuid();
            await StageOnAsync(it.Leaf.Grain, settled, 1, it.Key);
            await it.CommitAsync(settled);
            var before = GC.GetTotalAllocatedBytes(precise: true);
            await it.Leaf.Grain.DriveStarvedCheckpointAsync();
            await it.Leaf.Grain.CaptureSnapshotAsync();
            var cost = GC.GetTotalAllocatedBytes(precise: true) - before;
            Assert.That(it.Leaf.Stored, Is.Not.Null);
            return cost;
        }
    }

    /// <summary>
    /// A write asks what has become of the batches that it would come after. It does so once for all of them, applies those that are decided, and asks nothing if none is open on its key.
    /// </summary>
    [Test]
    public Task A_write_asks_once_for_all_the_batches_on_its_key([Values(0, 1, 200)] int count, [Values("an increase", "a delete", "a value")] string write) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 1024);
        await shard.OpenRootAsync();
        await shard.Root.SetAsync("m11k", GCounterState(("r8", 8)));
        // Without one on the key there are five on others.
        for (var i = 0; i < (count == 0 ? 5 : count); i++)
        {
            var key = count == 0 ? $"m12k{i}" : "m11k";
            StoryBatch batch = write == "an increase" ? new(1) { Values = { [key] = [] }, Deletes = { key } }
                : new(1) { Values = { [key] = GCounterState(("r1", 1)) }, Changes = { [key] = (GCounterDeltaBytes("r1", 1), LatticeMergeMode.GCounter) } };
            Assert.That(await shard.PrepareAsync(batch), Is.True);
        }

        List<string> asked = [];
        shard.OnRegistryAsked = asked.Add;

        await (write switch
        {
            "an increase" => shard.Root.ApplyCrdtDeltaAsync("m11k", LatticeMergeMode.GCounter, GCounterDeltaBytes("r4", 4)),
            "a delete" => shard.Root.DeleteAsync("m11k"),
            _ => shard.Root.SetAsync("m11k", "plain"u8.ToArray()),
        });

        Assert.That(asked, Has.Count.EqualTo(count > 0 ? 1 : 0));
    });

    /// <summary>The key held 256. All batches delete it, and the changes come after them.</summary>
    private static async Task<DeletedBatchLeaf> LeafWithManyBatchesOnAKeyAsync(int batches, int changes, bool haveEnded)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 256);
        for (var i = 0; i < batches; i++)
        {
            var batch = Guid.NewGuid();
            await StageDeleteAsync(it, batch, it.Key);
            if (haveEnded)
                await it.CommitAsync(batch);
        }

        for (var i = 0; i < changes; i++)
            await it.WriteAsync(it.Key, 1 << (i % 8));
        await it.PadAsync();
        return it;
    }

    /// <summary>
    /// A backup keeps many changes of a key as their sum. Dozens of changes and batches that are open across each other, in 40 orders drawn from a fixed seed: it makes no
    /// difference from how many changes on they are summed up.
    /// </summary>
    [Test]
    public async Task A_backup_that_sums_up_changes_shows_what_one_shows_that_keeps_them_all([Range(0, 39)] int seed)
    {
        var draw = new Random(seed);
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, seed % 2) { Undeclared = true };
        await it.OpenAsync();
        List<Guid> open = [];
        for (var i = 0; i < 80; i++)
        {
            var batch = Guid.NewGuid();
            switch (draw.Next(10))
            {
                case 0:
                    await StageDeleteAsync(it, batch, it.Key);
                    open.Add(batch);
                    break;
                case 1:
                    await StageWholeCounterAsync(it, batch, 1_000 + i);
                    open.Add(batch);
                    break;
                case 2:
                    await StageOnAsync(it.Leaf.Grain, batch, 2_000 + i, it.Key);
                    open.Add(batch);
                    break;
                case 3 or 4 when open.Count > 0:
                    var ends = open[draw.Next(open.Count)];
                    open.Remove(ends);
                    await it.CommitAsync(ends);
                    break;
                case 5 when draw.Next(4) == 0:
                    await it.Leaf.Grain.DeleteAsync(it.Key);
                    break;
                default:
                    await it.WriteAsync(it.Key, 1 + i);
                    break;
            }
        }

        var all = Fold(int.MaxValue);
        Assert.That(new[] { 1, 2, 5, 20 }.Select(Fold), Is.All.EqualTo(all));
        Assert.That(Shown(await it.Leaf.Grain.GetAsync(it.Key)), Is.EqualTo(all), "the leaf");

        string Fold(int summedFrom) => Shown(FoldOf(it.Leaf.Wal, it.Key, clusterId: null, summedFrom: summedFrom));

        static string Shown(byte[]? value) => value is null ? "nothing"
            : string.Join(' ', ((GCounter)CrdtShape.ForGCounter().DeserializeState(value)).Increments.OrderBy(static one => one.Key, StringComparer.Ordinal).Select(static one => $"{one.Key}={one.Value}"));
    }
}
