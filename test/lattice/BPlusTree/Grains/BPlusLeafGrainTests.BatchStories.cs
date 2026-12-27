using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// Changes, batches, deletes, snapshots and stops in a random order, and the end of a batch comes more than once. One
    /// call follows the other, so what the counter has to hold is always known. With these seeds a change that was deleted
    /// came back (issue #7141).
    /// </summary>
    [Test]
    public async Task A_counter_holds_what_was_added_since_its_last_delete_in_any_order_of_events(
        [Values(42, 93, 103, 140)] int seed, [Values("declared", "undeclared", "no list")] string tree, [Values(0, 1)] int rangeIn, [Values] bool rarely)
    {
        var random = new Random(seed * 7919 + rangeIn);
        var it = tree == "no list" ? new DeletedBatchLeaf(LatticeMergeMode.GCounter, true, rangeIn, seed % 2) { Cap = 0, WritesRowRarely = rarely }
            : new DeletedBatchLeaf(LatticeMergeMode.GCounter, true, rangeIn, seed % 2) { Undeclared = tree == "undeclared", WritesRowRarely = rarely };
        await it.OpenAsync();
        var story = new List<string>();
        var holds = new HashSet<int>();
        var open = new List<(Guid Batch, int Amount, (byte[] Value, byte[] Delta) Staged)>();
        var ended = new List<(Guid Batch, int Amount, (byte[] Value, byte[] Delta) Staged)>();
        var next = 1;
        var before = await it.Leaf.Grain.GetClockAsync();
        async Task CheckAsync(string when)
        {
            var sum = holds.Sum();
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(sum == 0 ? null : (int?)sum), $"{when}: {string.Join(", ", story)}");
        }

        for (var step = 0; step < 14; step++)
        {
            var clock = await it.Leaf.Grain.GetClockAsync();
            switch (random.Next(13))
            {
                case 0 or 1:
                    story.Add($"change {next}");
                    await it.WriteAsync(it.Key, next);
                    holds.Add(next);
                    next *= 2;
                    break;
                case 2 or 3:
                    story.Add($"prepare {next}");
                    var staged = await StageAsync(it, next);
                    open.Add((Guid.NewGuid(), next, staged));
                    await PrepareAsync(it, open[^1].Batch, staged);
                    next *= 2;
                    break;
                case 4 or 5 when open.Count > 0:
                    var i = random.Next(open.Count);
                    story.Add($"end {open[i].Amount}");
                    if (random.Next(3) == 0)
                        await it.CommitAsync(open[i].Batch);
                    else
                        await EndAsync(it, open[i].Batch, open[i].Staged);
                    holds.Add(open[i].Amount);
                    ended.Add(open[i]);
                    open.RemoveAt(i);
                    break;
                case 6 or 7 when ended.Count > 0:
                    var again = ended[random.Next(ended.Count)];
                    story.Add($"end {again.Amount} again");
                    await EndAsync(it, again.Batch, again.Staged);
                    break;
                case 8:
                    story.Add("delete");
                    await it.Leaf.Grain.DeleteAsync(it.Key);
                    holds.Clear();
                    break;
                case 9:
                    var early = random.Next(2) == 0;
                    story.Add(early ? "range delete stamped before the last step" : "range delete");
                    RangeDeleteResult deleted;
                    using (LatticeHlcOverrideContext.With(early ? HybridLogicalClock.Tick(before) : null))
                        deleted = await it.Leaf.Grain.DeleteRangeAsync(it.RangeStart, it.Neighbour + "\0");
                    foreach (var key in deleted.NewerCrdtKeys ?? [])
                        await it.Leaf.Grain.DeleteAsync(key);
                    holds.Clear();
                    break;
                case 10:
                    story.Add("snapshot");
                    await StoreSnapshotAsync(it);
                    break;
                case 11:
                    story.Add("opens");
                    it.Leaf.Crash();
                    await it.Leaf.ActivateAsync();
                    break;
                case 12:
                    story.Add("reads on");
                    await it.Leaf.Grain.DriveStarvedCheckpointAsync();
                    break;
            }

            before = clock;
            await CheckAsync("open leaf");
        }

        await it.PadAsync();
        foreach (var way in new[] { "reads on", "opens from the log", "opens from a snapshot" })
        {
            await ReadAfterAsync(it, way, it.Key);
            await CheckAsync(way);
            foreach (var one in ended)
                await EndAsync(it, one.Batch, one.Staged);
            await CheckAsync(way + ", all ends again");
        }
    }
}