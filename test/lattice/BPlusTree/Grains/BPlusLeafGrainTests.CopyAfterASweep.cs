using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A shard gives a key away while batches are open on it. A batch that is decided by then is settled in the new shard first, and the row is copied
/// after it. The row must neither be added to the batch's value nor take its change for one that was deleted (issue #7131).
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// The counter holds 8. A batch adds 2: p prepared, q decided, e ended. Another writes the plain value 4: v, u, f. a adds 1, w writes 16, d deletes, all
    /// directly, and D deletes for the other cluster. | is the sweep of the open batches, and > the copy of the row.
    /// </summary>
    [Test]
    public Task A_row_that_is_copied_after_a_decided_batch_was_settled_reads_as_in_the_old_shard(
        [Values("pdaq|>e", "pdq|>e", "pdq|e>", "pd|>qe", "pwq|>e", "pwaq|>e", "paq|>e", "pq|>e", "vu|>f", "pqevu|>f", "pqvu|>ef", "pvu|>fqe", "pvuq|>ef", "vdu|>f")] string order,
        [Values] bool opensAgain) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m", isResize: false);
        if (opensAgain)
            Crash(from, to);

        long? expected = order switch
        {
            "pdaq|>e" => 3, "pdq|>e" or "pdq|e>" or "pd|>qe" => 2, "pwq|>e" => 18, "pwaq|>e" => 19, "paq|>e" => 11, "pq|>e" => 10, "pvu|>fqe" => 6, "vdu|>f" => null, _ => 4,
        };
        Assert.That((await AmountAsync(from, "m"), await AmountAsync(to, "m")), Is.EqualTo((expected, expected)), "the old shard and the new one");
    });

    /// <summary>
    /// The copy is made while two batches are open, both end in their order, and then the key is deleted. The first one's change was in the counter that the
    /// second one's plain value has replaced, and the delete removes that value. An opening reads the ends after the delete, for they are in another part of the log.
    /// </summary>
    [Test]
    public Task A_key_that_is_deleted_after_its_copy_stays_deleted(
        [Values("pv|>qeufd", "pv|>quefd", "p|>vqeufd", "pq|>evufd", "p|>qed", "v|>ufd", "pv|>qeufD", "p|>vqeufD")] string order,
        [Values] bool isResize, [Values("m", "m11k")] string key, [Values("stays open", "opens again", "opens before the delete")] string how) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, key, isResize, opensBeforeDelete: how == "opens before the delete");
        Assert.That(await AmountAsync(to, key), Is.Null, "at once");
        if (isResize)
            Assert.That(await AmountAsync(from, key), Is.Null, "the source");
        Assert.That(FoldOf(to.Wal, key, clusterId: null), Is.Null, "a backup of the copy's whole log");
        for (var i = 0; i < 2 && how != "stays open"; i++)
        {
            Crash(from, to);
            Assert.That(await AmountAsync(to, key), Is.Null, $"opening {i + 1}");
        }
    });

    private static void Crash(params StoryShard[] shards)
    {
        foreach (var leaf in shards.SelectMany(static shard => shard.Leaves.Values).ToArray())
            leaf.Crash();
    }

    private static async Task<long?> AmountAsync(StoryShard shard, string key) =>
        await shard.Root.GetAsync(key) is { } value ? ((GCounter)CrdtShape.ForGCounter().DeserializeState(value)).Value : null;

    /// <summary>Two shard roots, the real sweep, and a real page of rows. What is written directly after the sweep is passed on by a resize, and goes to the new shard after a move.</summary>
    private static async Task<(StoryShard From, StoryShard To)> CopyBesideBatchesAsync(string order, string key, bool isResize, bool opensBeforeDelete = false)
    {
        var (from, to) = (new StoryShard(maxLeafKeys: 64), new StoryShard(maxLeafKeys: 64));
        foreach (var shard in new[] { from, to })
        {
            await shard.OpenRootAsync();
            await shard.Root.SetAsync("a", [1]);
        }

        var isSwept = false;
        await AddAsync("r8", 8);
        var batches = new Dictionary<char, StoryBatch>();
        foreach (var step in order)
        {
            switch (step)
            {
                case 'p':
                    await PrepareAsync("qe", new(1) { Values = { [key] = GCounterState(("r8", 8), ("r2", 2)) }, Changes = { [key] = (GCounterDeltaBytes("r2", 2), LatticeMergeMode.GCounter) } });
                    break;
                case 'v':
                    await PrepareAsync("uf", new(2) { Values = { [key] = GCounterState(("r4", 4)) } });
                    break;
                case 'q' or 'u':
                    await from.DecideAsync(batches[step], committed: true);
                    await to.DecideAsync(batches[step], committed: true);
                    break;
                case 'e' or 'f':
                    await from.EndAsync(batches[step], logs: true);
                    if (isSwept)
                        await to.EndAsync(batches[step], logs: true);
                    break;
                case 'a':
                    await AddAsync("r1", 1);
                    break;
                case 'w':
                    await from.Root.SetAsync(key, GCounterState(("r16", 16)));
                    break;
                case 'd' or 'D':
                    if (opensBeforeDelete)
                        Crash(from, to);
                    using (LatticeOriginContext.With(step == 'D' ? "west" : null))
                        await (isSwept && !isResize ? to : from).Root.DeleteAsync(key);
                    if (isSwept && isResize)
                        await SendRowAsync();
                    break;
                case '|':
                    isSwept = true;
                    var grains = Substitute.For<IGrainFactory>();
                    grains.GetGrain<IBPlusLeafGrain>(Arg.Any<GrainId>()).Returns(call => from.LeafOf(call.ArgAt<GrainId>(0)).Grain);
                    grains.GetGrain<ITxRegistryGrain>(Arg.Any<string>()).Returns(from.Registry);
                    await PreparedBucketSweep.RunAsync(grains, MaterialiserTreeId, (await from.Root.GetLeftmostLeafIdAsync())!.Value, to.Root, [0], 1, new(), carryOriginalStamps: true);
                    break;
                case '>' when isResize:
                    await SendRowAsync();
                    break;
                default:
                    var batch = new CopyBatch(100);
                    var page = await from.Leaves.Values.Single().Grain.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), [0], 1);
                    foreach (var (moved, row) in page.Delta.Entries)
                        batch.Add(moved, row, page.Delta);
                    await batch.SendAsync(rows => to.Root.MergeManyAsync(rows, isCrossShardMigration: true));
                    break;
            }
        }

        return (from, to);

        Task AddAsync(string replica, int amount) => from.Root.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes(replica, amount));

        // After the sweep a prepare is passed on as well.
        async Task PrepareAsync(string steps, StoryBatch batch)
        {
            Assert.That(await from.PrepareAsync(batch), Is.True);
            if (isSwept)
                Assert.That(await to.PrepareAsync(batch), Is.True);
            foreach (var step in steps)
                batches[step] = batch;
        }

        async Task SendRowAsync()
        {
            using var join = LatticeCrdtJoinMergeContext.BeginScope();
            await CopyBatch.SendAsync((await from.Leaves.Values.Single().Grain.GetRawEntryAsync(key))!.Value, rows => to.Root.MergeManyAsync(rows));
        }
    }
}
