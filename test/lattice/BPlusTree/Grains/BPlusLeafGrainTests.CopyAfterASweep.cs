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
    /// directly, and D deletes for the other cluster. c: the source passes on what it does from here on; | is the sweep of the open batches, g reads the row, and > sends it.
    /// A resize and a shard move do the same, and a move reads and sends once more at the end.
    /// </summary>
    [Test]
    public Task A_row_that_is_copied_after_a_decided_batch_was_settled_reads_as_in_the_old_shard(
        [Values("pdaq|>e", "pdq|>e", "pdq|e>", "pd|>qe", "pwq|>e", "pwaq|>e", "paq|>e", "pq|>e", "vu|>f", "pqevu|>f", "pqvu|>ef", "pvu|>fqe", "pvuq|>ef")] string order,
        [Values] bool isResize, [Values] bool opensAgain) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize);
        if (opensAgain)
            Crash(from, to);

        long? expected = order switch
        {
            "pdaq|>e" => 3, "pdq|>e" or "pdq|e>" or "pd|>qe" => 2, "pwq|>e" => 18, "pwaq|>e" => 19, "paq|>e" => 11, "pq|>e" => 10, "pvu|>fqe" => 6, _ => 4,
        };
        Assert.That((await AmountAsync(from, "m11k"), await AmountAsync(to, "m11k")), Is.EqualTo((expected, expected)), "the source and the copy");
    });

    /// <summary>
    /// The copy is made while two batches are open, both end in their order, and then the key is deleted. The first one's change was in the counter that the
    /// second one's plain value has replaced, and the delete removes that value. An opening reads the ends after the delete, for they are in another part of the log.
    /// </summary>
    [Test]
    public Task A_key_that_is_deleted_after_its_copy_stays_deleted(
        [Values("pv|>qeufd", "pv|>quefd", "pc|>vqeufd", "pc|v>qeufd", "p|>qed", "v|>ufd", "pv|>qeufD", "pc|>vqeufD")] string order,
        [Values] bool isResize, [Values("m", "m11k")] string key, [Values("stays open", "opens again", "opens before the delete")] string how) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, key, isResize, opensBeforeDelete: how == "opens before the delete");
        await StaysAsync(from, to, key, null, opens: how != "stays open");
    });

    /// <summary>
    /// The same in a tree that declares a counter. The source passes the change on without its stamp, and the copy gives it one of its own. It ends before the
    /// key is deleted, and its end is read after the delete.
    /// </summary>
    [Test]
    public Task A_change_that_the_copy_has_stamped_does_not_come_back_after_a_delete(
        [Values("vcpqu|fegd>", "cv|gufp>qed", "cpq|egd>", "cp|qedg>")] string order, [Values] bool isResize, [Values("m", "m11k")] string key) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, key, isResize, LatticeMergeMode.GCounter);
        await StaysAsync(from, to, key, null, opens: true);
    });

    /// <summary>
    /// The tree declares a counter, and the source passes the change on as it is prepared. The value of a newer batch ends first and the change after it, and
    /// only then the row is copied. An opening finds the change in the copied row, and must not store what is left of it, its whole value, above that row.
    /// </summary>
    [Test]
    public Task A_batchs_value_in_a_copied_row_is_still_there_when_the_copy_opens(
        [Values("cpqvu|feg>", "cpqv|ufeg>", "cpqvu|fge>", "cpqvu|fg>e", "cpvq|ufeg>", "cpq|vufeg>")] string order,
        [Values] bool isResize, [Values("m", "m11k")] string key) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, key, isResize, LatticeMergeMode.GCounter);
        await StaysAsync(from, to, key, 6, opens: true);
    });

    /// <summary>
    /// Two batches add 2 and 32, and a third adds 4. The copy settles the first two before the row comes, and its own row gets the very stamp that the row has at
    /// the source. It is not the same row: the 8 that was there before is only in the one that is sent.
    /// </summary>
    [Test]
    public Task The_amount_before_the_batches_is_in_the_copy_although_its_row_has_the_same_stamp(
        [Values("cpvAq|geuf>", "cpvAq|gufe>", "cpvAqu|gef>")] string order, [Values] bool isResize, [Values] bool isDeclared) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, isDeclared ? LatticeMergeMode.LwwRegister : null, valueIsAChange: true);
        await StaysAsync(from, to, "m11k", 46, opens: true);
    });

    /// <summary>
    /// The key is deleted while a change of 4 is open that was made on the 8 before: the change counts, the 8 does not. The delete is passed on and names the change.
    /// The change is decided before the sweep, so the copy has it as one that is over, and more is added after the rows were read.
    /// </summary>
    [Test]
    public Task A_change_that_was_open_at_a_delete_and_is_decided_before_the_sweep_is_in_the_copy(
        [Values("vcdu|gpfqe>", "vcdu|gpqef>", "vcdu|gfpqe>", "vcdug|pfqe>", "vcdu|gaf>", "vcdu|gf>", "cvdu|gpfqe>")] string order,
        [Values] bool isResize, [Values("m", "m11k")] string key,
        [Values(null, LatticeMergeMode.GCounter, LatticeMergeMode.LwwRegister)] LatticeMergeMode? declared) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, key, isResize, declared, valueIsAChange: true);
        await StaysAsync(from, to, key, order.Contains('p') ? 6 : order.Contains('a') ? 5 : 4, opens: true);
    });

    private static async Task StaysAsync(StoryShard from, StoryShard to, string key, long? expected, bool opens)
    {
        Assert.That((await AmountAsync(from, key), await AmountAsync(to, key)), Is.EqualTo((expected, expected)), "at once: the source and the copy");
        Assert.That(FoldOf(to.Wal, key, clusterId: "here") is { } folded ? ((GCounter)CrdtShape.ForGCounter().DeserializeState(folded)).Value : (long?)null, Is.EqualTo(expected), "a backup of the copy's whole log");
        for (var i = 0; i < 2 && opens; i++)
        {
            Crash(from, to);
            Assert.That((await AmountAsync(from, key), await AmountAsync(to, key)), Is.EqualTo((expected, expected)), $"opening {i + 1}: the source and the copy");
        }
    }

    private static void Crash(params StoryShard[] shards)
    {
        foreach (var leaf in shards.SelectMany(static shard => shard.Leaves.Values).ToArray())
            leaf.Crash();
    }

    private static async Task<long?> AmountAsync(StoryShard shard, string key) =>
        await shard.Root.GetAsync(key) is { } value ? ((GCounter)CrdtShape.ForGCounter().DeserializeState(value)).Value : null;

    /// <summary>Two shard roots. What happens on the source once it passes on is passed on by the real code, and so are the sweep and the page of rows.</summary>
    private static async Task<(StoryShard From, StoryShard To)> CopyBesideBatchesAsync(
        string order, string key, bool isResize, LatticeMergeMode? declared = null, bool valueIsAChange = false, bool opensBeforeDelete = false)
    {
        const int slotCount = 64;
        int[] slots = [.. Enumerable.Range(0, slotCount)];
        var (from, to) = (new StoryShard(maxLeafKeys: 64, declared), new StoryShard(maxLeafKeys: 64, declared));
        from.CopiesTo(to);
        await to.OpenRootAsync();
        await from.OpenRootAsync();
        var (coordinator, target) = (from.ForCoordinator(), to.FromOutside());
        await AddAsync("r8", 8);
        var (passesOn, page) = (false, (Func<Task>?)null);
        var batches = new Dictionary<char, StoryBatch>();
        foreach (var step in isResize ? order : order + "g>")
        {
            if (step is 'c' or '|' && !passesOn)
            {
                passesOn = true;
                await (isResize ? from.Root.BeginShadowForwardAsync("copy", "resize", MaterialiserTreeId) : from.Root.BeginSplitAsync(1, slots, slotCount));
            }

            switch (step)
            {
                case 'p':
                    await PrepareAsync("qe", 2, isChange: true);
                    break;
                case 'v':
                    await PrepareAsync("uf", 4, valueIsAChange);
                    break;
                case 'A':
                    await PrepareAsync("xy", 32, isChange: true);
                    await from.DecideAsync(batches['x'], committed: true);
                    await EndAsync(batches['y']);
                    break;
                case 'q' or 'u':
                    await from.DecideAsync(batches[step], committed: true);
                    break;
                case 'e' or 'f':
                    await EndAsync(batches[step]);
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
                        await from.Root.DeleteAsync(key);
                    break;
                case '|':
                    await PreparedBucketSweep.RunAsync(coordinator, MaterialiserTreeId, (await from.Root.GetLeftmostLeafIdAsync())!.Value, target, slots, slotCount, new(), carryOriginalStamps: true);
                    break;
                case 'g':
                    page = await ReadAsync();
                    break;
                case '>':
                    await (page ?? await ReadAsync())();
                    page = null;
                    break;
            }
        }

        return (from, to);

        Task AddAsync(string replica, int amount) => from.Root.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes(replica, amount));

        async Task PrepareAsync(string steps, int amount, bool isChange)
        {
            var held = isChange && await from.Root.GetAsync(key) is { } value ? (GCounter)CrdtShape.ForGCounter().DeserializeState(value) : new GCounter();
            held.Increment($"r{amount}", amount);
            var batch = new StoryBatch(amount) { Values = { [key] = CrdtShape.ForGCounter().SerializeState(held) } };
            if (isChange)
                batch.Changes[key] = (GCounterDeltaBytes($"r{amount}", amount), LatticeMergeMode.GCounter);
            Assert.That(await from.PrepareAsync(batch), Is.True);
            foreach (var step in steps)
                batches[step] = batch;
        }

        // A resize passes the end on itself. After a move the coordinator tells the new shard as well.
        async Task EndAsync(StoryBatch batch)
        {
            await from.EndAsync(batch, logs: true);
            if (passesOn && !isResize)
                await to.EndAsync(batch, logs: true);
        }

        async Task<Func<Task>> ReadAsync()
        {
            var leaf = coordinator.GetGrain<IBPlusLeafGrain>((await from.Root.GetLeftmostLeafIdAsync())!.Value);
            if (isResize)
            {
                var rows = (await leaf.GetLiveRawEntriesAndNextSiblingAsync()).Entries;
                return async () =>
                {
                    using var join = LatticeCrdtJoinMergeContext.BeginScope();
                    await CopyBatch.SendAsync(rows, 100, sent => target.MergeManyAsync(sent));
                };
            }

            var delta = (await leaf.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), slots, slotCount)).Delta;
            var batch = new CopyBatch(100);
            foreach (var (moved, row) in delta.Entries)
                batch.Add(moved, row, delta);
            return () => batch.Rows.Count == 0 ? Task.CompletedTask : batch.SendAsync(sent => target.MergeManyAsync(sent, isCrossShardMigration: true));
        }
    }
}
