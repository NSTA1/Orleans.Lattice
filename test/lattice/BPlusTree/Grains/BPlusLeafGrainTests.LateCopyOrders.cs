using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A copy that another shard logs late (issues #7067 and #7131), in every order with what happens on this shard: its own copy
/// comes, the late record is logged, the leaf opens, and it changes the key itself, directly or in a batch that is committed
/// or aborted. <see cref="LateStoryModel"/> says what is right.
/// </summary>
/// <remarks>
/// C own copy (2), L the late record, O the leaf opens from its log, S it stores a snapshot and opens from that, W it changes the key,
/// p and then e or a: a batch prepares that, and is committed or aborted.
/// </remarks>
public partial class BPlusLeafGrainTests
{
    private static IEnumerable<string> LateCopyOrders()
    {
        foreach (var opens in new[] { "O", "S", "" })
        foreach (var steps in new[] { $"CL{opens}W", $"CL{opens}pe", $"CL{opens}pa" })
        {
            foreach (var order in Orders(steps).Distinct())
            {
                if (order.IndexOf('p') < 0 || order.IndexOf('p') < order.IndexOfAny(['e', 'a']))
                    yield return order;
            }
        }

        static IEnumerable<string> Orders(string rest) => rest.Length <= 1 ? [rest] : rest.SelectMany((c, i) => Orders(rest.Remove(i, 1)).Select(o => c + o));
    }

    private static string[] FinalWaysToRead => ["running", .. WaysToReadTheLog];

    [Test]
    public async Task A_late_copy_of_another_shard_counts_as_the_stamps_say_in_every_order(
        [Values("writes", "deletes", "adds", "adds, undeclared")] string what, [Values] bool lateIsValue, [Values] bool isAhead, [Values] bool isThere)
    {
        var change = what.Split(',')[0];
        if (lateIsValue && change == "adds")
            Assert.Ignore("a copied counter is joined, whichever comes later");
        if (!isThere && (lateIsValue || isAhead))
            Assert.Ignore("without a late record there is nothing to vary");
        var wrong = new List<string>();
        var played = 0;
        foreach (var order in LateCopyOrders())
        foreach (var how in FinalWaysToRead)
        {
            var steps = isThere ? order : order.Replace("L", "");
            if (!isThere && how == FinalWaysToRead[0])
                continue;

            played++;
            string shown;
            var model = new LateStoryModel(change, lateIsValue, isAhead ? 1000 : 1);
            foreach (var step in steps)
                model.Take(step);
            if (how != FinalWaysToRead[0])
                model.Open(fromTheRowHere: how != "opens from the log");
            var right = Shown(model.Shown);
            try
            {
                shown = Shown(await PlayLateCopyAsync(steps, how, what, lateIsValue, isAhead));
            }
            catch (Exception ex) when (ex is not SuccessException)
            {
                shown = $"{ex.GetType().Name} {ex.Message.Split('\n')[0]}";
            }

            if (shown != right)
                wrong.Add($"{steps}, {how}: {shown} for {right}");
        }

        Assert.That(played, Is.GreaterThan(100), "the orders were played");
        Assert.That(wrong, Is.Empty, $"{wrong.Count} of {played}: {string.Join(" | ", wrong.Take(40))}");
    }

    private static async Task<int?> PlayLateCopyAsync(string steps, string how, string what, bool lateIsValue, bool isAhead)
    {
        var mode = what.StartsWith("adds", StringComparison.Ordinal) ? LatticeMergeMode.GCounter : LatticeMergeMode.LwwRegister;
        var it = what.EndsWith("undeclared", StringComparison.Ordinal) ? new DeletedBatchLeaf(mode, range: true, 0, 0) { Undeclared = true } : new DeletedBatchLeaf(mode, range: true, 0, 0);
        await it.OpenAsync();
        var copied = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var late = isAhead ? copied with { WallClockTicks = copied.WallClockTicks + TimeSpan.FromMinutes(1).Ticks } : copied with { Counter = copied.Counter + 1 };
        var batch = Guid.NewGuid();
        foreach (var step in steps)
        {
            switch (step)
            {
                case 'C':
                    await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = LwwValue<byte[]>.Create(HeldAs(it, 2), copied) }, isCrossShardMigration: true);
                    break;
                case 'L':
                    var record = lateIsValue ? BuildCommittedSet(it.Key, HeldAs(it, 9)) : BuildDelete(it.Key, treeId: MaterialiserTreeId);
                    Log(it.Leaf, 1, record with { Timestamp = late, ShardIndex = 1, IsMerge = true, IsMigrated = true });
                    break;
                case 'O' or 'S':
                    if (step == 'S')
                        await StoreSnapshotAsync(it);
                    it.Leaf.Crash();
                    it.Leaf.Map = ShardMap.CreateDefault(1, 1);
                    await it.Leaf.ActivateAsync();
                    break;
                case 'W':
                    await (what == "deletes" ? it.Leaf.Grain.DeleteAsync(it.Key) : it.WriteAsync(it.Key, 3));
                    break;
                case 'p':
                    if (what == "deletes")
                        await PrepareDeleteAsync(it, batch);
                    else if (it.IsPlain)
                        await it.PrepareAsync(batch, 3);
                    else
                        await PrepareAsync(it, batch, await StageAsync(it, 3));
                    break;
                case 'e':
                    await it.CommitAsync(batch);
                    break;
                case 'a':
                    await it.AbortAsync(batch);
                    break;
            }
        }

        await it.PadAsync();
        return how == "running" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key);
    }
}
