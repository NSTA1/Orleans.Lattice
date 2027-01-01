using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Another tree is merged in (<see cref="ILattice.MergeAsync"/>) while a batch has changed the key as a counter. Of a key that both trees have the row with the higher stamp stays (issue #7131). A batch that is
/// decided has changed the row already, whether or not its end has come.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task A_merged_row_replaces_a_confirmed_change_that_is_older_and_loses_to_a_newer_one(
        [Values] bool isNewer, [Values("before the merge", "after the merge", "never")] string ends, [Values] bool deletes, [Values] bool isDeclared, [Values] bool ofPeer)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = !isDeclared };
        await it.OpenAsync();
        await it.Leaf.Grain.ApplyCrdtDeltaAsync(it.Key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8));
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), 0);
        await it.Leaf.Grain.SetAsync("m05", DeferredWorkValue("later"));
        var batch = Guid.NewGuid();
        await StageOnAsync(it.Leaf.Grain, batch, 2, it.Key);
        it.Decide(batch);
        if (ends == "before the merge")
            await EndAsync();
        if (isNewer)
            at = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());

        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = deletes ? LwwValue<byte[]>.Tombstone(at) : LwwValue<byte[]>.Create(GCounterState(("m", 4)), at) with { OriginClusterId = ofPeer ? "peer" : null } });

        int? expected = !isNewer ? 10 : deletes ? null : 4;
        Assert.That(await ReadCounterAsync(it.Leaf.Grain, it.Key), Is.EqualTo(expected), "right after the merge");
        if (ends == "after the merge")
            await EndAsync();
        Assert.That(await ReadCounterAsync(it.Leaf.Grain, it.Key), Is.EqualTo(expected), "the batch's end has come, if it does");
        if (ends != "never")
            Assert.That(FoldOf(it.Leaf.Wal, it.Key, isDeclared ? it.Leaf.ClusterId : null, declared: isDeclared ? LatticeMergeMode.GCounter : null) is { } folded ? (int?)((GCounter)CrdtShape.ForGCounter().DeserializeState(folded)).Value : null, Is.EqualTo(expected), "a backup");
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That(await ReadCounterAsync(it.Leaf.Grain, it.Key), Is.EqualTo(expected), "opened again");

        Task EndAsync()
        {
            Log(it.Leaf, 0, BuildTerminal(batch, committed: true));
            return it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
        }
    }

    /// <summary>A change that is decided only after the merge is added to the merged row, as to a plain write.</summary>
    [Test]
    public async Task A_change_that_is_confirmed_after_the_merge_is_added_to_the_merged_row([Values] bool opensAgain)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        await StageOnAsync(it.Leaf.Grain, batch, 2, it.Key);
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = LwwValue<byte[]>.Create(GCounterState(("m", 4)), HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync())) });
        if (opensAgain)
        {
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }

        it.Decide(batch);
        await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
        Assert.That(await ReadCounterAsync(it.Leaf.Grain, it.Key), Is.EqualTo(6));
    }

    /// <summary>The leaf has divided, and the new one knows the batch by its name. It asks for it, and only if the merge has the key.</summary>
    [Test]
    public async Task A_merged_row_on_a_new_leaf_replaces_what_a_confirmed_batch_still_brings([Values] bool opensAgain)
    {
        var (pair, batch, decided) = await DividedWithBatchAsync("change", hasRow: true);
        decided.Add(batch);
        await MergeAsync("m06z");
        Assert.That(Asked(), Is.Zero, "another key of the same leaf");
        await MergeAsync(WrittenOverKey);
        Assert.That(Asked(), Is.EqualTo(1));
        if (opensAgain)
            await OpenBornAgainAsync(pair);

        await pair.Donor.Grain.ApplyTxTerminalAsync(batch, committed: true);
        Assert.That(await ReadCounterAsync(pair.Born.Grain, WrittenOverKey), Is.EqualTo(4));
        await OpenBornAgainAsync(pair);
        Assert.That(await ReadCounterAsync(pair.Born.Grain, WrittenOverKey), Is.EqualTo(4), "opened again");

        async Task MergeAsync(string key) =>
            await pair.Born.Grain.MergeManyAsync(new() { [key] = LwwValue<byte[]>.Create(GCounterState(("m", 4)), HybridLogicalClock.Tick(await pair.Born.Grain.GetClockAsync())) });

        int Asked() => pair.Born.Registry.ReceivedCalls().Count(static call => call.GetMethodInfo().Name.StartsWith("GetStatus", StringComparison.Ordinal));
    }

    /// <summary>
    /// The new leaf knows the batch by its name, and the key has been written there since. The merged row lies above the batch's prepare. If it replaces the row here, the change goes with that. If it loses to the
    /// row, nothing has replaced the change, and it still comes with the batch's end. The same for the row of another cluster, or the clusters would differ.
    /// </summary>
    [Test]
    public async Task A_merged_row_that_loses_to_the_row_here_leaves_a_confirmed_change_that_is_still_on_its_way(
        [Values("an increase", "a write before the decision", "a write after it")] string local, [Values] bool isNewer, [Values(null, "west")] string? origin, [Values] bool opensAgain)
    {
        var (pair, batch, decided) = await DividedWithBatchAsync("change", hasRow: false);
        var at = HybridLogicalClock.Tick(HybridLogicalClock.Merge(await pair.Donor.Grain.GetClockAsync(), await pair.Born.Grain.GetClockAsync()));
        await Task.Delay(5);
        if (local != "a write before the decision")
            decided.Add(batch);
        if (local == "an increase")
            await pair.Born.Grain.ApplyCrdtDeltaAsync(WrittenOverKey, LatticeMergeMode.GCounter, GCounterDeltaBytes("r16", 16));
        else
            await pair.Born.Grain.SetAsync(WrittenOverKey, GCounterState(("r16", 16)));
        decided.Add(batch);
        Assert.That(at, Is.LessThan(await pair.Born.Grain.GetClockAsync()), "precondition: the row here is newer");
        if (isNewer)
            at = HybridLogicalClock.Tick(await pair.Born.Grain.GetClockAsync());

        await pair.Born.Grain.MergeManyAsync(new() { [WrittenOverKey] = LwwValue<byte[]>.Create(GCounterState(("m", 4)), at) with { OriginClusterId = origin } });
        if (opensAgain)
            await OpenBornAgainAsync(pair);
        Log(pair.Donor, 0, BuildTerminal(batch, committed: true));
        await pair.Donor.Grain.ApplyTxTerminalAsync(batch, committed: true);

        var expected = isNewer ? 4 : local == "a write after it" ? 16 : 18;
        Assert.That(await ReadCounterAsync(pair.Born.Grain, WrittenOverKey), Is.EqualTo(expected), "the batch's end has come");
        Assert.That(FoldOf(pair.Born.Wal, WrittenOverKey, null) is { } folded ? ((GCounter)CrdtShape.ForGCounter().DeserializeState(folded)).Value : 0, Is.EqualTo(expected), "a backup");
        await OpenBornAgainAsync(pair);
        Assert.That(await ReadCounterAsync(pair.Born.Grain, WrittenOverKey), Is.EqualTo(expected), "opened again");
    }

    /// <summary>Several merged deletes with one stamp are logged as a range delete. That says too what it replaced, and does not stand for a key whose delete has lost.</summary>
    [Test]
    public async Task Merged_deletes_with_one_stamp_take_a_confirmed_change_with_them_only_where_they_win([Values] bool isNewer, [Values] bool opensAgain)
    {
        var (pair, batch, decided) = await DividedWithBatchAsync("change", hasRow: false);
        decided.Add(batch);
        await pair.Born.Grain.SetAsync("m06z", DeferredWorkValue("beside"));
        var at = HybridLogicalClock.Tick(HybridLogicalClock.Merge(await pair.Donor.Grain.GetClockAsync(), await pair.Born.Grain.GetClockAsync()));
        await Task.Delay(5);
        await pair.Born.Grain.ApplyCrdtDeltaAsync(WrittenOverKey, LatticeMergeMode.GCounter, GCounterDeltaBytes("r16", 16));
        if (isNewer)
            at = HybridLogicalClock.Tick(await pair.Born.Grain.GetClockAsync());

        await pair.Born.Grain.MergeManyAsync(new() { [WrittenOverKey] = LwwValue<byte[]>.Tombstone(at), ["m06z"] = LwwValue<byte[]>.Tombstone(at) });
        if (opensAgain)
            await OpenBornAgainAsync(pair);
        Log(pair.Donor, 0, BuildTerminal(batch, committed: true));
        await pair.Donor.Grain.ApplyTxTerminalAsync(batch, committed: true);

        int? expected = isNewer ? null : 18;
        Assert.That(await ReadCounterAsync(pair.Born.Grain, WrittenOverKey), Is.EqualTo(expected), "the batch's end has come");
        await OpenBornAgainAsync(pair);
        Assert.That(await ReadCounterAsync(pair.Born.Grain, WrittenOverKey), Is.EqualTo(expected), "opened again");
        Assert.That(await pair.Born.Grain.GetAsync("m06z"), Is.Null, "the other key");
    }

    /// <summary>
    /// The key is increased while the merged row is being logged. Its record says already that it replaced the confirmed change, so the increase waits, as beside a delete, and is added to the merged row. Otherwise
    /// the live leaf and its log would say different things.
    /// </summary>
    [Test]
    public Task An_increase_waits_for_a_merged_row_that_is_being_logged([Values] bool hasDivided, [Values] bool isInTheLogAlready, [Values] bool endsBeforeTheIncrease) => OneTurnAtATimeAsync(async () =>
    {
        var (pair, batch, decided) = await DividedWithBatchAsync("change", hasRow: true);
        var (leaf, ends, key) = (pair.Born, pair.Donor, WrittenOverKey);
        decided.Add(batch);
        if (!hasDivided)
        {
            var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
            await it.OpenAsync();
            (leaf, ends, key) = (it.Leaf, it.Leaf, it.Key);
            await leaf.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8));
            await StageOnAsync(leaf.Grain, batch, 2, key);
            it.Decide(batch);
        }

        var logged = new TaskCompletionSource();
        var writer = leaf.Writer!;
        (writer.HoldReplies, writer.HoldAppends) = isInTheLogAlready ? (logged, null) : ((TaskCompletionSource?)null, logged);
        var merge = leaf.Grain.MergeManyAsync(new() { [key] = LwwValue<byte[]>.Create(GCounterState(("m", 4)), HybridLogicalClock.Tick(await leaf.Grain.GetClockAsync())) });
        Assert.That(merge.IsCompleted, Is.False, "precondition: it is being logged");
        (writer.HoldReplies, writer.HoldAppends) = (null, null);
        Log(ends, 0, BuildTerminal(batch, committed: true));
        if (endsBeforeTheIncrease)
            await ends.Grain.ApplyTxTerminalAsync(batch, committed: true);
        var increase = leaf.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r16", 16));
        logged.SetResult();
        await merge;
        await increase;
        if (!endsBeforeTheIncrease)
            await ends.Grain.ApplyTxTerminalAsync(batch, committed: true);

        Assert.That(await ReadCounterAsync(leaf.Grain, key), Is.EqualTo(20), "the leaf");
        Assert.That(FoldOf(leaf.Wal, key, null) is { } folded ? ((GCounter)CrdtShape.ForGCounter().DeserializeState(folded)).Value : 0, Is.EqualTo(20), "a backup");
        leaf.Crash();
        await leaf.ActivateAsync();
        Assert.That(await ReadCounterAsync(leaf.Grain, key), Is.EqualTo(20), "opened again");
    });
}
