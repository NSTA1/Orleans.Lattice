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
        [Values] bool isNewer, [Values("before the merge", "after the merge", "never")] string ends, [Values] bool deletes, [Values] bool isDeclared)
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

        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = deletes ? LwwValue<byte[]>.Tombstone(at) : LwwValue<byte[]>.Create(GCounterState(("m", 4)), at) });

        int? expected = !isNewer ? 10 : deletes ? null : 4;
        Assert.That(await ReadCounterAsync(it.Leaf.Grain, it.Key), Is.EqualTo(expected), "right after the merge");
        if (ends == "after the merge")
            await EndAsync();
        Assert.That(await ReadCounterAsync(it.Leaf.Grain, it.Key), Is.EqualTo(expected), "the batch's end has come, if it does");
        if (ends != "never")
            Assert.That(FoldOf(it.Leaf.Wal, it.Key, null, declared: isDeclared ? LatticeMergeMode.GCounter : null) is { } folded ? (int?)((GCounter)CrdtShape.ForGCounter().DeserializeState(folded)).Value : null, Is.EqualTo(expected), "a backup");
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
}
