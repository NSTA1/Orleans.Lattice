using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A bulk append attaches its leaves behind a last leaf whose running writes do not end in time (issue #7149). The leaf
/// gives up the range all the same, and hands on what it holds there. What is still being written follows.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static readonly string[] WritesBesideAnAppend =
    [
        "a write", "a batch write", "a delete", "an untracked delete", "a range delete", "a replicated write", "a replicated delete",
        "an atomic batch", "an atomic batch that deletes", "an atomic batch prepared here", "a counter's change", "a batch of counter changes",
    ];

    [Test]
    public async Task What_a_leaf_still_writes_when_an_append_takes_its_range_is_on_the_new_leaf_before_it_is_answered(
        [ValueSource(nameof(WritesBesideAnAppend))] string late)
    {
        var isCounter = late.Contains("counter");
        var pair = new LateWritePair(isCounter ? LatticeMergeMode.GCounter : LatticeMergeMode.LwwRegister, isOnlyLeaf: true);
        pair.Old.SetMutationDrainDeadlineForTest(TimeSpan.FromMilliseconds(50));
        if (isCounter)
            await pair.Old.ApplyCrdtDeltaAsync("x", LatticeMergeMode.GCounter, GCounterDeltaBytes("r1", 5));
        else
            await pair.Old.MergeManyAsync(new() { ["x"] = LwwValue<byte[]>.Create([7], LateWritePair.Older with { Counter = -1 }) });
        await pair.Old.MergeManyAsync(new() { ["y"] = LwwValue<byte[]>.Create([8], LateWritePair.Older) });

        var batch = Guid.NewGuid();
        if (late.Contains("prepared here"))
        {
            using (LatticeOriginalPrepareStampContext.With(new() { ["x"] = LateWritePair.Older }))
                await PreparedSetAsync(pair.Old, batch, "x", [1]);
            await AttachAppendAsync();
        }
        else
        {
            pair.DuringAppend = AttachAppendAsync;
        }

        switch (late)
        {
            case "a write":
                await pair.Old.SetAsync("x", [1]);
                break;
            case "a batch write":
                await pair.Old.SetManyAsync([new("a", [9]), new("x", [1])]);
                break;
            case "a delete":
                await pair.Old.DeleteTrackedAsync("x");
                break;
            case "an untracked delete":
                await pair.Old.DeleteAsync("x");
                break;
            case "a range delete":
                await pair.Old.DeleteRangeAsync("x", "xx");
                break;
            case "a replicated write":
                await pair.Old.MergeManyAsync(new() { ["x"] = LwwValue<byte[]>.Create([1], LateWritePair.Older) });
                break;
            case "a replicated delete":
                await pair.Old.MergeManyAsync(new() { ["x"] = LwwValue<byte[]>.Tombstone(LateWritePair.Older) });
                break;
            case "a counter's change":
                await pair.Old.ApplyCrdtDeltaAsync("x", LatticeMergeMode.GCounter, GCounterDeltaBytes("r2", 1));
                break;
            case "a batch of counter changes":
                await pair.Old.ApplyCrdtDeltaManyAsync([new("x", GCounterDeltaBytes("r2", 1))], LatticeMergeMode.GCounter);
                break;
            default:
                var deletes = late == "an atomic batch that deletes";
                var isPreparedHere = late.Contains("prepared here");
                using (LatticeOriginalPrepareStampContext.With(isPreparedHere ? null : new() { ["x"] = LateWritePair.Older }))
                using (LatticeTerminalDeleteContext.With(deletes ? new() { ["x"] = false } : null))
                    await pair.Old.ApplyTxTerminalAsync(batch, committed: true,
                        deletes ? [] : isPreparedHere ? null : new Dictionary<string, byte[]> { ["x"] = [1] });
                break;
        }

        var read = await pair.New.GetAsync("x");
        if (isCounter)
            Assert.That(((GCounter)CrdtShape.ForGCounter().DeserializeState(read!)).Value, Is.EqualTo(6));
        else
            Assert.That(read, late.Contains("delete") ? Is.Null : Is.EqualTo(new byte[] { 1 }));
        Assert.That(await pair.New.GetAsync("y"), Is.EqualTo(new byte[] { 8 }), "a row the leaf held");
        Assert.That(await pair.Old.GetKeysAsync(), Has.None.GreaterThanOrEqualTo("m"), "the old leaf");

        // As the shard root does it.
        async Task AttachAppendAsync()
        {
            List<GraftEntry> appended = [new() { SeparatorKey = "m", LeafId = StrandedSuccessorId, AttachOnlyAtEnd = true }];
            var handedOn = await pair.Old.NarrowHighKeyAsync("m", StrandedSuccessorId, appended);
            Assert.That(handedOn, Is.Not.Null);
            if (handedOn!.Rows.Count == 0)
                return;
            await pair.New.MergeEntriesAsync(handedOn.Rows.ToDictionary(static row => row.Key, static row => row.ToLwwValue()));
            await pair.Old.DropRelocatedRowsAsync(handedOn.Rows.ToDictionary(static row => row.Key, static row => row.Timestamp));
        }
    }
}