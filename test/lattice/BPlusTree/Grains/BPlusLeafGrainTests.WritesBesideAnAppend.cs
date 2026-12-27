using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A bulk append attaches its leaves behind a last leaf whose running writes do not end in time (issue #7149). The leaf
/// gives up the range all the same, and hands on what it holds there. What is still being written follows.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A batch is still logging its prepare when the append takes the key. The old leaf holds the prepare until the batch ends,
    /// also over a restart, and a read of the new leaf does not show the old value once the batch is decided.
    /// </summary>
    [Test]
    public async Task A_prepare_that_is_being_logged_when_an_append_takes_its_key_is_known_to_both_leaves(
        [Values("one", "many", "delete")] string prepares, [Values] bool oldLeafRestarts)
    {
        const string key = "x";
        var decided = false;
        var pair = new DividingPair();
        pair.Donor.EditRow(static row => row.ShardIndex = 0);
        foreach (var registry in new[] { pair.Donor.Registry, pair.Born.Registry })
        {
            registry.GetStatusAsync(Arg.Any<Guid>()).Returns(_ => Task.FromResult(decided ? TxStatus.Committed : TxStatus.InFlight));
            registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(_ => Task.FromResult(decided ? TxStatus.Committed : TxStatus.InFlight));
        }

        pair.Donor.Sibling.ApplyTxTerminalAsync(Arg.Any<Guid>(), Arg.Any<bool>(), Arg.Any<IReadOnlyDictionary<string, byte[]>?>())
            .Returns(call => pair.Born.Grain.ApplyTxTerminalAsync(call.ArgAt<Guid>(0), call.ArgAt<bool>(1), call.ArgAt<IReadOnlyDictionary<string, byte[]>?>(2)));
        pair.Donor.Sibling.ApplyPreparedReplayCommitAsync(Arg.Any<Guid>(), Arg.Any<List<PendingMutationSnapshot>>(), Arg.Any<HybridLogicalClock>(), Arg.Any<int>())
            .Returns(call => pair.Born.Grain.ApplyPreparedReplayCommitAsync(
                call.ArgAt<Guid>(0), call.ArgAt<List<PendingMutationSnapshot>>(1), call.ArgAt<HybridLogicalClock>(2), call.ArgAt<int>(3)));
        await pair.Donor.ActivateAsync();
        await pair.Born.ActivateAsync();
        await pair.Donor.Grain.SetAsync(key, DeferredWorkValue("old"));
        pair.Donor.Grain.SetMutationDrainDeadlineForTest(TimeSpan.FromMilliseconds(50));

        var batch = Guid.NewGuid();
        var held = pair.Donor.Writer!.HoldAppends = new();
        var prepare = PrepareHereAsync();
        Assert.That(prepare.IsCompleted, Is.False, "precondition: it is being logged");
        await pair.Born.Grain.InitializeSiblingAsync(new SiblingInitialization { TreeId = MaterialiserTreeId, ShardIndex = 0, LowKeyInclusive = "m" });
        var given = await pair.Donor.Grain.NarrowHighKeyAsync(
            "m", pair.Donor.Sibling.GetGrainId(), [new() { SeparatorKey = "m", LeafId = pair.Donor.Sibling.GetGrainId(), AttachOnlyAtEnd = true }]);
        await pair.Born.Grain.MergeEntriesAsync(given!.Rows.ToDictionary(static row => row.Key, static row => row.ToLwwValue()));
        await pair.Donor.Grain.DropRelocatedRowsAsync(given.Rows.ToDictionary(static row => row.Key, static row => row.Timestamp));
        pair.Donor.Writer.HoldAppends = null;
        held.SetResult();
        await prepare;

        Assert.That(await pair.Born.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue("old")), "the batch is not decided");
        decided = true;
        Assert.That(async () => await pair.Born.Grain.GetAsync(key), Throws.InstanceOf<StaleShardRoutingException>(), "its value is on its way");
        if (oldLeafRestarts)
        {
            pair.Donor.Crash();
            await pair.Donor.ActivateAsync();
        }

        await pair.Donor.Grain.ApplyTxTerminalAsync(batch, committed: true);
        Assert.That(await pair.Born.Grain.GetAsync(key), prepares == "delete" ? Is.Null : Is.EqualTo(DeferredWorkValue("saga")));

        async Task PrepareHereAsync()
        {
            if (prepares != "delete")
            {
                await PrepareAsync(pair.Donor.Grain, batch, prepares == "one" ? [key] : ["a", key]);
                return;
            }

            LatticeTransactionContext.Set(batch);
            using (LatticePreparedContext.BeginScope())
                await pair.Donor.Grain.DeleteAsync(key);
            LatticeTransactionContext.Set(Guid.Empty);
        }
    }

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