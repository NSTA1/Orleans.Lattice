using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A batch prepares to delete a counter, or to write it as a plain value, and somebody changes the counter before the batch ends (issue #7182).
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const int OldAmount = 1, PlainAmount = 4, BesideAmount = 8, LastAmount = 32;

    private static readonly string[] WaysToChangeBeside =
    [
        "a write", "a batch", "two writes and a batch", "a batch prepared before", "a batch prepared before, and a write",
    ];

    private static async Task<Guid> ReplaceAsync(DeletedBatchLeaf it, string with)
    {
        var batch = Guid.NewGuid();
        if (with == "a delete")
            await StageDeleteAsync(it, batch, it.Key);
        else
            await StageWholeCounterAsync(it, batch, PlainAmount);
        return batch;
    }

    [Test]
    public async Task A_batchs_delete_or_value_counts_although_the_counter_is_changed_beside_it(
        [Values("a delete", "a plain value")] string with, [Values] bool hadAmount, [ValueSource(nameof(WaysToChangeBeside))] string beside, [Values] bool changedAfter,
        [Values(0, 1)] int readLast, [Values("open", "opens from the log", "opens from a snapshot", "opens from a snapshot that claims less", "is rebuilt", "online snapshot", "is folded")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        if (hadAmount)
            await it.WriteAsync(it.Key, OldAmount);
        var earlier = Guid.NewGuid();
        if (beside.StartsWith("a batch prepared before"))
            await StageOnAsync(it.Leaf.Grain, earlier, 2, it.Key);
        var replaces = await ReplaceAsync(it, with);
        var expected = with == "a delete" ? 0 : PlainAmount;
        if (beside.StartsWith("a batch prepared before"))
            await it.CommitAsync(earlier);
        if (beside is "a write" or "two writes and a batch" || beside.EndsWith("and a write"))
        {
            await it.WriteAsync(it.Key, BesideAmount);
            expected += BesideAmount;
        }

        if (beside is "a batch" or "two writes and a batch")
        {
            var batch = Guid.NewGuid();
            await StageOnAsync(it.Leaf.Grain, batch, 64, it.Key);
            await it.CommitAsync(batch);
            expected += 64;
        }

        if (beside == "two writes and a batch")
        {
            await it.WriteAsync(it.Key, 128);
            expected += 128;
        }

        await it.CommitAsync(replaces);
        Assert.That(await it.ReadAsync(it.Key) ?? 0, Is.EqualTo(expected), "at once");
        if (changedAfter)
        {
            await it.WriteAsync(it.Key, LastAmount);
            expected += LastAmount;
        }

        await it.PadAsync();
        var now = how switch
        {
            "open" => await it.ReadAsync(it.Key),
            "is folded" => await FoldFromStartAsync(it),
            "is rebuilt" => await RebuiltAsync(),
            _ => await ReadAfterAsync(it, how, it.Key),
        };
        Assert.That(now ?? 0, Is.EqualTo(expected));

        async Task<int?> RebuiltAsync()
        {
            await RebuildAsync(it);
            return await it.ReadAsync(it.Key);
        }
    }

    private const string HoldsPlainValues = "the tree declares plain values";

    /// <summary>The change was staged while the counter held <see cref="OldAmount"/>. Its whole value counts only where the tree declares plain values.</summary>
    private static Task StageChangeAsync(DeletedBatchLeaf it, Guid batch, string part) =>
        part == HoldsPlainValues ? StageWithWholeAsync(it, batch, 64, OldAmount + 64) : StageOnAsync(it.Leaf.Grain, batch, 64, it.Key);

    private static DeletedBatchLeaf LeafWith(string part) => part switch
    {
        "the tree is replicated" => new(LatticeMergeMode.GCounter, false, 1, 0) { ClusterId = "east" },
        "the tree declares its kind" => new(LatticeMergeMode.GCounter, false, 1, 0),
        HoldsPlainValues => new(LatticeMergeMode.GCounter, false, 1, 0) { ReplicatedIn = "east" },
        _ => new(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true },
    };

    /// <summary>
    /// A write that depends on a version stores what its caller made of the value. If it is accepted, that value was the one the ends of the
    /// decided batches leave, also if one of them ended between the read and the write.
    /// </summary>
    [Test]
    public async Task A_conditional_write_beside_decided_batches_builds_on_what_their_ends_leave(
        [Values("a delete", "a plain value")] string with, [Values] bool changeHasEnded,
        [Values("one cluster", "the tree is replicated", "the tree declares its kind", HoldsPlainValues)] string part, [Values("nothing", "the delete's or value's", "both")] string endsBetween)
    {
        var it = LeafWith(part);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, OldAmount);
        var replaces = await ReplaceAsync(it, with);
        var change = Guid.NewGuid();
        await StageChangeAsync(it, change, part);
        if (changeHasEnded)
            await it.CommitAsync(change);
        it.Decide(change);
        it.Decide(replaces);
        // Where clusters replicate, the change that ended first hides what replaces the counter (issue #7192).
        // Where the tree declares plain values, the change was prepared last and counts as the whole value it brings (issue #7094).
        var expected = (changeHasEnded && part != "one cluster") || part == HoldsPlainValues ? OldAmount + 64 : 64 + (with == "a delete" ? 0 : PlainAmount);

        var seen = await it.Leaf.Grain.GetWithVersionAsync(it.Key);
        if (endsBetween != "nothing")
            await it.CommitAsync(replaces);
        if (endsBetween == "both")
            await it.CommitAsync(change);
        var tries = 1;
        while (!(await it.Leaf.Grain.SetIfVersionAsync(it.Key, seen.Value!, seen.Version)).Success)
        {
            Assert.That(++tries, Is.LessThan(4), "it is refused again and again");
            seen = await it.Leaf.Grain.GetWithVersionAsync(it.Key);
        }

        Assert.That(it.Decode(seen.Value!), Is.EqualTo(expected), "what the write was built on");
        await it.CommitAsync(replaces);
        await it.CommitAsync(change);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "after both ends");
    }

    /// <summary>The same for a write that is made only if the key is absent.</summary>
    [Test]
    public async Task A_write_if_absent_beside_a_decided_delete_finds_what_the_ends_leave([Values] bool isChanged, [Values("one cluster", "the tree is replicated", "the tree declares its kind", HoldsPlainValues)] string part)
    {
        var it = LeafWith(part);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, OldAmount);
        var deletes = await ReplaceAsync(it, "a delete");
        var change = Guid.NewGuid();
        if (isChanged)
        {
            await StageChangeAsync(it, change, part);
            it.Decide(change);
        }

        it.Decide(deletes);

        var result = await it.Leaf.Grain.GetOrSetAsync(it.Key, GCounterState(("r128", 128)));

        var left = part == HoldsPlainValues ? OldAmount + 64 : 64;
        Assert.That(result.ExistingValue is { } found ? it.Decode(found) : (int?)null, Is.EqualTo(isChanged ? left : (int?)null));
        await it.CommitAsync(deletes);
        await it.CommitAsync(change);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(isChanged ? left : 128));
    }

    /// <summary>
    /// The leaf asks the registry before it decides, and divides meanwhile. The key is on the new leaf then, and the old one must not take
    /// it for absent.
    /// </summary>
    [Test]
    public async Task A_conditional_write_goes_to_the_new_leaf_if_its_own_divides_while_it_asks_about_a_batch(
        [Values("get or set", "only if absent", "with the version")] string write, [Values("open", "committed")] string batch, [Values] bool divisionStopsHalfway)
    {
        const string key = "m06";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        var (sibling, born) = (pair.Donor.Sibling, pair.Born);
        sibling.GetOrSetAsync(Arg.Any<string>(), Arg.Any<byte[]>()).Returns(call => born.Grain.GetOrSetAsync(call.ArgAt<string>(0), call.ArgAt<byte[]>(1)));
        sibling.GetOrSetStampedAsync(Arg.Any<string>(), Arg.Any<byte[]>(), Arg.Any<WalRoutingStamp>())
            .Returns(call => born.Grain.GetOrSetStampedAsync(call.ArgAt<string>(0), call.ArgAt<byte[]>(1), call.ArgAt<WalRoutingStamp>(2)));
        sibling.SetIfVersionAsync(Arg.Any<string>(), Arg.Any<byte[]>(), Arg.Any<HybridLogicalClock>())
            .Returns(call => born.Grain.SetIfVersionAsync(call.ArgAt<string>(0), call.ArgAt<byte[]>(1), call.ArgAt<HybridLogicalClock>(2)));
        sibling.SetIfVersionStampedAsync(Arg.Any<string>(), Arg.Any<byte[]>(), Arg.Any<HybridLogicalClock>(), Arg.Any<WalRoutingStamp>())
            .Returns(call => born.Grain.SetIfVersionStampedAsync(call.ArgAt<string>(0), call.ArgAt<byte[]>(1), call.ArgAt<HybridLogicalClock>(2), call.ArgAt<WalRoutingStamp>(3)));
        var open = Guid.NewGuid();
        var stored = DeferredWorkValue(batch == "open" ? "v14" : "batch");
        using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
        {
            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
            await PrepareAsync(pair.Donor.Grain, open, DeferredWorkValue("batch"), key);
        }

        if (batch == "committed")
            decided.Add(open);
        var seen = await pair.Donor.Grain.GetWithVersionAsync(key);
        Assert.That(seen.Value, Is.EqualTo(stored), "precondition: the key is there");
        var hasDivided = false;
        pair.Donor.Registry.GetStatusForSettlementAsync(open).Returns(async _ =>
        {
            if (!hasDivided)
            {
                hasDivided = true;
                if (divisionStopsHalfway)
                    pair.FailedTransfers = 1;
                try { await pair.DivideAsync(); }
                catch (IOException) { Assert.That(divisionStopsHalfway, Is.True); }
            }

            return decided.Contains(open) ? TxStatus.Committed : TxStatus.InFlight;
        });

        byte[]? existing = null;
        var isWritten = false;
        try
        {
            if (write == "get or set")
                existing = (await pair.Donor.Grain.GetOrSetAsync(key, DeferredWorkValue("mine"))).ExistingValue;
            else
                isWritten = (await pair.Donor.Grain.SetIfVersionAsync(key, DeferredWorkValue("mine"), write == "only if absent" ? HybridLogicalClock.Zero : seen.Version)).Success;
        }
        catch (StaleShardRoutingException)
        {
            // The new leaf waits for the batch's value, and the caller asks again.
            existing = stored;
        }

        Assert.That(hasDivided, Is.True, "precondition: the leaf divided while it asked");
        if (write == "get or set")
            Assert.That(existing, Is.EqualTo(stored), "what the key held");
        if (write == "only if absent")
            Assert.That(isWritten, Is.False, "the key is not absent");
        if (batch == "open")
            decided.Remove(open);
        await pair.Donor.Grain.ApplyTxTerminalAsync(open, committed: batch == "committed");
        Assert.That(string.CompareOrdinal(key, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: the key has moved");
        Assert.That(await pair.Born.Grain.GetAsync(key), Is.EqualTo(isWritten ? DeferredWorkValue("mine") : stored), "no value is lost");
    }

    /// <summary>
    /// The key has moved, and only the old leaf has the batch's delete. A change on the new leaf hides it. The read, the conditional write
    /// and the batch's end agree on what the key holds.
    /// </summary>
    [Test]
    public async Task A_conditional_write_agrees_with_the_end_of_a_delete_that_only_the_old_leaf_has(
        [Values("a write", "a batch that has ended", "a batch that is decided", "nothing")] string beside, [Values("get or set", "with the version")] string write)
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        await pair.Donor.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8));
        var (deletes, change) = (Guid.NewGuid(), Guid.NewGuid());
        await StageOnAsync(pair.Donor.Grain, deletes, null, key);
        await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(key, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: the counter has moved");
        if (beside == "a write")
            await pair.Born.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r64", 64));
        if (beside.StartsWith("a batch"))
        {
            await StageOnAsync(pair.Born.Grain, change, 64, key);
            decided.Add(change);
            if (beside.EndsWith("ended"))
                await pair.Born.Grain.ApplyTxTerminalAsync(change, committed: true);
        }

        decided.Add(deletes);
        int? found = null;
        var isRefused = false;
        try
        {
            if (write == "get or set")
            {
                var held = (await pair.Born.Grain.GetOrSetAsync(key, GCounterState(("r128", 128)))).ExistingValue;
                found = held is null ? 128 : (int)((GCounter)CrdtShape.ForGCounter().DeserializeState(held)).Value;
            }
            else
            {
                for (var tries = 0; found is null; tries++)
                {
                    Assert.That(tries, Is.LessThan(4), "it is refused again and again");
                    var seen = await pair.Born.Grain.GetWithVersionAsync(key);
                    var value = seen.Value ?? GCounterState(("r128", 128));
                    if ((await pair.Born.Grain.SetIfVersionAsync(key, value, seen.Version)).Success)
                        found = (int)((GCounter)CrdtShape.ForGCounter().DeserializeState(value)).Value;
                }
            }
        }
        catch (StaleShardRoutingException)
        {
            isRefused = true;
        }

        await pair.Donor.Grain.ApplyTxTerminalAsync(deletes, committed: true);
        if (beside.EndsWith("decided"))
            await pair.Born.Grain.ApplyTxTerminalAsync(change, committed: true);
        var after = await ReadCounterAsync(pair.Born.Grain, key);

        if (!isRefused)
            Assert.That(after, Is.EqualTo(found));
    }

    /// <summary>
    /// The batch's delete or value has its stamp, and the leaf waits for its log. What gets into the row meanwhile lies above that stamp, and
    /// the leaf does not hold the prepare yet. The batch counts all the same.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_or_value_counts_although_the_counter_is_changed_while_its_prepare_is_logged(
        [Values("a delete", "a plain value")] string with, [Values("a write", "a batch", "a batch prepared before", "a batch prepared before, and a write")] string beside,
        [Values] bool hasLanded, [Values] bool inOneCall, [Values] bool isReplicated, [Values("open", "opens from the log", "opens from a snapshot", "is rebuilt")] string how)
    {
        if (isReplicated && (with != "a delete" || beside != "a batch prepared before"))
            Assert.Ignore("Each cluster would decide this for itself (issue #7192).");
        var it = isReplicated ? new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { ReplicatedIn = "east" }
            : new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, OldAmount);
        var (earlier, replaces) = (Guid.NewGuid(), Guid.NewGuid());
        if (beside.StartsWith("a batch prepared before"))
            await StageOnAsync(it.Leaf.Grain, earlier, 2, it.Key);
        var held = new TaskCompletionSource();
        (it.Leaf.Writer!.HoldReplies, it.Leaf.Writer.HoldAppends) = (hasLanded ? held : null, hasLanded ? null : held);
        var logging = StageAsync();
        (it.Leaf.Writer.HoldReplies, it.Leaf.Writer.HoldAppends) = (null, null);
        Assert.That(logging.IsCompleted, Is.False, "precondition: the prepare is being logged");
        var expected = with == "a delete" ? 0 : PlainAmount;
        if (beside.StartsWith("a batch prepared before"))
            await it.CommitAsync(earlier);
        if (beside.EndsWith("a write"))
        {
            await it.WriteAsync(it.Key, BesideAmount);
            expected += BesideAmount;
        }

        if (beside == "a batch")
        {
            var batch = Guid.NewGuid();
            await StageOnAsync(it.Leaf.Grain, batch, 64, it.Key);
            await it.CommitAsync(batch);
            expected += 64;
        }

        held.SetResult();
        await logging;
        await it.CommitAsync(replaces);

        Assert.That(await it.ReadAsync(it.Key) ?? 0, Is.EqualTo(expected), "at once");
        await it.PadAsync();
        if (how == "is rebuilt")
            await RebuildAsync(it);
        Assert.That((how is "open" or "is rebuilt" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key)) ?? 0, Is.EqualTo(expected), how);

        async Task StageAsync()
        {
            if (!inOneCall)
            {
                if (with == "a delete")
                    await StageDeleteAsync(it, replaces, it.Key);
                else
                    await StageWholeCounterAsync(it, replaces, PlainAmount);
                return;
            }

            using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
            using var deletes = LatticeAtomicBatchContext.With((2, 0), null, null, with == "a delete" ? new HashSet<string> { it.Key } : null);
            await PrepareAsync(it.Leaf.Grain, replaces, GCounterState(($"r{PlainAmount}", PlainAmount)), it.Key, DeferredWorkKey(1, 41));
        }
    }

    /// <summary>
    /// The prepare is not logged, or it is and the answer is lost. Either way it is made again with a newer stamp, and what was changed before
    /// that came first, for the open leaf and for one that opens. Also if both prepares are on their way at once.
    /// </summary>
    [Test]
    public async Task A_change_beside_a_prepare_that_is_made_again_goes_with_what_was_there(
        [Values("a delete", "a plain value")] string with, [Values("is not logged", "is logged and the answer is lost", "is still on its way", "is still on its way, and fails")] string first,
        [Values] bool changedAfter, [Values("open", "opens from the log", "is rebuilt")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, OldAmount);
        var replaces = Guid.NewGuid();
        var held = new TaskCompletionSource();
        var hasLanded = first != "is not logged" && !first.EndsWith("fails");
        (it.Leaf.Writer!.HoldReplies, it.Leaf.Writer.HoldAppends) = (hasLanded ? held : null, hasLanded ? null : held);
        var logging = StageAsync();
        (it.Leaf.Writer.HoldReplies, it.Leaf.Writer.HoldAppends) = (null, null);
        await it.WriteAsync(it.Key, BesideAmount);
        if (!first.StartsWith("is still"))
            await FailAsync();
        await StageAsync();
        if (changedAfter)
            await it.WriteAsync(it.Key, LastAmount);
        if (first.EndsWith("fails"))
        {
            await FailAsync();
        }
        else if (first == "is still on its way")
        {
            held.SetResult();
            await logging;
        }

        await it.CommitAsync(replaces);

        var expected = (changedAfter ? LastAmount : 0) + (with == "a delete" ? 0 : PlainAmount);
        Assert.That(await it.ReadAsync(it.Key) ?? 0, Is.EqualTo(expected), "at once");
        await it.PadAsync();
        if (how == "is rebuilt")
            await RebuildAsync(it);
        Assert.That((how == "opens from the log" ? await ReadAfterAsync(it, how, it.Key) : await it.ReadAsync(it.Key)) ?? 0, Is.EqualTo(expected), how);

        Task StageAsync() => with == "a delete" ? StageDeleteAsync(it, replaces, it.Key) : StageWholeCounterAsync(it, replaces, PlainAmount);

        async Task FailAsync()
        {
            held.SetException(new TimeoutException("no answer"));
            await Assert.ThatAsync(async () => await logging, Throws.InstanceOf<TimeoutException>());
        }
    }

    /// <summary>The leaf divides while the delete's prepare is on its way to the log, and an older change ends before that. The new leaf deletes the counter all the same.</summary>
    [Test]
    public async Task A_batchs_delete_finds_the_counter_on_the_new_leaf_if_the_old_one_divides_while_its_prepare_is_logged([Values] bool hasLanded, [Values] bool opensAgain)
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        await pair.Donor.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8));
        var (change, deletes) = (Guid.NewGuid(), Guid.NewGuid());
        await StageOnAsync(pair.Donor.Grain, change, 2, key);
        var held = new TaskCompletionSource();
        (pair.Donor.Writer!.HoldReplies, pair.Donor.Writer.HoldAppends) = (hasLanded ? held : null, hasLanded ? null : held);
        var logging = StageOnAsync(pair.Donor.Grain, deletes, null, key);
        (pair.Donor.Writer.HoldReplies, pair.Donor.Writer.HoldAppends) = (null, null);
        decided.Add(change);
        await pair.Donor.Grain.ApplyTxTerminalAsync(change, committed: true);
        var dividing = pair.DivideAsync();
        held.SetResult();
        await logging;
        await dividing;
        Assert.That(string.CompareOrdinal(key, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: the counter has moved");

        decided.Add(deletes);
        await pair.Donor.Grain.ApplyTxTerminalAsync(deletes, committed: true);

        Assert.That(await ReadCounterAsync(pair.Born.Grain, key), Is.Null, "the running leaf");
        if (!opensAgain)
            return;
        pair.Born.Crash();
        await pair.Born.ActivateAsync();
        Assert.That(await ReadCounterAsync(pair.Born.Grain, key), Is.Null, "after it opened again");
    }

    /// <summary>
    /// An open leaf reads its log again if its stored position is behind. That stores the row anew without changing it, and the batch's end
    /// finds what it would have found without. Also if it does so more often than there is room for changes beside the batch.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_or_value_counts_although_the_open_leaf_reads_its_log_again_before_the_batch_ends(
        [Values("a delete", "a plain value")] string with, [Values("a write", "a batch", "two writes and a batch")] string beside, [Values(1, 80)] int times,
        [Values("a value", "a batch's value", "changes")] string before, [Values] bool changedAfter)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true, Cap = 0 };
        await it.OpenAsync();
        it.Leaf.OnSave = static _ => LeafSnapshotSaveOutcome.Declined;
        // It holds the position back.
        await StageOnAsync(it.Leaf.Grain, Guid.NewGuid(), 1, DeferredWorkKey(1, 30));
        await it.WriteAsync(it.Key, OldAmount);
        if (before == "a value")
            await it.Leaf.Grain.SetAsync(it.Key, GCounterState(("r2", 2)));
        if (before == "a batch's value")
            await it.CommitAsync(await ReplaceAsync(it, "a plain value"));
        await it.WriteAsync(it.Key, 16);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        var replaces = Guid.NewGuid();
        if (with == "a delete")
            await StageDeleteAsync(it, replaces, it.Key);
        else
            await StageWholeCounterAsync(it, replaces, 256);
        var expected = with == "a delete" ? 0 : 256;
        if (beside != "a batch")
        {
            await it.WriteAsync(it.Key, BesideAmount);
            expected += BesideAmount;
        }

        if (beside.EndsWith("batch"))
        {
            var batch = Guid.NewGuid();
            await StageOnAsync(it.Leaf.Grain, batch, 64, it.Key);
            await it.CommitAsync(batch);
            expected += 64;
        }

        if (beside.StartsWith("two"))
        {
            await it.WriteAsync(it.Key, 128);
            expected += 128;
        }

        for (var i = 0; i < times; i++)
            await it.Leaf.Grain.DriveStarvedCheckpointAsync();
        if (changedAfter)
        {
            await it.WriteAsync(it.Key, LastAmount);
            expected += LastAmount;
        }

        await it.CommitAsync(replaces);

        Assert.That(await it.ReadAsync(it.Key) ?? 0, Is.EqualTo(expected));
    }

    private static readonly string[] WaysToWriteTheRow =
    [
        "a write", "a batch's change", "a plain write", "a delete", "a range delete", "another batch's delete", "another batch's value",
        "a copy that adds something", "a copy with the row's stamp that adds something", "a copy with the row's stamp",
        "a shard's copy with the row's stamp that adds something", "a shard's copy that adds something", "a longer expiry", "reads its log again", "stops and opens", "stops and opens from a snapshot",
        "cleans up",
    ];

    /// <summary>
    /// Whatever writes the row beside the open batch, once or before another change: no confirmed change is lost. The leaf either knows what
    /// was written, or leaves the row alone when the batch ends.
    /// </summary>
    [Test]
    public async Task No_change_is_lost_beside_a_batch_that_replaces_the_counter_whatever_else_writes_the_row(
        [Values("a delete", "a plain value")] string with, [ValueSource(nameof(WaysToWriteTheRow))] string way, [Values] bool changedBefore, [Values] bool changedAfter, [Values] bool opensLater)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, OldAmount);
        var replaces = await ReplaceAsync(it, with);
        var kept = new HashSet<int>();
        if (changedBefore)
            await ChangeAsync(BesideAmount);
        var isDeletedBeside = false;
        switch (way)
        {
            case "a write":
                await ChangeAsync(16);
                break;
            case "a batch's change":
                var batch = Guid.NewGuid();
                await StageOnAsync(it.Leaf.Grain, batch, 16, it.Key);
                await it.CommitAsync(batch);
                kept.Add(16);
                break;
            case "a plain write":
                await it.Leaf.Grain.SetAsync(it.Key, GCounterState(("r16", 16)));
                kept = [16];
                isDeletedBeside = true;
                break;
            case "a delete":
                await it.Leaf.Grain.DeleteAsync(it.Key);
                (kept, isDeletedBeside) = ([], true);
                break;
            case "a range delete":
                await it.Leaf.Grain.DeleteRangeAsync(it.Key, it.Key + "\0");
                (kept, isDeletedBeside) = ([], true);
                break;
            case "another batch's delete" or "another batch's value":
                var other = await ReplaceAsync(it, way.EndsWith("delete") ? "a delete" : "a plain value");
                await it.CommitAsync(other);
                (kept, isDeletedBeside) = ([], true);
                break;
            case "a longer expiry":
                await it.WriteAsync(it.Key, 16, DateTimeOffset.UtcNow.AddHours(1).Ticks);
                kept.Add(16);
                break;
            case "reads its log again":
                await it.Leaf.Grain.DriveStarvedCheckpointAsync();
                break;
            case "stops and opens":
                it.Leaf.Crash();
                await it.Leaf.ActivateAsync();
                break;
            case "stops and opens from a snapshot":
                await StoreSnapshotBesideBatchAsync(it);
                it.Leaf.Crash();
                await it.Leaf.ActivateAsync();
                break;
            case "cleans up":
                await it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
                break;
            default:
                var row = (await it.Leaf.Grain.GetWithVersionAsync(it.Key));
                var stamp = way.Contains("row's stamp") ? row.Version : HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
                var held = (await it.ReadAsync(it.Key))!.Value;
                var parts = Enumerable.Range(0, 8).Select(static bit => 1 << bit).Where(bit => (held & bit) != 0).Select(static bit => ($"r{bit}", (long)bit)).ToList();
                if (way.EndsWith("adds something"))
                {
                    parts.Add(("r16", 16));
                    kept.Add(16);
                }

                await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = LwwValue<byte[]>.Create(GCounterState([.. parts]), stamp) }, isCrossShardMigration: way.StartsWith("a shard's"));
                break;
        }

        if (changedAfter)
            await ChangeAsync(LastAmount);
        var before = await it.ReadAsync(it.Key) ?? 0;
        // A copy that is as new as the row is not joined with it.
        if (way == "a copy with the row's stamp that adds something")
            kept.Remove(16);
        Assert.That(kept.Where(amount => (before & amount) == 0), Is.Empty, "precondition: before the batch ends");
        // The row is older than the batch as long as nobody has changed the key beside it. So is all that a copy with the row's stamp brings, and it goes with the row.
        var isCopyOlder = way == "a shard's copy with the row's stamp that adds something" && !changedBefore && kept.Remove(16);
        await it.CommitAsync(replaces);
        await CheckAsync("the open leaf");
        if (!opensLater)
            return;
        await it.PadAsync();
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        await CheckAsync("after an opening");

        async Task CheckAsync(string when)
        {
            var now = await it.ReadAsync(it.Key) ?? 0;
            Assert.That(kept.Where(amount => (now & amount) == 0), Is.Empty, $"{when}: lost, of {before} there is {now}");
            Assert.That(isCopyOlder ? now & (16 | OldAmount) : 0, Is.Zero, $"{when}: replaced, and still in {now}");
            Assert.That(isDeletedBeside ? now & (BesideAmount | OldAmount) & ~kept.Sum() : 0, Is.Zero, $"{when}: deleted, and back in {now}");
        }

        async Task ChangeAsync(int amount)
        {
            await it.WriteAsync(it.Key, amount);
            kept.Add(amount);
        }
    }

    /// <summary>
    /// A change is prepared before the batch's value, and the leaf reads both ends in an opening. The row is older than the value then, so
    /// the value keeps its own stamp, as in any other cluster.
    /// </summary>
    [Test]
    public async Task A_batchs_value_that_is_newer_than_the_row_keeps_its_stamp([Values] bool isAllTheirs, [Values] bool hadAmount)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        using var origin = LatticeOriginContext.With(isAllTheirs ? "west" : null);
        if (hadAmount)
            await it.WriteAsync(it.Key, OldAmount);
        var earlier = Guid.NewGuid();
        await StageOnAsync(it.Leaf.Grain, earlier, 2, it.Key);
        var replaces = await ReplaceAsync(it, "a plain value");
        it.LogCommit(earlier);
        it.LogCommit(replaces);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        var log = it.Leaf.Wal[1].Records;
        Assert.That((await it.ReadAsync(it.Key), (await it.Leaf.Grain.GetWithVersionAsync(it.Key)).Version, log.Count(record => record.IsRowLeftByCommit)),
            Is.EqualTo(((int?)PlainAmount, log.Single(record => record.TransactionId == replaces).Timestamp, 0)));
    }

    private static readonly string[] PartsOfAnotherCluster =
        ["the tree is replicated", "the tree declares its kind", "the older amount is theirs", "the batch is theirs", "the change is theirs", "the batch's change is theirs", "all is theirs"];

    /// <summary>
    /// Another cluster may have a part in it. The row is left alone if the tree is replicated or the batch is the other's, as each cluster would decide
    /// for itself and they could differ for good. The documentation says so.
    /// </summary>
    [Test]
    public async Task A_batch_that_replaces_the_counter_leaves_a_row_alone_that_another_cluster_has_a_part_in(
        [Values("a delete", "a plain value")] string with, [ValueSource(nameof(PartsOfAnotherCluster))] string part, [Values] bool changedBefore,
        [Values("open", "opens from the log", "opens from a snapshot", "online snapshot")] string how)
    {
        var it = part switch
        {
            "the tree is replicated" => new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { ReplicatedIn = "east" },
            "the tree declares its kind" => new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0),
            _ => new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true },
        };
        await it.OpenAsync();
        await FromAsync("the older amount", () => it.WriteAsync(it.Key, OldAmount));
        var replaces = Guid.Empty;
        await FromAsync("the batch", async () => replaces = await ReplaceAsync(it, with));
        if (changedBefore)
            await it.WriteAsync(it.Key, 2);
        if (part.StartsWith("the batch's"))
        {
            var batch = Guid.NewGuid();
            await FromAsync("the batch's change", () => StageOnAsync(it.Leaf.Grain, batch, BesideAmount, it.Key));
            await it.CommitAsync(batch);
        }
        else
        {
            await FromAsync("the change", () => it.WriteAsync(it.Key, BesideAmount));
        }

        await it.CommitAsync(replaces);
        await it.PadAsync();
        // In a tree that is not replicated only the batch itself has to be this cluster's.
        var isReplaced = part is "the older amount is theirs" or "the change is theirs" or "the batch's change is theirs";
        Assert.That(how == "open" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key),
            Is.EqualTo((isReplaced ? with == "a delete" ? 0 : PlainAmount : OldAmount) + BesideAmount + (changedBefore ? 2 : 0)));

        async Task FromAsync(string what, Func<Task> does)
        {
            using var origin = LatticeOriginContext.With(part == $"{what} is theirs" || part == "all is theirs" ? "west" : null);
            await does();
        }
    }

    /// <summary>
    /// The tree is enrolled for replication after the batch, or taken out of it, while the batch is open or after it has ended. An opening finds what the running
    /// leaf had.
    /// </summary>
    [Test]
    public async Task An_opening_finds_what_the_leaf_had_when_the_cluster_begins_to_replicate_or_stops(
        [Values("a delete", "a plain value")] string with, [Values] bool begins, [Values] bool isBatchOpen, [Values] bool changedAgain, [Values] bool fromSnapshot)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        (it.Leaf.ClusterId, it.Leaf.MergeMode) = begins ? (string.Empty, (LatticeMergeMode?)null) : ("east", LatticeMergeMode.LwwRegister);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, OldAmount);
        var replaces = await ReplaceAsync(it, with);
        await it.WriteAsync(it.Key, BesideAmount);
        if (isBatchOpen)
            await OpensAsync();
        if (isBatchOpen && changedAgain)
            await it.WriteAsync(it.Key, LastAmount);
        await it.CommitAsync(replaces);
        if (!isBatchOpen && changedAgain)
            await it.WriteAsync(it.Key, LastAmount);
        var had = await it.ReadAsync(it.Key);
        // It had to know both sides' settings the whole time to go by the batch.
        var isReplaced = begins && !isBatchOpen;
        Assert.That(had, Is.EqualTo((isReplaced ? with == "a delete" ? 0 : PlainAmount : OldAmount) + BesideAmount + (changedAgain ? LastAmount : 0)));
        await OpensAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(had));

        async Task OpensAsync()
        {
            if (fromSnapshot)
                await StoreSnapshotBesideBatchAsync(it);
            it.Leaf.Crash();
            (it.Leaf.ClusterId, it.Leaf.MergeMode) = begins ? ("east", LatticeMergeMode.LwwRegister) : (string.Empty, (LatticeMergeMode?)null);
            await it.Leaf.ActivateAsync();
        }
    }

    /// <summary>
    /// An increment carries the total of its replica, so it brings back what the same replica had added before the batch's delete. An added
    /// element brings only itself. The documentation says so.
    /// </summary>
    [Test]
    public async Task A_change_beside_a_batchs_delete_brings_only_what_it_carries([Values] bool isCounter, [Values] bool opens)
    {
        var it = new DeletedBatchLeaf(isCounter ? LatticeMergeMode.GCounter : LatticeMergeMode.OrSet, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await AddAsync(5, total: 5);
        var replaces = await ReplaceAsync(it, "a delete");
        await AddAsync(1, total: 6);
        await it.CommitAsync(replaces);
        Assert.That(opens ? await ReadAfterAsync(it, "opens from the log", it.Key) : await it.ReadAsync(it.Key), Is.EqualTo(isCounter ? 6 : 1));

        Task AddAsync(int amount, int total) => isCounter
            ? it.Leaf.Grain.ApplyCrdtDeltaAsync(it.Key, LatticeMergeMode.GCounter, GCounterDeltaBytes("one replica", total))
            : it.WriteAsync(it.Key, amount);
    }

    /// <summary>
    /// One batch writes the counter plain and a later one deletes it, and then it is changed. An opening reads that change while both batches are
    /// still open. The value was gone before it, and must not go under it.
    /// </summary>
    [Test]
    public async Task What_a_later_batch_has_removed_does_not_come_back_under_a_change(
        [Values("a value, then a delete", "a delete, then a value", "a value, then a value")] string batches, [Values] bool isChangeOfABatch, [Values] bool hadAmount, [Values(0, 1)] int readLast,
        [Values("opens from the log", "opens from a snapshot that claims less", "is rebuilt", "online snapshot", "is folded")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        if (hadAmount)
            await it.WriteAsync(it.Key, OldAmount);
        var amount = 2;
        foreach (var step in batches.Split(", then "))
        {
            var batch = Guid.NewGuid();
            if (step == "a delete")
                await StageDeleteAsync(it, batch, it.Key);
            else
                await StageWholeCounterAsync(it, batch, amount *= 2);
            await it.CommitAsync(batch);
        }

        var left = batches.EndsWith("delete") ? 0 : amount;
        if (isChangeOfABatch)
        {
            var batch = Guid.NewGuid();
            await StageOnAsync(it.Leaf.Grain, batch, LastAmount, it.Key);
            await it.CommitAsync(batch);
        }
        else
        {
            await it.WriteAsync(it.Key, LastAmount);
        }

        await it.PadAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(left + LastAmount), "the open leaf");
        if (how == "is rebuilt")
            await RebuildAsync(it);
        Assert.That(how == "is rebuilt" ? await it.ReadAsync(it.Key) : how == "is folded" ? await FoldFromStartAsync(it) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(left + LastAmount));
    }

    /// <summary>Two batches are open on the counter at once, and it is changed beside both. The one that was prepared last says what is under the change.</summary>
    [Test]
    public async Task Two_open_batches_that_replace_the_counter_count_in_the_order_they_were_prepared_in(
        [Values("a delete", "a plain value")] string first, [Values("a delete", "a plain value")] string second, [Values] bool secondEndsFirst, [Values] bool changedBetween, [Values] bool opens)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, OldAmount);
        var (a, b) = (await ReplaceAsync(it, first), Guid.NewGuid());
        if (changedBetween)
            await it.WriteAsync(it.Key, 2);
        if (second == "a delete")
            await StageDeleteAsync(it, b, it.Key);
        else
            await StageWholeCounterAsync(it, b, 64);
        await it.WriteAsync(it.Key, BesideAmount);
        foreach (var batch in secondEndsFirst ? new[] { b, a } : [a, b])
            await it.CommitAsync(batch);
        await it.PadAsync();
        Assert.That(opens ? await ReadAfterAsync(it, "opens from the log", it.Key) : await it.ReadAsync(it.Key), Is.EqualTo((second == "a delete" ? 0 : 64) + BesideAmount));
    }

    /// <summary>
    /// The later of the two is still being logged when the first ends and goes above the row, and with that above the later one's stamp. The later
    /// one counts all the same, and what was changed beside it.
    /// </summary>
    [Test]
    public async Task A_batch_that_ends_while_a_later_one_is_logged_does_not_outlive_it(
        [Values("a delete", "a plain value")] string first, [Values("a delete", "a plain value")] string second, [Values("before", "after", "before and after", "a batch before", "a batch prepared before both, and after", "a late write before, and after")] string changed,
        [Values("is on its way", "waits for the answer", "is held")] string prepare, [Values] bool hadAmount, [Values("open", "opens from the log", "opens from a snapshot", "is rebuilt")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        if (hadAmount)
            await it.WriteAsync(it.Key, OldAmount);
        var (change, b) = (Guid.NewGuid(), Guid.NewGuid());
        if (changed.StartsWith("a batch prepared before"))
            await StageOnAsync(it.Leaf.Grain, change, 2, it.Key);
        // It has its stamp before both, and gets into the row once both are prepared.
        var late = new TaskCompletionSource();
        it.Leaf.Writer!.HoldAppends = late;
        var write = changed.StartsWith("a late write") ? it.WriteAsync(it.Key, 2) : Task.CompletedTask;
        it.Leaf.Writer.HoldAppends = null;
        var a = await ReplaceAsync(it, first);
        if (changed == "a batch before")
            await StageOnAsync(it.Leaf.Grain, change, 2, it.Key);
        var held = new TaskCompletionSource();
        (it.Leaf.Writer.HoldReplies, it.Leaf.Writer.HoldAppends) = (prepare == "waits for the answer" ? held : null, prepare == "is on its way" ? held : null);
        var logging = second == "a delete" ? StageDeleteAsync(it, b, it.Key) : StageWholeCounterAsync(it, b, 64);
        (it.Leaf.Writer.HoldReplies, it.Leaf.Writer.HoldAppends) = (null, null);
        var expected = second == "a delete" ? 0 : 64;
        late.SetResult();
        await write;
        if (changed.StartsWith("a batch"))
            await it.CommitAsync(change);
        if (changed.StartsWith("before"))
        {
            await it.WriteAsync(it.Key, BesideAmount);
            expected += BesideAmount;
        }

        await it.CommitAsync(a);
        if (changed.EndsWith("after"))
        {
            await it.WriteAsync(it.Key, LastAmount);
            expected += LastAmount;
        }

        held.SetResult();
        await logging;
        await it.CommitAsync(b);

        Assert.That(await it.ReadAsync(it.Key) ?? 0, Is.EqualTo(expected), "at once");
        await it.PadAsync();
        if (how == "is rebuilt")
            await RebuildAsync(it);
        Assert.That((how is "open" or "is rebuilt" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key)) ?? 0, Is.EqualTo(expected), how);
    }

    /// <summary>
    /// A batch's delete is prepared and ends while an older change is still being logged. The change is gone with what was there, as if the leaf had held
    /// its prepare by then, and it does not disappear only when the leaf opens again.
    /// </summary>
    [Test]
    public async Task A_change_that_is_still_being_logged_when_a_later_batchs_delete_ends_is_deleted_too(
        [Values] bool hasLanded, [Values] bool inOneCall, [Values] bool hadAmount, [Values("nothing", "a write", "is prepared again", "is prepared again beside the first")] string after,
        [Values] bool isReplicated, [Values("open", "opens from the log", "opens from a snapshot", "is rebuilt")] string how)
    {
        var it = isReplicated ? new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { UndeclaredIn = "east" }
            : new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        if (hadAmount)
            await it.WriteAsync(it.Key, OldAmount);
        var (change, deletes) = (Guid.NewGuid(), Guid.NewGuid());
        var held = new TaskCompletionSource();
        (it.Leaf.Writer!.HoldReplies, it.Leaf.Writer.HoldAppends) = (hasLanded ? held : null, hasLanded ? null : held);
        var logging = StageChangeAsync();
        (it.Leaf.Writer.HoldReplies, it.Leaf.Writer.HoldAppends) = (null, null);
        Assert.That(logging.IsCompleted, Is.False, "precondition: the change is being logged");
        await StageDeleteAsync(it, deletes, it.Key);
        await it.CommitAsync(deletes);
        int? expected = null;
        if (after == "a write")
        {
            await it.WriteAsync(it.Key, BesideAmount);
            expected = BesideAmount;
        }

        if (after == "is prepared again")
        {
            held.SetException(new TimeoutException("no answer"));
            await Assert.ThatAsync(async () => await logging, Throws.InstanceOf<TimeoutException>());
            await StageChangeAsync();
            expected = 2;
        }
        else if (after == "is prepared again beside the first")
        {
            await StageChangeAsync();
            expected = 2;
            held.SetResult();
            await logging;
        }
        else
        {
            held.SetResult();
            await logging;
        }

        await it.CommitAsync(change);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "at once");
        await it.PadAsync();
        if (how == "is rebuilt")
            await RebuildAsync(it);
        Assert.That(how is "open" or "is rebuilt" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected), how);

        async Task StageChangeAsync()
        {
            if (!inOneCall)
            {
                await StageOnAsync(it.Leaf.Grain, change, 2, it.Key);
                return;
            }

            string[] keys = [it.Key, DeferredWorkKey(1, 41)];
            using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
            using var changes = LatticeAtomicBatchContext.With((2, 0), null, keys.ToDictionary(static key => key, static _ => GCounterDeltaBytes("r2", 2)), null);
            using var kinds = LatticeStagedKindContext.With(keys.ToDictionary(static key => key, static _ => LatticeMergeMode.GCounter));
            await PrepareAsync(it.Leaf.Grain, change, GCounterState(("r2", 2)), keys);
        }
    }

    /// <summary>Many changes are kept as their sum.</summary>
    [Test]
    public async Task More_changes_beside_a_batch_than_are_kept_singly_are_not_lost([Values(-1, 0, 1)] int over)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 1);
        var replaces = await ReplaceAsync(it, "a delete");
        var changes = BPlusLeafGrain.MaxChangesBesideBatch + over;
        for (var i = 0; i < changes; i++)
            await it.WriteAsync(it.Key, 1000 + i);
        await it.CommitAsync(replaces);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(Enumerable.Range(1000, changes).Sum()));
    }
}
