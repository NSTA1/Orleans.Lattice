using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>A conditional write finds a batch that has been decided and whose end has not come yet (issue #7182). It builds on what the end leaves.</summary>
public partial class BPlusLeafGrainTests
{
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
}
