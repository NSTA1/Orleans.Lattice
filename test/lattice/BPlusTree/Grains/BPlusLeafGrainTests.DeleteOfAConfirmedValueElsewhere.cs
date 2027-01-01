using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A leaf divides while a batch is open. The batch is confirmed, and the new leaf deletes the key before the batch's end has
/// brought the value there (issue #7136).
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task A_delete_on_a_new_leaf_covers_a_confirmed_value_that_is_still_on_its_way(
        [Values("counter", "plain value")] string kind, [Values("single", "range", "batch")] string delete, [Values] bool hasRow,
        [Values("no", "before the end", "from a snapshot", "from an older snapshot")] string opensAgain)
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        if (hasRow)
            await WriteAsync(pair.Donor.Grain);
        if (kind == "counter")
            await StageOnAsync(pair.Donor.Grain, a, 2, key);
        else
            await StageValueAsync(pair.Donor.Grain, a, key);
        await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(key, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: the key has moved");

        decided.Add(a);
        var born = pair.Born;
        if (opensAgain == "from an older snapshot")
            await StoreSnapshotAsync();
        switch (delete)
        {
            case "single":
                Assert.That(await born.Grain.DeleteAsync(key), Is.True, "the value was confirmed, so there was one to delete");
                break;
            case "range":
                Assert.That((await DeleteRangeAsTheTreeAsync(born.Grain, "m06w", "m06y")).Deleted, Is.EqualTo(1));
                break;
            default:
                await StageOnAsync(born.Grain, b, null, key);
                decided.Add(b);
                await born.Grain.ApplyTxTerminalAsync(b, committed: true);
                break;
        }

        Assert.That(await born.Grain.GetAsync(key), Is.Null, "right after the delete");
        if (opensAgain != "no")
        {
            if (opensAgain == "from a snapshot")
                await StoreSnapshotAsync();

            await OpenAgainAsync();
            Assert.That(await born.Grain.GetAsync(key), Is.Null, "opened again");
        }

        await pair.Donor.Grain.ApplyTxTerminalAsync(a, committed: true);
        Assert.That(await born.Grain.GetAsync(key), Is.Null, "the batch's end has come");
        await OpenAgainAsync();
        Assert.That(await born.Grain.GetAsync(key), Is.Null, "and the leaf has opened again");

        await WriteAsync(born.Grain);
        Assert.That(await born.Grain.GetAsync(key), Is.Not.Null, "a later write");
        if (kind == "counter")
            Assert.That(await ReadCounterAsync(born.Grain, key), Is.EqualTo(8));

        Task WriteAsync(BPlusLeafGrain leaf) => kind == "counter"
            ? leaf.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8))
            : leaf.SetAsync(key, DeferredWorkValue("before"));

        async Task StoreSnapshotAsync()
        {
            born.OnSave = null;
            await born.Grain.DriveStarvedCheckpointAsync();
            Assert.That(born.Stored, Is.Not.Null, "precondition: a snapshot is stored");
            born.OnSave = static _ => LeafSnapshotSaveOutcome.Declined;
        }

        async Task OpenAgainAsync()
        {
            born.Crash();
            await born.ActivateAsync();
        }
    }

    /// <summary>
    /// The confirmed batch has replaced the change of an older one, which is decided only after the delete. The change is gone with what replaced it, so the delete must not name it as open: it would come back, or a
    /// read would wait for it (issue #7131).
    /// </summary>
    [Test]
    public async Task A_delete_on_a_new_leaf_leaves_nothing_of_a_change_that_the_confirmed_batch_had_replaced(
        [Values] bool isReplacedByDelete, [Values] bool range, [Values] bool hasSnapshotFromBefore, [Values("no", "before the change is decided", "after that")] string opensAgain, [Values] bool changeEndsFirst)
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        var (change, replaces) = (Guid.NewGuid(), Guid.NewGuid());
        // Without a row and without a value on its way there would be nothing to delete.
        if (isReplacedByDelete)
            await pair.Donor.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8));
        await StageOnAsync(pair.Donor.Grain, change, 2, key);
        if (isReplacedByDelete)
            await StageOnAsync(pair.Donor.Grain, replaces, null, key);
        else
            await StageValueAsync(pair.Donor.Grain, replaces, key);
        await pair.DivideAsync();
        var born = pair.Born;
        if (hasSnapshotFromBefore)
        {
            born.OnSave = null;
            await born.Grain.DriveStarvedCheckpointAsync();
            Assert.That(born.Stored, Is.Not.Null, "precondition: a snapshot is stored");
            born.OnSave = static _ => LeafSnapshotSaveOutcome.Declined;
        }

        decided.Add(replaces);
        if (range)
            await DeleteRangeAsTheTreeAsync(born.Grain, "m06w", "m06y");
        else
            await born.Grain.DeleteAsync(key);
        if (opensAgain == "before the change is decided")
            await OpenAgainAsync();
        decided.Add(change);
        if (opensAgain == "after that")
            await OpenAgainAsync();

        Assert.That(await born.Grain.GetAsync(key), Is.Null, "both are decided");
        foreach (var ends in changeEndsFirst ? new[] { change, replaces } : [replaces, change])
            await pair.Donor.Grain.ApplyTxTerminalAsync(ends, committed: true);
        Assert.That(await born.Grain.GetAsync(key), Is.Null, "both ends have come");
        await OpenAgainAsync();
        Assert.That(await born.Grain.GetAsync(key), Is.Null, "and the leaf has opened again");

        async Task OpenAgainAsync()
        {
            born.Crash();
            await born.ActivateAsync();
        }
    }

    /// <summary>
    /// The delete comes before either batch is decided, and names both as open. The old leaf then hands on the value or delete of the later one, which the delete is newer than. The new leaf passes it over, and with it goes the older change that
    /// it had replaced (issue #7131).
    /// </summary>
    [Test]
    public async Task What_a_new_leaf_passes_over_takes_the_older_change_with_it([Values] bool isDelete, [Values] bool range, [Values] bool hasSnapshotFromBefore, [Values] bool opensAgain, [Values] bool changeEndsFirst)
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        await pair.Donor.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8));
        var (change, value) = (Guid.NewGuid(), Guid.NewGuid());
        await StageOnAsync(pair.Donor.Grain, change, 2, key);
        if (isDelete)
            await StageOnAsync(pair.Donor.Grain, value, null, key);
        else
            await StageValueAsync(pair.Donor.Grain, value, key);
        await pair.DivideAsync();
        var born = pair.Born;
        if (range)
            await DeleteRangeAsTheTreeAsync(born.Grain, "m06w", "m06y");
        else
            await born.Grain.DeleteAsync(key);
        if (hasSnapshotFromBefore)
        {
            born.OnSave = null;
            await born.Grain.DriveStarvedCheckpointAsync();
            Assert.That(born.Stored, Is.Not.Null, "precondition: a snapshot is stored");
            born.OnSave = static _ => LeafSnapshotSaveOutcome.Declined;
        }

        decided.Add(value);
        await CarryOutAsync(pair, value);
        if (opensAgain)
            await OpenAgainAsync();
        decided.Add(change);
        Assert.That(await born.Grain.GetAsync(key), Is.Null, "both are decided");
        foreach (var ends in changeEndsFirst ? new[] { change, value } : [value, change])
            await pair.Donor.Grain.ApplyTxTerminalAsync(ends, committed: true);
        Assert.That(await born.Grain.GetAsync(key), Is.Null, "both ends have come");
        await OpenAgainAsync();
        Assert.That(await born.Grain.GetAsync(key), Is.Null, "and the leaf has opened again");

        async Task OpenAgainAsync()
        {
            born.Crash();
            await born.ActivateAsync();
        }
    }

    /// <summary>A batch that is not decided when the delete comes adds its value after it, as on the leaf that has the prepare.</summary>
    [Test]
    public async Task A_delete_on_a_new_leaf_leaves_a_batch_alone_that_is_not_confirmed_yet([Values] bool range)
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        await pair.Donor.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8));
        var a = Guid.NewGuid();
        await StageOnAsync(pair.Donor.Grain, a, 2, key);
        await pair.DivideAsync();

        if (range)
            await DeleteRangeAsTheTreeAsync(pair.Born.Grain, "m06w", "m06y");
        else
            await pair.Born.Grain.DeleteAsync(key);
        decided.Add(a);
        await pair.Donor.Grain.ApplyTxTerminalAsync(a, committed: true);
        Assert.That(await ReadCounterAsync(pair.Born.Grain, key), Is.EqualTo(2));
        pair.Born.Crash();
        await pair.Born.ActivateAsync();
        Assert.That(await ReadCounterAsync(pair.Born.Grain, key), Is.EqualTo(2), "opened again");
    }

    /// <summary>
    /// The value comes while the delete is being logged, or the delete while the value is. Whichever is stored last, the key has
    /// to go: the batch was confirmed before the delete was called.
    /// </summary>
    [Test]
    public async Task A_delete_on_a_new_leaf_covers_a_confirmed_value_that_comes_at_the_same_time(
        [Values("counter", "plain value")] string kind, [Values] bool range, [Values] bool hasRow,
        [Values("the delete", "the value")] string isBeingLogged, [Values] bool isInTheLogAlready)
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        var a = Guid.NewGuid();
        if (kind == "counter")
        {
            if (hasRow)
                await pair.Donor.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8));
            await StageOnAsync(pair.Donor.Grain, a, 2, key);
        }
        else
        {
            if (hasRow)
                await pair.Donor.Grain.SetAsync(key, DeferredWorkValue("before"));
            await StageValueAsync(pair.Donor.Grain, a, key);
        }

        await pair.DivideAsync();
        decided.Add(a);

        var logged = new TaskCompletionSource();
        var writer = pair.Born.Writer!;
        (writer.HoldReplies, writer.HoldAppends) = isInTheLogAlready ? (logged, null) : ((TaskCompletionSource?)null, logged);
        var first = isBeingLogged == "the delete" ? DeleteAsync() : EndAsync();
        Assert.That(first.IsCompleted, Is.False, "precondition: it is being logged");
        (writer.HoldReplies, writer.HoldAppends) = (null, null);
        await (isBeingLogged == "the delete" ? EndAsync() : DeleteAsync());
        logged.SetResult();
        await first;
        Assert.That(await pair.Born.Grain.GetAsync(key), Is.Null);

        pair.Born.Crash();
        await pair.Born.ActivateAsync();
        Assert.That(await pair.Born.Grain.GetAsync(key), Is.Null, "opened again");

        Task EndAsync() => pair.Donor.Grain.ApplyTxTerminalAsync(a, committed: true);

        async Task DeleteAsync()
        {
            if (range)
                Assert.That((await DeleteRangeAsTheTreeAsync(pair.Born.Grain, "m06w", "m06y")).Deleted, Is.EqualTo(1));
            else
                Assert.That(await pair.Born.Grain.DeleteAsync(key), Is.True);
        }
    }

    /// <summary>Whether the value matches cannot be told without it, so the delete is refused, and the caller asks again.</summary>
    [Test]
    public async Task A_range_delete_with_a_condition_waits_for_a_confirmed_value_that_is_still_on_its_way()
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        var a = Guid.NewGuid();
        await StageValueAsync(pair.Donor.Grain, a, key);
        await pair.DivideAsync();
        decided.Add(a);

        var condition = LatticePredicateNode.Compare(
            LatticeComparisonOperator.Equal, LatticePredicateNode.Member("Score"), LatticePredicateNode.Const(LatticeConstant.Integer(1)));
        await Assert.ThatAsync(() => DeleteRangeAsTheTreeAsync(pair.Born.Grain, "m06w", "m06y", condition), Throws.InstanceOf<StaleShardRoutingException>());
        await pair.Donor.Grain.ApplyTxTerminalAsync(a, committed: true);
        Assert.That((await DeleteRangeAsTheTreeAsync(pair.Born.Grain, "m06w", "m06y", condition)).Deleted, Is.EqualTo(1));
    }

    /// <summary>A delete that is repeated under its idempotency key has its old stamp, and leaves what was prepared after that.</summary>
    [Test]
    public async Task A_delete_with_an_older_stamp_leaves_a_confirmed_value_that_was_prepared_after_it([Values] bool range)
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        var stamp = HybridLogicalClock.Tick(await pair.Donor.Grain.GetClockAsync());
        await pair.Donor.Grain.SetAsync("m05", DeferredWorkValue("later"));
        var a = Guid.NewGuid();
        await StageOnAsync(pair.Donor.Grain, a, 2, key);
        await pair.DivideAsync();
        decided.Add(a);
        using (LatticeHlcOverrideContext.With(stamp))
        using (LatticeFreshStampContext.Begin())
        {
            if (range)
                await pair.Born.Grain.DeleteRangeAsync("m06w", "m06y");
            else
                await pair.Born.Grain.DeleteAsync(key);
        }

        await pair.Donor.Grain.ApplyTxTerminalAsync(a, committed: true);
        Assert.That(await ReadCounterAsync(pair.Born.Grain, key), Is.EqualTo(2));
    }

    /// <summary>
    /// A range delete as the tree sends it to a leaf: with a stamp above the clocks of all leaves it reaches, made for this
    /// call. Counters that were changed since are deleted one by one, with stamps of their own.
    /// </summary>
    private static async Task<RangeDeleteResult> DeleteRangeAsTheTreeAsync(
        BPlusLeafGrain leaf, string startInclusive, string endExclusive, LatticePredicateNode? predicate = null, HybridLogicalClock? stamp = null)
    {
        RangeDeleteResult result;
        using (LatticeHlcOverrideContext.With(stamp ?? HybridLogicalClock.Tick(await leaf.GetClockAsync())))
        using (LatticeFreshStampContext.Begin())
            result = await leaf.DeleteRangeAsync(startInclusive, endExclusive, predicate);
        foreach (var key in predicate is null ? result.NewerCrdtKeys ?? [] : [])
            await leaf.DeleteAsync(key);
        return result;
    }

    /// <summary>A batch prepares a plain value, with its stamp marked as every build since v10.0.0 does.</summary>
    private static async Task StageValueAsync(BPlusLeafGrain leaf, Guid batch, string key)
    {
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
        await PrepareAsync(leaf, batch, """{"Score":1}"""u8.ToArray(), key);
    }
}
