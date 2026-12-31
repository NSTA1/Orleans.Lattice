using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>Several batches are open on one counter, and some of them replace or delete it (issue #7182). They count in the order in which they were prepared.</summary>
public partial class BPlusLeafGrainTests
{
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
}
