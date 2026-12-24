using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A leaf divides while a batch is open. The new leaf has no prepare of a key it got, only a marker
/// for the batch, and receives the value when the batch commits. A range delete it logs in between
/// found nothing on that key, and must not remove the value when the leaf opens again (issues #7006, #7043).
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task What_a_batch_open_during_a_division_commits_stays_under_an_earlier_range_delete_of_the_new_leaf(
        [Values("as a value", "as a prepare")] string arrives, [Values] bool ofAnotherCluster, [Values] bool tookInAnotherOne,
        [ValueSource(nameof(WaysToReadTheLog))] string how, [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, rangeIn, readLast);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        var prepared = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        // The old leaf's record, which this one reads when it opens.
        Log(it.Leaf, 1, BuildPreparedSet(batch, it.Key, [3]) with
        {
            Timestamp = prepared, PrepareStampOriginal = !ofAnotherCluster, OriginClusterId = ofAnotherCluster ? "cluster-a" : null,
        });
        await it.Leaf.Grain.MarkSagaShadowAsync(batch, [it.Key]);
        if (tookInAnotherOne)
        {
            var other = Guid.NewGuid();
            using (LatticeOriginalPrepareStampContext.With(new() { [it.Neighbour] = HybridLogicalClock.Tick(prepared) }))
                await it.PrepareAsync(other, 4, it.Neighbour);
            await it.CommitAsync(other);
        }

        await it.DeleteAsync();
        Assert.That(await it.ReadAsync(it.Neighbour), Is.Null, "precondition: the range delete was logged");
        if (arrives == "as a value")
        {
            it.LogCommit(batch);
            using (LatticeOriginContext.With(ofAnotherCluster ? "cluster-a" : null))
            using (LatticeOriginalPrepareStampContext.With(new() { [it.Key] = prepared }))
                await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [it.Key] = [3] });
        }
        else if (ofAnotherCluster)
        {
            await PrepareReplicatedAsync(it, batch, prepared, passedOn: true);
            await it.CommitAsync(batch);
        }
        else
        {
            using (LatticeOriginalPrepareStampContext.With(new() { [it.Key] = prepared }))
                await it.PrepareAsync(batch, 3);
            await it.CommitAsync(batch);
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(3), "precondition: the open leaf");
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(3));
    }

    /// <summary>
    /// The value's record is being logged when the range delete comes. Another one, logged after it, was
    /// answered first, so the delete records an offset above it. The value arrived after the delete all the same.
    /// </summary>
    [Test]
    public async Task What_a_batch_was_logging_when_a_range_delete_came_reads_the_same_after_an_opening(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode,
        [Values("carried", "handed on at an opening")] string value, [Values("logged before the delete", "logged after the delete")] string order,
        [Values] bool anotherOneWasFaster, [Values] bool deleteAnsweredFirst, [ValueSource(nameof(WaysToReadTheLog))] string how, [Values(0, 1)] int rangeIn)
    {
        var it = new DeletedBatchLeaf(mode, range: true, rangeIn, 1);
        await it.OpenAsync();
        var writer = it.Leaf.Writer!;
        var batch = Guid.NewGuid();
        var stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var valueAnswer = new TaskCompletionSource();
        if (order == "logged before the delete")
            writer.HoldReplies = valueAnswer;
        else
            writer.HoldAppends = valueAnswer;
        var arriving = value == "carried" ? CarriedAsync() : it.Leaf.Grain.ApplyPreparedReplayCommitAsync(batch, [Prepared()], stamp);
        (writer.HoldReplies, writer.HoldAppends) = (null, null);
        if (anotherOneWasFaster)
        {
            var other = Guid.NewGuid();
            using (LatticeOriginalPrepareStampContext.With(new() { [it.Neighbour] = HybridLogicalClock.Tick(stamp) }))
                await it.PrepareAsync(other, 4, it.Neighbour);
            await it.CommitAsync(other);
        }

        var deleteAnswer = writer.HoldReplies = new TaskCompletionSource();
        var delete = it.DeleteAsync();
        writer.HoldReplies = null;
        foreach (var (answer, call) in deleteAnsweredFirst ? new[] { (deleteAnswer, delete), (valueAnswer, arriving) } : [(valueAnswer, arriving), (deleteAnswer, delete)])
        {
            answer.SetResult();
            // The end of a batch of changes waits for a delete of its key.
            if (call != arriving || deleteAnsweredFirst)
                await call;
        }

        await arriving;
        if (value == "carried")
            await it.CommitAsync(batch);
        else
            it.LogCommit(batch);
        var shown = await it.ReadAsync(it.Key);
        Assert.That(shown, Is.EqualTo(3), "precondition: acknowledged after the delete");
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(shown));

        async Task CarriedAsync()
        {
            using (LatticeOriginalPrepareStampContext.With(new() { [it.Key] = stamp }))
                await it.PrepareAsync(batch, 3);
        }

        PendingMutationSnapshot Prepared() => new()
        {
            TransactionId = batch, Key = it.Key, Timestamp = stamp, StampIsOriginal = true, Mode = mode,
            Value = it.IsPlain ? [3] : "staged"u8.ToArray(), Delta = it.IsPlain ? null : GCounterDeltaBytes("r3", 3),
        };
    }

    /// <summary>
    /// An opening leaf hands on a change of a counter while a range delete of it is being logged here. The
    /// delete removes the amount it found, and the change counts on its own.
    /// </summary>
    [Test]
    public async Task A_change_handed_on_while_a_range_delete_is_being_logged_is_added_after_it(
        [Values] bool deleteCameFirst, [ValueSource(nameof(WaysToReadTheLog))] string how, [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, rangeIn, readLast);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 3);
        var writer = it.Leaf.Writer!;
        var batch = Guid.NewGuid();
        var stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var (deleteAnswer, changeAnswer) = (new TaskCompletionSource(), new TaskCompletionSource());
        Task? delete = null, change = null;
        foreach (var isDelete in new[] { deleteCameFirst, !deleteCameFirst })
        {
            writer.HoldReplies = isDelete ? deleteAnswer : changeAnswer;
            if (isDelete)
                delete = it.DeleteAsync();
            else
                change = it.Leaf.Grain.ApplyPreparedReplayCommitAsync(batch, [Prepared()], stamp);
            writer.HoldReplies = null;
        }

        changeAnswer.SetResult();
        deleteAnswer.SetResult();
        await Task.WhenAll(delete!, change!);
        it.LogCommit(batch);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(5), "the open leaf");
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(5));

        PendingMutationSnapshot Prepared() => new()
        {
            TransactionId = batch, Key = it.Key, Timestamp = stamp, StampIsOriginal = true, Mode = LatticeMergeMode.GCounter,
            Value = "staged"u8.ToArray(), Delta = GCounterDeltaBytes("r5", 5),
        };
    }

    /// <summary>A change that was handed on waits for a delete that is being logged, and no longer than that: the delete fails, and the change is added.</summary>
    [Test]
    public async Task A_change_handed_on_is_added_when_the_range_delete_it_waits_for_fails([Values] bool reopen)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 1);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 3);
        var batch = Guid.NewGuid();
        var stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var append = it.Leaf.Writer!.HoldAppends = new TaskCompletionSource();
        var delete = it.DeleteAsync();
        it.Leaf.Writer!.HoldAppends = null;
        var change = it.Leaf.Grain.ApplyPreparedReplayCommitAsync(batch, [new()
        {
            TransactionId = batch, Key = it.Key, Timestamp = stamp, StampIsOriginal = true, Mode = LatticeMergeMode.GCounter,
            Value = "staged"u8.ToArray(), Delta = GCounterDeltaBytes("r5", 5),
        }], stamp);
        Assert.That(change.IsCompleted, Is.False, "precondition: it waits");

        append.SetException(new IOException("the log"));
        Assert.That(async () => await delete, Throws.Exception);
        await change.WaitAsync(TimeSpan.FromSeconds(10));
        it.LogCommit(batch);
        if (reopen)
        {
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(8));
    }

    /// <summary>
    /// The counter's row moved here while a batch was open on it, and lies above the batch's prepare in
    /// the log. The delete says that it found what the row holds. The batch is not among that, and the
    /// change it brings later stays.
    /// </summary>
    [Test]
    public async Task A_batch_open_when_a_counter_moved_here_still_counts_after_a_delete(
        [Values] bool openedInBetween, [Values] bool range, [ValueSource(nameof(WaysToReadTheLog))] string how,
        [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast)
    {
        var old = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range, rangeIn, readLast);
        await old.OpenAsync();
        await old.WriteAsync(old.Key, 2);
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range, rangeIn, readLast);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        var prepared = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        Log(it.Leaf, 1, BuildPreparedSet(batch, it.Key, "staged"u8.ToArray()) with
        {
            Timestamp = prepared, PrepareStampOriginal = true, IsMigrated = true, Mode = LatticeMergeMode.GCounter, Delta = GCounterDeltaBytes("r3", 3),
        });
        await it.Leaf.Grain.MarkSagaShadowAsync(batch, [it.Key]);
        await it.Leaf.Grain.MergeEntriesAsync(new() { [it.Key] = old.Leaf.Grain.EntriesForTest[old.Key] });
        if (openedInBetween)
        {
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }

        await it.DeleteAsync();
        await it.Leaf.Grain.ApplyPreparedReplayCommitAsync(batch, [new()
        {
            TransactionId = batch, Key = it.Key, Timestamp = prepared, StampIsOriginal = true, Mode = LatticeMergeMode.GCounter,
            Value = "staged"u8.ToArray(), Delta = GCounterDeltaBytes("r3", 3),
        }], prepared);
        it.LogCommit(batch);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(3), "precondition: the open leaf");
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(3));
    }
}
