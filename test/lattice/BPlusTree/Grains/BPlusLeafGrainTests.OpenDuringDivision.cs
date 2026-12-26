using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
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
        [Values] bool openedFromSnapshotInBetween,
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
        if (openedFromSnapshotInBetween)
        {
            await StoreSnapshotOfAllReadAsync(it);
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }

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
        // As when the snapshot is discarded: the log alone has to say it, the old leaf's prepare included.
        if (openedFromSnapshotInBetween)
            it.Leaf.Stored!.SnapshotOffset = (it.Leaf.Stored.SnapshotOffsetsByPartition = [-1, -1])[0];

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(3));
    }

    /// <summary>
    /// The value's record is being logged when the range delete comes. Another one, logged after it, was
    /// answered first, so the delete records an offset above it. The value arrived after the delete all the same.
    /// </summary>
    [Test]
    public Task What_a_batch_was_logging_when_a_range_delete_came_reads_the_same_after_an_opening(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode,
        [Values("carried", "handed on at an opening")] string value, [Values("logged before the delete", "logged after the delete")] string order,
        [Values] bool anotherOneWasFaster, [Values] bool deleteAnsweredFirst, [ValueSource(nameof(WaysToReadTheLog))] string how, [Values(0, 1)] int rangeIn) => OneTurnAtATimeAsync(async () =>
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
    });

    /// <summary>
    /// An opening leaf hands on a change of a counter while a range delete of it is being logged here. The
    /// delete removes the amount it found, and the change counts on its own.
    /// </summary>
    [Test]
    public Task A_change_handed_on_while_a_range_delete_is_being_logged_is_added_after_it(
        [Values] bool deleteCameFirst, [ValueSource(nameof(WaysToReadTheLog))] string how, [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast) => OneTurnAtATimeAsync(async () =>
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
    });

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
        [Values("not opened", "opened from the log", "opened from a snapshot")] string inBetween, [Values] bool range, [ValueSource(nameof(WaysToReadTheLog))] string how,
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
        if (inBetween != "not opened")
        {
            if (inBetween.EndsWith("snapshot"))
                await StoreSnapshotOfAllReadAsync(it);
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
        if (inBetween.EndsWith("snapshot"))
            it.Leaf.Stored!.SnapshotOffset = (it.Leaf.Stored.SnapshotOffsetsByPartition = [-1, -1])[0];

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(3));
    }

    /// <summary>A snapshot that says that everything logged so far is in its rows.</summary>
    private static async Task StoreSnapshotOfAllReadAsync(DeletedBatchLeaf it)
    {
        await StoreSnapshotAsync(it);
        it.Leaf.Stored!.SnapshotOffsetsByPartition = [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset)];
        it.Leaf.Stored.SnapshotOffset = it.Leaf.Stored.SnapshotOffsetsByPartition[0];
    }

    /// <summary>The snapshot names a batch as open elsewhere that has ended here: what a delete removes stays deleted all the same.</summary>
    [Test]
    public async Task A_batch_named_as_open_elsewhere_after_its_end_brings_nothing_back(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode, [Values] bool range,
        [ValueSource(nameof(WaysToReadTheLog))] string how, [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast)
    {
        var it = new DeletedBatchLeaf(mode, range, rangeIn, readLast);
        await it.OpenAsync();
        var prepared = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var batch = await HandOnAsync(it, 3, prepared);
        await StoreSnapshotOfAllReadAsync(it);
        Assert.That(it.Leaf.Stored!.BatchesOpenElsewhere, Is.Null, "precondition: the leaf itself does not name it");
        it.Leaf.Stored.BatchesOpenElsewhere = new() { [it.Key] = [batch] };
        it.Leaf.Stored.StampsOfBatchesOpenElsewhere = [new(it.Key, batch, prepared)];
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(3), "precondition: held by the snapshot");
        await it.DeleteAsync();
        await it.PadAsync();
        it.Leaf.Stored!.SnapshotOffset = (it.Leaf.Stored.SnapshotOffsetsByPartition = [-1, -1])[0];

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.Null);
    }

    /// <summary>What a snapshot names goes when the batch ends here, however it ends.</summary>
    [Test]
    public async Task A_snapshot_names_a_batch_as_open_elsewhere_until_it_ends_here(
        [Values("open", "committed", "aborted", "handed on")] string end, [Values] bool openedInBetween)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, 0, 1);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        var prepared = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        await it.Leaf.Grain.MarkSagaShadowAsync(batch, [it.Key]);
        if (openedInBetween)
        {
            await StoreSnapshotOfAllReadAsync(it);
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }

        switch (end)
        {
            case "committed":
                await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [it.Key] = [3] });
                break;
            case "aborted":
                await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: false);
                break;
            case "handed on":
                await it.Leaf.Grain.ApplyPreparedReplayCommitAsync(batch, [new() { TransactionId = batch, Key = it.Key, Value = [3], Timestamp = prepared, StampIsOriginal = true }], prepared);
                break;
        }

        await StoreSnapshotAsync(it);

        Assert.That(it.Leaf.Stored!.BatchesOpenElsewhere?.ContainsKey(it.Key) == true, Is.EqualTo(end == "open"));
    }

    /// <summary>The leaf opened from a snapshot, so it has no marker any more, and then divides: the new leaf's delete still leaves the key alone.</summary>
    [Test]
    public async Task A_division_passes_on_which_batches_are_open_elsewhere([Values] bool bornLeafOpensAgain)
    {
        var pair = new DividingPair();
        await pair.WriteAsync();
        await pair.Donor.Grain.MarkSagaShadowAsync(Guid.NewGuid(), ["m06x"]);
        await pair.Donor.Grain.SetAsync("m05", DeferredWorkValue("more"));
        await pair.Donor.Grain.CaptureSnapshotAsync();
        Assert.That(pair.Donor.Stored?.BatchesOpenElsewhere?.Keys, Is.EqualTo(new[] { "m06x" }), "precondition: in the snapshot");
        pair.Donor.Crash();
        await pair.Donor.ActivateAsync();
        await pair.DivideAsync();
        Assert.That(string.CompareOrdinal("m06x", pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: the key moved");
        Assert.That(pair.Births[0].ReadPositionsAtBirth, Is.Null, "the new leaf has to find the batch's prepare in the log");
        if (bornLeafOpensAgain)
        {
            pair.Born.OnSave = _ => LeafSnapshotSaveOutcome.Kept;
            await pair.Born.Grain.CaptureSnapshotAsync();
            Assert.That(pair.Born.Stored?.BatchesOpenElsewhere?.ContainsKey("m06x"), Is.True, "precondition: in the new leaf's snapshot");
            pair.Born.Crash();
            await pair.Born.ActivateAsync();
        }

        await pair.Born.Grain.DeleteRangeAsync("m00", "n");

        var deletes = new List<LatticeMutation>();
        foreach (var wal in pair.Born.Wal)
        {
            wal.MaxRecordsPerSlice = 10_000;
            deletes.AddRange((await wal.Coordinator.ReadSliceAsync(-1, wal.NewestOffset, 10_000)).Select(static entry => entry.Mutation).Where(static record => record.Kind == MutationKind.DeleteRange));
        }

        Assert.That(deletes.Single().MatchedKeys, Is.Not.Empty.And.Not.Contain("m06x"));
    }

    /// <summary>
    /// The leaf had opened from a snapshot while the batch was open elsewhere. Its next opening, from the
    /// log, is cut short at each of its reads in turn, and the one after it goes on from there.
    /// </summary>
    [Test]
    public async Task What_a_batch_open_elsewhere_brought_is_right_after_an_opening_that_was_cut_short_at_any_read(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode, [Values] bool deletedAfterwards,
        [Values(0, 1)] int rangeIn, [Values(0, 1)] int readLast)
    {
        for (var cut = 1; ; cut++)
        {
            var it = new DeletedBatchLeaf(mode, range: true, rangeIn, readLast);
            await it.OpenAsync();
            var batch = Guid.NewGuid();
            var prepared = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
            PendingMutationSnapshot change = new()
            {
                TransactionId = batch, Key = it.Key, Timestamp = prepared, StampIsOriginal = true, Mode = mode,
                Value = it.IsPlain ? [3] : "staged"u8.ToArray(), Delta = it.IsPlain ? null : GCounterDeltaBytes("r3", 3),
            };
            Log(it.Leaf, 1, BuildPreparedSet(batch, it.Key, change.Value!) with
            {
                Timestamp = prepared, PrepareStampOriginal = true, IsMigrated = true, Mode = mode, Delta = change.Delta,
            });
            await it.Leaf.Grain.MarkSagaShadowAsync(batch, [it.Key]);
            await StoreSnapshotOfAllReadAsync(it);
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
            var other = Guid.NewGuid();
            using (LatticeOriginalPrepareStampContext.With(new() { [it.Neighbour] = HybridLogicalClock.Tick(prepared) }))
                await it.PrepareAsync(other, 4, it.Neighbour);
            await it.CommitAsync(other);
            await it.DeleteAsync();
            await it.Leaf.Grain.ApplyPreparedReplayCommitAsync(batch, [change], prepared);
            it.LogCommit(batch);
            if (deletedAfterwards)
                await it.DeleteAsync();
            int? expected = deletedAfterwards ? null : 3;
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "precondition: the open leaf");
            await it.PadAsync();
            it.Leaf.Stored!.SnapshotOffset = (it.Leaf.Stored.SnapshotOffsetsByPartition = [-1, -1])[0];
            it.Leaf.Crash();

            var wasCut = await it.OpenCutShortAsync(cut);

            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), $"cut at read {cut}");
            if (!wasCut)
            {
                Assert.That(cut, Is.GreaterThan(2), "precondition: some openings were cut short");
                return;
            }
        }
    }
}
