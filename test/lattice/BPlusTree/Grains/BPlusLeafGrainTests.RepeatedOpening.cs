using Microsoft.Extensions.Logging;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using NSubstitute.Extensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// An opening that is cancelled part way is tried again by the same activation. Where the log is
/// trimmed the second attempt loads the snapshot in place of the rows the first had built, so
/// nothing the first attempt applied may still count as applied.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const int RepeatedOpeningBatches = 4;

    /// <summary>
    /// The prepares of four acknowledged batches lie in partition 1, their commits in partition 0.
    /// The first attempt stores a snapshot once it has applied <paramref name="held"/> commits; it
    /// claims past every prepare and names those it lacks. It is cut after <paramref name="applied"/>
    /// commits, and the store fails the snapshot it offers on its way out. No registry remembers
    /// the batches.
    /// </summary>
    [Test, Combinatorial]
    public async Task Committed_batches_survive_an_opening_that_is_cut_and_tried_again(
        [Values] bool commitsApplyWhileReading, [Values(0, 2)] int held, [Range(0, RepeatedOpeningBatches)] int applied)
    {
        if (held > applied || (!commitsApplyWhileReading && held > 0))
            Assert.Pass("A cut cannot precede the snapshot, and pass 2 stores none.");

        var leaf = await StopWithBatchesInTheLogAsync(commitsApplyWhileReading, cutAfter: applied);
        var commits = leaf.Wal[0];
        var prepares = leaf.Wal[1];
        var reads = 0;
        var taken = false;
        leaf.OnSave = _ => taken ? throw new IOException("the snapshot was not stored") : LeafSnapshotSaveOutcome.Kept;
        if (commitsApplyWhileReading)
        {
            commits.MaxRecordsPerSlice = 1;
            commits.OnRead = async () =>
            {
                if (reads == held)
                    await TakeSnapshotAsync();
                if (reads++ == applied)
                    throw new OperationCanceledException("the opening was cancelled");
            };
        }
        else
        {
            // The commits are read first and wait for pass 2; the snapshot is taken after the prepares.
            prepares.MaxRecordsPerSlice = RepeatedOpeningBatches;
            prepares.OnRead = async () =>
            {
                if (reads++ == 1)
                    await TakeSnapshotAsync();
            };
        }

        // As in a silo: the replay that an opening starts never runs beside the rest of the opening. On the thread pool it changed the rows while the other went through them.
        Assert.That(() => OneTurnAtATimeAsync(leaf.ActivateAsync), Throws.InstanceOf<OperationCanceledException>());
        var named = leaf.Stored!.UnappliedReplayRecords!;
        Assert.That(
            Enumerable.Range(0, RepeatedOpeningBatches).Where(i => named.Contains(new UnappliedReplayRecord(1, 2 + i))),
            Is.EqualTo(Enumerable.Range(held, RepeatedOpeningBatches - held)),
            "precondition: the snapshot names the prepares of the batches it lacks");
        Assert.That(leaf.Stored.SnapshotOffsetsByPartition![1], Is.GreaterThanOrEqualTo(1 + RepeatedOpeningBatches), "precondition: and claims past them");

        commits.OnRead = prepares.OnRead = null;
        leaf.OnSave = null;
        LetTheSiblingAnswer(leaf);
        Assert.That(async () => await leaf.Grain.GetAsync("any"), Throws.InstanceOf<LatticeSaturatedException>(), "the failed opening is reported once");
        var activation = leaf.Grain;
        var lost = new List<string> { $"second attempt: {await LostBatchesAsync(leaf)}" };
        Assert.That(leaf.Grain, Is.SameAs(activation));
        // As in a silo: the replay that an opening starts never runs beside the rest of the opening.
        await OneTurnAtATimeAsync(async () =>
        {
            foreach (var cleanly in new[] { true, false })
            {
                await leaf.RestartAsync(cleanly);
                lost.Add($"{(cleanly ? "clean restart" : "crash")}: {await LostBatchesAsync(leaf)}");
            }
        });

        Assert.That(lost, Is.EqualTo(new[] { "second attempt: ", "clean restart: ", "crash: " }), "batches lost");

        async Task TakeSnapshotAsync()
        {
            await leaf.Grain.CaptureSnapshotAsync();
            taken = true;
        }
    }

    /// <summary>
    /// The pattern of the upgrade run that lost three keys (issue #7004): one cut, two groups of
    /// batches lost, and batches between them kept. The first batches were still undecided on the
    /// leaf when it stored its last snapshot, and the ones between were in that snapshot. The
    /// opening stored one that claims past all it had read, and was cut after it had applied the
    /// first commits the leaf's own snapshot lacked.
    /// </summary>
    [Test]
    public async Task One_cut_opening_keeps_undecided_batches_older_than_those_the_snapshot_holds()
    {
        var leaf = new DeferredWorkLeaf { PersistInterval = TimeSpan.FromHours(1), WritesLog = true };
        await StoreFirstSnapshotAsync(leaf);
        var batches = new List<(string Name, string Key, byte[] Value)>();
        await CommitAsync("undecided when the snapshot was taken", 1, appliedLive: false);
        await CommitAsync("in the snapshot", 2, appliedLive: true);
        await leaf.Grain.CaptureSnapshotAsync();
        var stored = leaf.Stored!.SnapshotOffsetsByPartition!;
        await CommitAsync("after the snapshot", 3, appliedLive: true);
        var cutAfter = leaf.Wal[0].NewestOffset;
        await CommitAsync("not reached by the first attempt", 4, appliedLive: true);

        // The partition with more to read is read last, so its commits are applied as they are read.
        leaf.Wal[0].GrowTo(40, _ => Filler(0, 300));
        leaf.Crash();
        for (var p = 0; p < DeferredWorkPartitions; p++)
            leaf.Wal[p].TrimThrough(stored[p]);

        var commits = leaf.Wal[0];
        var reads = 0;
        commits.MaxRecordsPerSlice = 1;
        commits.OnRead = async () =>
        {
            if (reads == 0)
            {
                await leaf.Grain.CaptureSnapshotAsync();
                leaf.OnSave = _ => throw new IOException("the snapshot was not stored");
            }

            if (reads++ == cutAfter - stored[0])
                throw new OperationCanceledException("the opening was cancelled");
        };
        Assert.That(() => OneTurnAtATimeAsync(leaf.ActivateAsync), Throws.InstanceOf<OperationCanceledException>());
        Assert.That(leaf.Stored.SnapshotOffsetsByPartition![1], Is.EqualTo(leaf.Wal[1].NewestOffset), "precondition: the opening's snapshot claims past every prepare");

        commits.OnRead = null;
        leaf.OnSave = null;
        Assert.That(async () => await leaf.Grain.GetAsync("any"), Throws.InstanceOf<LatticeSaturatedException>(), "the failed opening is reported once");
        Assert.That(await LostAsync(), Is.Empty, "second attempt");
        await OneTurnAtATimeAsync(() => leaf.RestartAsync(cleanly: true));
        Assert.That(await LostAsync(), Is.Empty, "after a restart");

        async Task CommitAsync(string name, int n, bool appliedLive)
        {
            var key = DeferredWorkKey(1, n);
            for (var version = 1; version <= 2; version++)
            {
                var saga = Guid.NewGuid();
                var value = DeferredWorkValue($"{name}, version {version}");
                await PrepareAsync(leaf.Grain, saga, value, key);
                leaf.Wal[0].GrowTo(leaf.Wal[0].NewestOffset + 1, _ => BuildTerminal(saga, committed: true));
                if (appliedLive)
                    await leaf.Grain.ApplyTxTerminalAsync(saga, true, new Dictionary<string, byte[]> { [key] = value });
                if (version == 2)
                    batches.Add((name, key, value));
            }
        }

        async Task<string> LostAsync()
        {
            var lost = new List<string>();
            foreach (var (name, key, value) in batches)
            {
                if (await leaf.Grain.GetAsync(key) is not { } read || !read.SequenceEqual(value))
                    lost.Add(name);
            }

            return string.Join("; ", lost);
        }
    }

    /// <summary>
    /// A leaf without a snapshot reads the log from its start at every attempt, but still knows
    /// how far the attempt before had come. A snapshot taken before it has come that far again
    /// claims to there, so it must name what the attempt before held back and this one has not
    /// read yet (issue #7019). The first attempt itself stores nothing: its fault is not one that
    /// saves progress, or the store declines what it saves. A store of an older build drops the
    /// names; the leaf's row still holds the records then.
    /// </summary>
    [Test]
    public async Task Held_back_record_survives_a_snapshot_taken_before_a_cold_opening_has_read_it_again(
        [Values] DeferredRecord deferred, [Values] bool progressIsDeclined, [Values] bool storeIsOlder)
    {
        var key = DeferredWorkKey(1);
        var saga = Guid.NewGuid();
        var leaf = new DeferredWorkLeaf { PersistInterval = TimeSpan.FromHours(1), StoreIsOlder = storeIsOlder };
        leaf.Wal[1].GrowTo(2, o => o == 1
            ? BuildCommittedSet(key, DeferredWorkValue("old"), hlcPhysical: 100)
            : deferred == DeferredRecord.Commit
                ? BuildPreparedSet(saga, key, DeferredWorkValue("new"), hlcPhysical: 200)
                : BuildDeleteRange(key, key + "\0", hlcPhysical: 200, treeId: MaterialiserTreeId));
        leaf.Wal[0].GrowTo(20, o => o == 1 && deferred == DeferredRecord.Commit
            ? BuildTerminal(saga, committed: true)
            : Filler(0, 300));

        // The first attempt reads partition 1 and fails in partition 0; the second fails at once.
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        leaf.Wal[0].OnRead = () => throw (progressIsDeclined ? new IOException("the log did not answer") : new InvalidOperationException("the log failed"));
        Assert.That(async () => await leaf.ActivateAsync(), Throws.Exception);
        var secondFailed = false;
        leaf.Wal[1].OnRead = () =>
        {
            secondFailed = true;
            throw new InvalidOperationException("the log failed");
        };
        while (!secondFailed)
            await leaf.Grain.GetAsync("any").ContinueWith(_ => { }, TaskScheduler.Current);
        await leaf.Grain.GetAsync("any").ContinueWith(_ => { }, TaskScheduler.Current);
        leaf.OnSave = null;
        await leaf.Grain.CaptureSnapshotAsync();
        Assert.That(leaf.Stored?.SnapshotOffsetsByPartition?[1], Is.EqualTo(2), "precondition: the snapshot claims what the first attempt had read");

        leaf.Wal[0].OnRead = leaf.Wal[1].OnRead = null;
        leaf.Crash();
        await leaf.ActivateAsync();
        var expected = deferred == DeferredRecord.Commit ? DeferredWorkValue("new") : null;
        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(expected), "the next activation");
        await leaf.RestartAsync(cleanly: true);
        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(expected), "and the one after");
    }

    /// <summary>
    /// A cold attempt keeps a prepare the attempt before had read and reads it again too. A prepare
    /// whose stamp is not its original is applied at a fresh one, so twice could undo a later write.
    /// </summary>
    [Test]
    public async Task Prepare_a_cold_opening_keeps_and_reads_again_is_applied_once([Values] bool original, [Values] bool laterWrite)
    {
        var (key, saga) = (DeferredWorkKey(1), Guid.NewGuid());
        var leaf = new DeferredWorkLeaf { PersistInterval = TimeSpan.FromHours(1) };
        leaf.Wal[1].GrowTo(2, o => o == 1
            ? BuildPreparedSet(saga, key, DeferredWorkValue("saga"), hlcPhysical: 200) with { PrepareStampOriginal = original }
            : laterWrite ? BuildCommittedSet(key, DeferredWorkValue("later"), hlcPhysical: 600) : Filler(1, 600));
        leaf.Wal[0].GrowTo(20, o => o == 1 ? BuildTerminal(saga, committed: true) : Filler(0, 300));
        var applied = await ReadAfterColdOpeningsAsync(interruptions: 0);
        var twice = await ReadAfterColdOpeningsAsync(interruptions: 2);
        Assert.That(twice, Is.EqualTo(applied), "what an opening that was never interrupted holds");

        async Task<byte[]?> ReadAfterColdOpeningsAsync(int interruptions)
        {
            leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
            leaf.Wal[0].OnRead = () => interruptions-- > 0 ? throw new InvalidOperationException("the log failed") : Task.CompletedTask;
            await leaf.ActivateAsync().ContinueWith(_ => { }, TaskScheduler.Current);
            for (var calls = 0; calls < 20 && !leaf.Grain.ReplayBarrierSatisfiedForTest; calls++)
                await leaf.Grain.GetAsync("any").ContinueWith(_ => { }, TaskScheduler.Current);
            var value = await leaf.Grain.GetAsync(key);
            leaf.Crash();
            return value;
        }
    }

    // A caller that gives up on a slow opening lets the next one start another attempt. The tests
    // below let the slow call answer then, so that the first attempt goes on beside the second.

    // Long enough for the first attempt to reach the call that is held, also on a busy host.
    private static readonly TimeSpan GiveUpBudget = TimeSpan.FromMilliseconds(400);

    // Never over by itself: a row write that came early would leave none for the end of the attempt.
    private static readonly TimeSpan BetweenRowWrites = TimeSpan.FromMinutes(1);

    [Test]
    [NonParallelizable]
    public Task Opening_a_caller_gave_up_on_does_not_open_the_leaf_over_the_rows_of_the_next() => OneTurnAtATimeAsync(async () =>
    {
        var leaf = await StopWithBatchesInTheLogAsync(persistInterval: BetweenRowWrites, waitBudget: GiveUpBudget);
        leaf.Wal[1].GrowTo(2 + RepeatedOpeningBatches, _ => BuildPreparedSet(
            Guid.NewGuid(), DeferredWorkKey(1, 9), DeferredWorkValue("undecided"), hlcPhysical: 400));
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        var slow = new HeldRead();
        leaf.Registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(_ =>
        {
            // Everything is applied; what is left is the row write that ends the attempt.
            leaf.Grain.AgeLastCheckpointPersistForTest(BetweenRowWrites);
            leaf.State.BeforeWrite = () =>
            {
                leaf.State.BeforeWrite = null;
                return slow.HoldAsync();
            };
            return Task.FromResult(TxStatus.InFlight);
        });
        var opening = leaf.ActivateAsync();
        await slow.Entered;

        var (next, caller) = await GiveUpAndCallAgainAsync(leaf);
        slow.Release();
        await opening;
        Assert.That(await LostBatchesAsync(leaf), Is.Empty, "the first attempt has opened the leaf");
        var secondRead = next.Entered;
        await Task.WhenAny(secondRead, Task.Delay(GiveUpBudget));
        Assert.That(secondRead.IsCompleted, Is.False, "an open leaf is not read again");

        leaf.OnSave = null;
        next.Release();
        await caller;
        await leaf.RestartAsync(cleanly: true);
        Assert.That(await LostBatchesAsync(leaf), Is.Empty, "after a restart from what it stored");
    });

    /// <summary>
    /// What a v10.6.0 cluster lost in a rolling restart (issue #6985): a plain write above the
    /// snapshot, right after a range delete of its key. The first attempt had read both when the
    /// next one loaded the snapshot in place of its rows, and then saved its positions as read.
    /// </summary>
    [Test]
    [NonParallelizable]
    public Task Plain_write_that_an_opening_a_caller_gave_up_on_had_read_is_read_again_by_the_next() => OneTurnAtATimeAsync(async () =>
    {
        var key = DeferredWorkKey(1, 20);
        var leaf = new DeferredWorkLeaf { PersistInterval = BetweenRowWrites, WaitBudget = GiveUpBudget };
        await StoreFirstSnapshotAsync(leaf);
        leaf.Wal[1].GrowTo(4, o => o switch
        {
            2 => BuildDeleteRange(key, key + "\0", hlcPhysical: 200, treeId: MaterialiserTreeId),
            3 => BuildCommittedSet(key, DeferredWorkValue("acknowledged"), hlcPhysical: 201),
            _ => BuildPreparedSet(Guid.NewGuid(), DeferredWorkKey(1, 21), DeferredWorkValue("undecided"), hlcPhysical: 400),
        });
        leaf.Wal[0].GrowTo(20, _ => Filler(0, 300));
        foreach (var wal in leaf.Wal)
            wal.TrimThrough(1);

        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        var slow = new HeldRead();
        leaf.Registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(_ =>
        {
            // Everything is applied; what is left is the row write that ends the attempt.
            leaf.Grain.AgeLastCheckpointPersistForTest(BetweenRowWrites);
            leaf.State.BeforeWrite = () =>
            {
                leaf.State.BeforeWrite = null;
                return slow.HoldAsync();
            };
            return Task.FromResult(TxStatus.InFlight);
        });
        var opening = leaf.ActivateAsync();
        await slow.Entered;

        var (next, caller) = await GiveUpAndCallAgainAsync(leaf);
        slow.Release();
        await opening;
        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue("acknowledged")), "the first attempt has opened the leaf");

        leaf.OnSave = null;
        next.Release();
        await caller;
        await leaf.RestartAsync(cleanly: true);
        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue("acknowledged")), "after a restart from what it stored");
    });

    [Test]
    [NonParallelizable]
    public Task Snapshot_of_an_opening_a_caller_gave_up_on_is_not_replaced_by_the_older_one_the_next_has_loaded() => OneTurnAtATimeAsync(async () =>
    {
        var leaf = await StopWithBatchesInTheLogAsync(waitBudget: GiveUpBudget);
        leaf.Wal[0].MaxRecordsPerSlice = RepeatedOpeningBatches;
        var slow = new HeldRead();
        var reads = 0;
        leaf.Wal[0].OnRead = async () =>
        {
            // The first snapshot lacks every batch and claims past its prepare; the second holds them all.
            if (reads++ == 1)
                leaf.HoldSave = slow.HoldAsync;
            if (reads <= 2)
                await leaf.Grain.CaptureSnapshotAsync();
        };
        var opening = leaf.ActivateAsync();
        await slow.Entered;

        var loaded = leaf.HoldLoadedSnapshot = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var (next, caller) = await GiveUpAndCallAgainAsync(leaf);
        slow.Release();
        await opening.ContinueWith(_ => { }, TaskScheduler.Current);
        leaf.HoldSave = null;
        leaf.HoldLoadedSnapshot = null;
        loaded.SetResult();
        next.Release();
        await caller.ContinueWith(_ => { }, TaskScheduler.Current);

        Assert.That(await LostBatchesAsync(leaf), Is.Empty);
    });

    [Test]
    [NonParallelizable]
    public Task Failed_row_write_of_an_opening_a_caller_gave_up_on_does_not_move_the_checkpoint_of_the_next() => OneTurnAtATimeAsync(async () =>
    {
        var leaf = await StopWithBatchesInTheLogAsync(persistInterval: TimeSpan.Zero, waitBudget: GiveUpBudget);
        leaf.Wal[0].MaxRecordsPerSlice = 1;
        var slow = new HeldRead();
        var reads = 0;
        leaf.Wal[0].OnRead = () =>
        {
            // The write that follows the first commit is slow, and fails.
            if (reads++ == 0)
            {
                leaf.State.BeforeWrite = async () =>
                {
                    leaf.State.BeforeWrite = null;
                    await slow.HoldAsync();
                    throw new IOException("the row write failed");
                };
            }

            return Task.CompletedTask;
        };
        var opening = leaf.ActivateAsync();
        await slow.Entered;

        // Something new to read in partition 1 stops the next attempt before it comes to partition 0.
        leaf.Wal[1].GrowTo(2 + RepeatedOpeningBatches, _ => BuildCommittedSet(DeferredWorkKey(1, 9), DeferredWorkValue("new"), hlcPhysical: 400));
        var (next, caller) = await GiveUpAndCallAgainAsync(leaf);
        slow.Release();
        await opening.ContinueWith(_ => { }, TaskScheduler.Current);
        next.Release();
        await caller.ContinueWith(_ => { }, TaskScheduler.Current);

        Assert.That(await LostBatchesAsync(leaf), Is.Empty);
    });

    /// <summary>Any caller can ask for a snapshot while a leaf opens; it holds what the attempt before had applied.</summary>
    [Test]
    [NonParallelizable]
    public Task Snapshot_stored_while_the_next_attempt_loads_is_not_replaced_by_the_older_one([Values] bool hadNoSnapshot) => OneTurnAtATimeAsync(async () =>
    {
        var leaf = await StopWithBatchesInTheLogAsync(hadSnapshot: !hadNoSnapshot);
        leaf.Wal[0].MaxRecordsPerSlice = RepeatedOpeningBatches;
        var reads = 0;
        leaf.Wal[0].OnRead = async () =>
        {
            if (reads == 0)
            {
                await leaf.Grain.CaptureSnapshotAsync();
                leaf.Wal[1].TrimThrough(leaf.Stored!.SnapshotOffsetsByPartition![1]);
            }

            leaf.FailRowWrites = reads > 0;
            if (reads++ > 0)
                throw new OperationCanceledException("the opening was cancelled");
        };
        await leaf.ActivateAsync().ContinueWith(cut => Assert.That(cut.IsCanceled, Is.True, "precondition: the opening was cut"), TaskScheduler.Current);
        (leaf.Wal[0].OnRead, leaf.FailRowWrites) = (null, false);
        await leaf.Grain.GetAsync("any").ContinueWith(call => Assert.That(call.IsFaulted, Is.True, "the failed opening is reported once"), TaskScheduler.Current);

        var loaded = leaf.HoldLoadedSnapshot = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var before = leaf.Stored!.CapturedAtTicks;
        var caller = leaf.Grain.GetAsync("any");
        await Task.Delay(100);
        await leaf.Grain.CaptureSnapshotAsync();
        Assert.That(leaf.Stored.CapturedAtTicks, Is.GreaterThan(before), "precondition: a newer snapshot was stored");
        leaf.HoldLoadedSnapshot = null;
        loaded.SetResult();
        await caller;

        Assert.That(await LostBatchesAsync(leaf), Is.Empty);
    });

    public enum DeferredKind { StampedPrepare, UnstampedPrepare, RangeDelete, Abort }

    /// <summary>
    /// The first attempt offers a snapshot that claims past a deferred record and names it, and
    /// hears nothing back. The second loads the older snapshot, and the leaf's row is written
    /// before it has read the record again. Then the save lands after all, and the silo goes.
    /// </summary>
    [Test]
    [NonParallelizable]
    public Task Record_of_a_snapshot_whose_save_went_unanswered_stays_in_the_row(
        [Values(DeferredKind.StampedPrepare, DeferredKind.UnstampedPrepare, DeferredKind.RangeDelete)] DeferredKind record) => OneTurnAtATimeAsync(async () =>
    {
        var (leaf, key, unanswered) = await CutWhileItsSnapshotGoesUnansweredAsync(record);
        var expected = record == DeferredKind.RangeDelete ? null : DeferredWorkValue("saga");
        var second = new HeldRead();
        foreach (var wal in leaf.Wal)
            wal.OnRead = second.HoldAsync;
        var caller = leaf.Grain.GetAsync("any").ContinueWith(_ => { }, TaskScheduler.Current);
        await second.Entered;
        await leaf.Grain.SetPrevSiblingAsync(GrainId.Create("leaf", Guid.NewGuid().ToString("N")));
        leaf.Crash();
        leaf.Stored = unanswered;
        leaf.OnSave = null;
        foreach (var wal in leaf.Wal)
            wal.OnRead = null;
        second.Release();
        await caller;

        await leaf.ActivateAsync();
        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(expected), "the next activation");
        await leaf.RestartAsync(cleanly: true);
        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(expected), "and the one after");
    });

    /// <summary>
    /// A record kept because an offered snapshot may claim past it is also read from the log again.
    /// The rows are as they are after it was applied once, whether or not a later write follows it.
    /// </summary>
    [Test]
    [NonParallelizable]
    public Task Record_that_is_kept_and_read_again_changes_nothing_twice(
        [Values] DeferredKind record, [Values] bool laterWrite) => OneTurnAtATimeAsync(async () =>
    {
        var (leaf, key, _) = await CutWhileItsSnapshotGoesUnansweredAsync(record, laterWrite);
        var expected = laterWrite ? DeferredWorkValue("later")
            : record is DeferredKind.StampedPrepare or DeferredKind.UnstampedPrepare ? DeferredWorkValue("saga") : null;
        leaf.OnSave = null;
        var keptWhileRead = false;
        leaf.Wal[0].OnRead = () =>
        {
            keptWhileRead |= leaf.State.State.UnresolvedReplayWork?.Exists(w => w is { Partition: 0, Offset: 2 }) == true;
            return Task.CompletedTask;
        };

        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(expected), "the second attempt");
        Assert.That(keptWhileRead, Is.True, "precondition: the record was kept, and the log was read from before it");
        foreach (var cleanly in new[] { true, false })
        {
            await leaf.RestartAsync(cleanly);
            Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(expected), cleanly ? "after a restart" : "after a crash");
        }
    });

    /// <summary>
    /// A leaf whose opening was cut in its first pass. It had offered a snapshot that claims past
    /// the deferred record at offset 2 of partition 0 and names it, and got no answer.
    /// </summary>
    private static async Task<(DeferredWorkLeaf Leaf, string Key, LeafSnapshotBlob Unanswered)> CutWhileItsSnapshotGoesUnansweredAsync(
        DeferredKind record, bool laterWrite = false)
    {
        var saga = Guid.NewGuid();
        var key = DeferredWorkKey(1, 1);
        var leaf = await StopWithSnapshotAndLogAsync(
            _ => record == DeferredKind.RangeDelete
                ? BuildDeleteRange(key, key + "\0", hlcPhysical: 500, treeId: MaterialiserTreeId)
                : BuildTerminal(saga, committed: record != DeferredKind.Abort),
            offset => offset == 3 && laterWrite ? BuildCommittedSet(key, DeferredWorkValue("later"), hlcPhysical: 600)
                : offset > 2 ? Filler(1, 300)
                : record == DeferredKind.RangeDelete ? BuildCommittedSet(key, DeferredWorkValue("deleted"), hlcPhysical: 200)
                : BuildPreparedSet(saga, key, DeferredWorkValue("saga"), hlcPhysical: 200) with { PrepareStampOriginal = record == DeferredKind.StampedPrepare });
        LeafSnapshotBlob? unanswered = null;
        leaf.OnSave = blob =>
        {
            unanswered ??= blob;
            throw new IOException("no answer");
        };
        var reads = 0;
        leaf.Wal[1].MaxRecordsPerSlice = 5;
        leaf.Wal[1].OnRead = async () =>
        {
            if (reads++ == 0)
                return;
            await leaf.Grain.CaptureSnapshotAsync().ContinueWith(_ => { }, TaskScheduler.Current);
            throw new OperationCanceledException("the opening was cancelled");
        };
        await leaf.ActivateAsync().ContinueWith(cut => Assert.That(cut.IsCanceled, Is.True, "precondition: the opening was cut"), TaskScheduler.Current);
        Assert.That(unanswered?.UnappliedReplayRecords, Has.Member(new UnappliedReplayRecord(0, 2)), "precondition: the offered snapshot names the record");
        leaf.Wal[1].OnRead = null;
        await leaf.Grain.GetAsync("any").ContinueWith(call => Assert.That(call.IsFaulted, Is.True, "the failed opening is reported once"), TaskScheduler.Current);
        return (leaf, key, unanswered!);
    }

    [Test]
    [NonParallelizable]
    public Task Leaf_ends_its_activation_when_an_opening_a_caller_gave_up_on_never_ends() => OneTurnAtATimeAsync(async () =>
    {
        var leaf = await StopWithBatchesInTheLogAsync(persistInterval: BetweenRowWrites, waitBudget: GiveUpBudget);
        leaf.Wal[1].GrowTo(2 + RepeatedOpeningBatches, _ => BuildPreparedSet(
            Guid.NewGuid(), DeferredWorkKey(1, 9), DeferredWorkValue("undecided"), hlcPhysical: 400));
        var slow = new HeldRead();
        leaf.Registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(_ =>
        {
            leaf.Grain.AgeLastCheckpointPersistForTest(BetweenRowWrites);
            leaf.State.BeforeWrite = slow.HoldAsync;
            return Task.FromResult(TxStatus.InFlight);
        });
        var opening = leaf.ActivateAsync();
        await slow.Entered;
        var (next, _) = await GiveUpAndCallAgainAsync(leaf);
        await UntilAfterACallAsync(leaf, () => leaf.Deactivated, "the leaf to end its activation, so that the next one opens it");

        // Whatever the old attempt still does, it opens nothing and stores no snapshot.
        var saves = 0;
        leaf.OnSave = _ => (saves++, LeafSnapshotSaveOutcome.Kept).Item2;
        leaf.State.BeforeWrite = null;
        slow.Release();
        next.Release();
        await opening.ContinueWith(_ => { }, TaskScheduler.Current);
        await leaf.Grain.CaptureSnapshotAsync();
        var refusal = await leaf.Grain.GetAsync("any").ContinueWith(call => call.Exception?.InnerException, TaskScheduler.Current);
        Assert.That((leaf.Grain.ReplayBarrierSatisfiedForTest, saves, refusal is LatticeSaturatedException), Is.EqualTo((false, 0, true)), "open, snapshots stored, callers refused");

        await leaf.ActivateAsync();
        Assert.That(await LostBatchesAsync(leaf), Is.Empty, "the next activation");
    });

    [Test]
    [NonParallelizable]
    public Task Wait_for_an_opening_a_caller_gave_up_on_is_logged_with_its_length() => OneTurnAtATimeAsync(async () =>
    {
        var leaf = await StopWithBatchesInTheLogAsync(persistInterval: BetweenRowWrites, waitBudget: GiveUpBudget);
        leaf.Wal[1].GrowTo(2 + RepeatedOpeningBatches, _ => BuildPreparedSet(
            Guid.NewGuid(), DeferredWorkKey(1, 9), DeferredWorkValue("undecided"), hlcPhysical: 400));
        var slow = new HeldRead();
        leaf.Registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(_ =>
        {
            // A read ends when it is cancelled; a write that has begun does not.
            leaf.Grain.AgeLastCheckpointPersistForTest(BetweenRowWrites);
            leaf.State.BeforeWrite = () =>
            {
                leaf.State.BeforeWrite = null;
                return slow.HoldAsync();
            };
            return Task.FromResult(TxStatus.InFlight);
        });
        var opening = leaf.ActivateAsync();
        await slow.Entered;
        var (next, caller) = await GiveUpAndCallAgainAsync(leaf);
        Assert.That(Waits(), Is.Empty, "the wait has not ended");

        await Task.Delay(TimeSpan.FromMilliseconds(30));
        slow.Release();
        next.Release();
        await opening.ContinueWith(_ => { }, TaskScheduler.Current);
        await caller;
        await UntilAfterACallAsync(leaf, () => leaf.Grain.ReplayBarrierSatisfiedForTest, "the leaf to open");

        Assert.That(Waits(), Has.Length.EqualTo(1));
        Assert.That(int.Parse(Waits()[0].Split(" waited ")[1].Split(' ')[0]), Is.InRange(25, 60_000));

        string[] Waits() => [.. leaf.Logs.At(LogLevel.Information).Where(line => line.Contains(" waited ", StringComparison.Ordinal))];
    });

    /// <summary>Calls the leaf, whatever it answers, until <paramref name="state"/> holds.</summary>
    private static Task UntilAfterACallAsync(DeferredWorkLeaf leaf, Func<bool> state, string because) => TestPoll.UntilAsync(
        async () =>
        {
            await leaf.Grain.GetAsync("any").ContinueWith(_ => { }, TaskScheduler.Current);
            return state();
        },
        because,
        timeout: TimeSpan.FromMinutes(1),
        cadence: TimeSpan.FromMilliseconds(50));

    /// <summary>
    /// Calls until one gives the slow opening up, then once more, which starts the next attempt.
    /// That one stops at its first read, if it comes to one, until the returned hold is released.
    /// </summary>
    private static async Task<(HeldRead Next, Task Caller)> GiveUpAndCallAgainAsync(DeferredWorkLeaf leaf)
    {
        for (var gaveUp = false; !gaveUp;)
        {
            try
            {
                await leaf.Grain.GetAsync("any");
            }
            catch (LatticeSaturatedException refusal)
            {
                gaveUp = refusal.Message.Contains("abandoned", StringComparison.Ordinal);
            }
        }

        var next = new HeldRead();
        foreach (var wal in leaf.Wal)
            wal.OnRead = next.HoldAsync;
        var caller = leaf.Grain.GetAsync("any").ContinueWith(_ => { }, TaskScheduler.Current);
        await Task.WhenAny(next.Entered, Task.Delay(GiveUpBudget));
        return (next, caller);
    }

    private static string RepeatedOpeningKey(int batch) => DeferredWorkKey(1, 1 + batch);

    private static async Task<string> LostBatchesAsync(DeferredWorkLeaf leaf)
    {
        var lost = new List<int>();
        for (var i = 0; i < RepeatedOpeningBatches; i++)
        {
            if (await leaf.Grain.GetAsync(RepeatedOpeningKey(i)) is not { } value || !value.SequenceEqual(DeferredWorkValue($"batch {i}")))
                lost.Add(i);
        }

        return string.Join(',', lost);
    }

    /// <summary>
    /// A stopped leaf whose snapshot covers offset 1 of each partition, with the log trimmed to
    /// there. Pass 2 calls no one between two commits, so where the commits wait for it the cut is
    /// a batch the leaf must hand to its sibling, which does not answer.
    /// </summary>
    private static async Task<DeferredWorkLeaf> StopWithBatchesInTheLogAsync(
        bool commitsApplyWhileReading = true, int cutAfter = 0, TimeSpan? persistInterval = null, TimeSpan? waitBudget = null, bool hadSnapshot = true)
    {
        var leaf = new DeferredWorkLeaf
        {
            PersistInterval = persistInterval ?? TimeSpan.FromHours(1),
            WaitBudget = waitBudget ?? LatticeOptions.DefaultLeafReplayBarrierWaitBudget,
        };
        if (hadSnapshot)
            await StoreFirstSnapshotAsync(leaf);
        else
            FillFirstRecords(leaf);

        var batches = Enumerable.Range(0, RepeatedOpeningBatches).Select(_ => Guid.NewGuid()).ToList();
        leaf.Wal[1].GrowTo(1 + RepeatedOpeningBatches, o => BuildPreparedSet(
            batches[(int)o - 2], RepeatedOpeningKey((int)o - 2), DeferredWorkValue($"batch {o - 2}"), hlcPhysical: 200 + o));
        if (!commitsApplyWhileReading)
        {
            var moved = Guid.NewGuid();
            batches.Insert(cutAfter, moved);
            leaf.EditRow(row =>
            {
                row.HighKeyExclusive = "l";
                row.NextSibling = GrainId.Create("leaf", Guid.NewGuid().ToString("N"));
                row.UnresolvedReplayWork = [new UnresolvedReplayWorkEntry(1, 1, BuildPreparedSet(moved, "moved", DeferredWorkValue("moved"), hlcPhysical: 150))];
            });
            leaf.Stored!.UnappliedReplayRecords = [new UnappliedReplayRecord(1, 1)];
            leaf.Sibling.ApplyPreparedReplayCommitAsync(Arg.Any<Guid>(), Arg.Any<List<PendingMutationSnapshot>>(), Arg.Any<HybridLogicalClock>(), Arg.Any<int>())
                .ThrowsAsync(new OperationCanceledException("the opening was cancelled"));
        }

        leaf.Wal[0].GrowTo(1 + batches.Count, o => BuildTerminal(batches[(int)o - 2], committed: true));

        // The partition with more to read is read last.
        leaf.Wal[commitsApplyWhileReading ? 0 : 1].GrowTo(20, _ => Filler(commitsApplyWhileReading ? 0 : 1, 300));
        foreach (var wal in leaf.Wal)
        {
            if (hadSnapshot)
                wal.TrimThrough(1);
        }

        return leaf;
    }

    /// <summary>The same leaf with a single deferred record in partition 0, and its target in partition 1, which is read last.</summary>
    private static async Task<DeferredWorkLeaf> StopWithSnapshotAndLogAsync(Func<long, LatticeMutation> deferred, Func<long, LatticeMutation> target)
    {
        var leaf = new DeferredWorkLeaf { PersistInterval = TimeSpan.FromHours(1) };
        await StoreFirstSnapshotAsync(leaf);
        leaf.Wal[0].GrowTo(2, deferred);
        leaf.Wal[1].GrowTo(20, target);
        foreach (var wal in leaf.Wal)
            wal.TrimThrough(1);
        return leaf;
    }

    private static async Task StoreFirstSnapshotAsync(DeferredWorkLeaf leaf)
    {
        FillFirstRecords(leaf);
        await leaf.ActivateAsync();
        await leaf.RestartAsync(cleanly: true);
        Assert.That(leaf.Stored?.SnapshotOffsetsByPartition, Is.EqualTo(new[] { 1L, 1L }), "precondition: the snapshot covers the first record of each partition");
    }

    private static void FillFirstRecords(DeferredWorkLeaf leaf)
    {
        for (var p = 0; p < DeferredWorkPartitions; p++)
            leaf.Wal[p].GrowTo(1, _ => Filler(p, 100));
    }

    private static LatticeMutation Filler(int partition, long stamp) =>
        BuildCommittedSet(DeferredWorkKey(partition), DeferredWorkValue("filler"), hlcPhysical: stamp);

    private static void LetTheSiblingAnswer(DeferredWorkLeaf leaf) =>
        leaf.Sibling.Configure().ApplyPreparedReplayCommitAsync(Arg.Any<Guid>(), Arg.Any<List<PendingMutationSnapshot>>(), Arg.Any<HybridLogicalClock>(), Arg.Any<int>())
            .Returns(Task.CompletedTask);
}
