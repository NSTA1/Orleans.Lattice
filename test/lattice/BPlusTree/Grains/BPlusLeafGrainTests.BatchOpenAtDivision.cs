using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// Issue #7010. A batch is undecided while the leaf that holds one of its keys divides, and the new leaf
    /// restarts before the batch commits. The new leaf's rows and log positions say nothing about the batch then,
    /// but until its value has come a read must not return the value from before it.
    /// </summary>
    private static async Task<(DividingPair Pair, Guid Batch)> DividedBesideABatchThenReopenedAsync(bool snapshot)
    {
        var pair = new DividingPair();
        await pair.WriteAsync();
        var batch = Guid.NewGuid();
        await PrepareAsync(pair.Donor.Grain, batch, "m06");

        // The donor's log position passes the prepare, which it keeps in its row from here on.
        await pair.Donor.RestartAsync(cleanly: true);
        await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(pair.Born.Row.LowKeyInclusive, "m06"), Is.LessThanOrEqualTo(0), "precondition: the key moved");

        if (snapshot)
        {
            pair.Born.OnSave = null;
            await pair.Born.RestartAsync(cleanly: true);
            Assert.That(pair.Born.Stored, Is.Not.Null, "precondition: the new leaf has a snapshot");
        }
        else
        {
            pair.TrimTo(pair.BirthPins);
            await pair.ReopenBornAsync();
        }

        Assert.That(await pair.Born.Grain.GetAsync("m06"), Is.EqualTo(DeferredWorkValue("v14")), "the batch is undecided");
        return (pair, batch);
    }

    [Test]
    public async Task New_leaf_that_restarted_holds_a_read_back_until_the_committed_value_has_come(
        [Values] bool snapshot, [Values] bool readsTheCommitItself)
    {
        var (pair, batch) = await DividedBesideABatchThenReopenedAsync(snapshot);

        pair.Born.Registry.GetStatusAsync(batch).Returns(TxStatus.Committed);
        if (readsTheCommitItself)
        {
            // The old leaf's shard has logged the commit. It brings this leaf no value.
            pair.Born.Wal[0].GrowTo(pair.Born.Wal[0].NewestOffset + 1, _ => BuildTerminal(batch, committed: true));
            await pair.Born.RestartAsync(cleanly: false);
        }

        await Assert.ThatAsync(() => pair.Born.Grain.GetAsync("m06"), Throws.InstanceOf<StaleShardRoutingException>());

        await pair.Born.Grain.ApplyTxTerminalAsync(
            batch, committed: true, new Dictionary<string, byte[]> { ["m06"] = DeferredWorkValue("saga") });
        Assert.That(await pair.Born.Grain.GetAsync("m06"), Is.EqualTo(DeferredWorkValue("saga")));

        pair.Born.OnSave = null;
        await pair.Born.RestartAsync(cleanly: true);
        Assert.That(await pair.Born.Grain.GetAsync("m06"), Is.EqualTo(DeferredWorkValue("saga")), "after another restart");
    }

    /// <summary>
    /// Issue #7091. The new leaf stores a snapshot half way through its opening, and the log is then trimmed to where its
    /// birth allows. All rows it was given are in the log above that, so nothing is missing and it opens.
    /// </summary>
    [Test]
    public async Task New_leaf_with_an_undecided_batch_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows([Values] bool committed)
    {
        var pair = await DividedBesideABatchInTheLogAsync();
        var batch = pair.Batch;
        await pair.Leaves.ReopenBornAsync(saves: 1);
        Assert.That(pair.Leaves.Born.Stored, Is.Not.Null, "precondition: one save succeeded on the way");
        pair.Leaves.TrimTo(pair.Leaves.BirthPins);

        for (var restart = 0; restart < 2; restart++)
        {
            await pair.Leaves.ReopenBornAsync();
            await pair.Leaves.AssertServesMovedRowsAsync();
        }

        pair.Leaves.Born.Registry.GetStatusAsync(batch).Returns(committed ? TxStatus.Committed : TxStatus.Aborted);
        await pair.Leaves.Born.Grain.ApplyTxTerminalAsync(
            batch, committed, committed ? new Dictionary<string, byte[]> { ["m06"] = DeferredWorkValue("saga") } : null);
        await pair.Leaves.ReopenBornAsync();
        Assert.That(await pair.Leaves.Born.Grain.GetAsync("m06"), Is.EqualTo(DeferredWorkValue(committed ? "saga" : "v14")));
    }

    /// <summary>
    /// The new leaf finds the batch's prepare in the log, below its birth, and applies the commit to it. No pin keeps that
    /// record, so the value must be in the log once more before the commit is confirmed.
    /// </summary>
    [Test]
    public async Task New_leaf_that_found_the_prepare_in_the_log_keeps_the_committed_value_when_the_prepare_is_trimmed(
        [Values] bool readsTheCommitItself, [Values] bool committedWhileOpen)
    {
        var (pair, batch) = await DividedBesideABatchInTheLogAsync();
        await pair.ReopenBornAsync();
        pair.Born.Registry.GetStatusAsync(batch).Returns(TxStatus.Committed);
        if (readsTheCommitItself)
            pair.Born.Wal[0].GrowTo(pair.Born.Wal[0].NewestOffset + 1, _ => BuildTerminal(batch, committed: true));
        if (!committedWhileOpen)
            await pair.ReopenBornAsync();

        await pair.Born.Grain.ApplyTxTerminalAsync(
            batch, committed: true, new Dictionary<string, byte[]> { ["m06"] = DeferredWorkValue("saga") });
        Assert.That(await pair.Born.Grain.GetAsync("m06"), Is.EqualTo(DeferredWorkValue("saga")));

        pair.TrimTo(pair.BirthPins);
        for (var restart = 0; restart < 2; restart++)
        {
            await pair.ReopenBornAsync();
            Assert.That(await pair.Born.Grain.GetAsync("m06"), Is.EqualTo(DeferredWorkValue("saga")));
        }
    }

    /// <summary>
    /// The new leaf has the committed value from the prepare in the log, and stops before it has logged it. The commit is
    /// not confirmed then. Once the prepare is trimmed only the leaf's row can say that a value is missing, so what it stored must
    /// not say that the value is here. A read waits, and the end that is sent again brings the value.
    /// </summary>
    [Test]
    public async Task New_leaf_waits_for_a_committed_value_that_it_has_not_logged(
        [Values("reads the commit", "append fails", "append fails, sent again")] string story, [Values] bool stamped)
    {
        var (pair, batch) = await DividedBesideABatchInTheLogAsync(stamped);
        pair.Born.Registry.GetStatusAsync(batch).Returns(TxStatus.Committed);
        if (story == "reads the commit")
            pair.Born.Wal[0].GrowTo(pair.Born.Wal[0].NewestOffset + 1, _ => BuildTerminal(batch, committed: true));
        await pair.ReopenBornAsync();
        Task EndAsync() => pair.Born.Grain.ApplyTxTerminalAsync(
            batch, committed: true, new Dictionary<string, byte[]> { ["m06"] = DeferredWorkValue("saga") });
        if (story != "reads the commit")
        {
            pair.Born.Writer!.HoldAppends = new();
            pair.Born.Writer.HoldAppends.SetException(new TimeoutException("not appended"));
            await Assert.ThatAsync(EndAsync, Throws.InstanceOf<TimeoutException>());
            pair.Born.Writer.HoldAppends = null;
        }

        Assert.That(await pair.Born.Grain.GetAsync("m06"), Is.EqualTo(DeferredWorkValue("saga")), "precondition: the leaf has the value");
        if (story.EndsWith("sent again"))
            await EndAsync();

        await pair.Born.Grain.SetPrevSiblingAsync(GrainId.Create("leaf", Guid.NewGuid().ToString("N")));
        Assert.That(pair.Born.Grain.KeysStillOpenSinceBirthForTest, story.EndsWith("sent again") ? Is.Empty : Is.Not.Empty, "what the leaf still waits for");
        Assert.That(pair.Born.Row.BatchesOpenAtBirth, Is.Not.Null, "the row names it for as long as it says what was settled");
        pair.TrimTo(pair.BirthPins);
        await pair.ReopenBornAsync();
        if (!story.EndsWith("sent again"))
        {
            await Assert.ThatAsync(() => pair.Born.Grain.GetAsync("m06"), Throws.InstanceOf<StaleShardRoutingException>());
            await EndAsync();
        }

        for (var restart = 0; restart < 2; restart++)
        {
            Assert.That(await pair.Born.Grain.GetAsync("m06"), Is.EqualTo(DeferredWorkValue("saga")));
            await pair.ReopenBornAsync();
        }
    }

    /// <summary>
    /// While the new leaf logs the value of one key, the old leaf hands on another key of the same batch. That one is not in the
    /// record under way, so the leaf still has to log it when the end comes again, and waits for the batch until then.
    /// </summary>
    [Test]
    public Task New_leaf_still_logs_a_key_of_the_batch_that_came_while_it_logged_another() => OneTurnAtATimeAsync(async () =>
    {
        const string one = "m06";
        var (pair, batch) = await DividedBesideABatchInTheLogAsync(stamped: false, "m04", "m05");
        static int PartitionOf(string key) => WalPartitionHash.Compute(key, DeferredWorkPartitions);
        string[] others = [.. pair.Born.Row.BatchesOpenAtBirth!.Select(static open => open.Key).Where(key => PartitionOf(key) != PartitionOf(one))];
        Assert.That(others, Is.Not.Empty, "precondition: another key of the batch moved, and is in the other partition");
        pair.Born.Registry.GetStatusAsync(batch).Returns(TxStatus.Committed);
        pair.Born.Wal[PartitionOf(others[0])].TrimThrough(pair.BirthPins[PartitionOf(others[0])]);
        await pair.ReopenBornAsync();

        var writer = pair.Born.Writer!;
        var held = writer.HoldAppends = new();
        var ending = pair.Born.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [one] = DeferredWorkValue("saga") });
        Assert.That(ending.IsCompleted, Is.False, "precondition: the append is under way");
        writer.HoldAppends = null;
        var stamp = HybridLogicalClock.Tick(await pair.Born.Grain.GetClockAsync());
        await pair.Born.Grain.ApplyPreparedReplayCommitAsync(
            batch, [.. others.Select(key => new PendingMutationSnapshot { TransactionId = batch, Key = key, Value = DeferredWorkValue("saga"), Timestamp = stamp })], stamp);
        held.SetResult();
        await ending;

        Assert.That(pair.Born.Grain.KeysStillOpenSinceBirthForTest, Is.EquivalentTo(others), "those that were not in the append");
        writer.Appended.Clear();
        await pair.Born.Grain.ApplyTxTerminalAsync(batch, committed: true);
        Assert.That(writer.Appended.Where(static record => record.IsBackstop).Select(static record => record.Key), Is.EquivalentTo(others));
        Assert.That(pair.Born.Grain.KeysStillOpenSinceBirthForTest, Is.Empty);
    });

    /// <summary>
    /// What it costs: a new leaf logs the value of such a batch once at its end, whether or not it has restarted. Only one that
    /// has read the commit in the log as well, from a batch without original stamps, logs it twice.
    /// </summary>
    [TestCase("open since its birth", 1)]
    [TestCase("restarted", 1)]
    [TestCase("restarted, reads the commit", 2)]
    public async Task New_leaf_logs_the_value_of_an_undecided_batch_at_its_end(string leaf, int records)
    {
        var (pair, batch) = await DividedBesideABatchInTheLogAsync();
        pair.Born.Registry.GetStatusAsync(batch).Returns(TxStatus.Committed);
        if (leaf.EndsWith("commit"))
            pair.Born.Wal[0].GrowTo(pair.Born.Wal[0].NewestOffset + 1, _ => BuildTerminal(batch, committed: true));
        if (leaf.StartsWith("restarted"))
            await pair.ReopenBornAsync();
        var wal = pair.Born.Wal[WalPartitionHash.Compute("m06", DeferredWorkPartitions)];
        var before = wal.NewestOffset;
        await pair.Born.Grain.ApplyTxTerminalAsync(
            batch, committed: true, new Dictionary<string, byte[]> { ["m06"] = DeferredWorkValue("saga") });

        Assert.That(wal.NewestOffset - before, Is.EqualTo(records));
        if (leaf.StartsWith("restarted"))
        {
            var last = (await wal.Coordinator.ReadSliceAsync(wal.NewestOffset - 1, wal.Head, 10, CancellationToken.None)).Single().Mutation;
            Assert.That((last.Key, last.TransactionId, last.IsRowLeftByCommit), Is.EqualTo(("m06", batch, true)), "views, backups and other regions leave it out");
        }
    }

    /// <summary>
    /// A silo of v10.6.0 has confirmed the commit from the prepare it found, and has logged no value. While the log still has
    /// the prepare, the next opening finds it too.
    /// </summary>
    [Test]
    public async Task New_leaf_reads_what_an_older_silo_committed_from_the_prepare_in_the_log()
    {
        var (pair, batch) = await DividedBesideABatchInTheLogAsync();
        pair.Born.Registry.GetStatusAsync(batch).Returns(TxStatus.Committed);
        pair.Born.Wal[0].GrowTo(pair.Born.Wal[0].NewestOffset + 1, _ => BuildTerminal(batch, committed: true));

        await pair.ReopenBornAsync();

        Assert.That(await pair.Born.Grain.GetAsync("m06"), Is.EqualTo(DeferredWorkValue("saga")));
        await pair.AssertServesMovedRowsAsync(except: "m06");
    }

    /// <summary>
    /// The batch's prepare is in the log below the new leaf's birth. The old leaf has read past it, because it keeps the
    /// prepare in its row.
    /// </summary>
    private static async Task<(DividingPair Leaves, Guid Batch)> DividedBesideABatchInTheLogAsync(bool stamped = false, params string[] alsoPrepared)
    {
        var pair = new DividingPair();
        if (stamped)
            pair.Donor.EditRow(static row => row.ShardIndex = 0);
        await pair.WriteAsync();
        var batch = Guid.NewGuid();
        using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
        {
            if (stamped)
                LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
            foreach (var key in alsoPrepared.Append("m06"))
                await PrepareAsync(pair.Donor.Grain, batch, key);
        }

        Assert.That(pair.Donor.Writer!.Appended[^1].PrepareStampOriginal, Is.EqualTo(stamped), "precondition: the prepare says so");
        var partition = WalPartitionHash.Compute("m06", DeferredWorkPartitions);
        var prepare = pair.Donor.Wal[partition].NewestOffset;
        await pair.Donor.RestartAsync(cleanly: true);
        await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(pair.Born.Row.LowKeyInclusive, "m06"), Is.LessThanOrEqualTo(0), "precondition: the key moved");
        Assert.That(pair.BirthPins[partition], Is.GreaterThanOrEqualTo(prepare), "precondition: the birth pin lets the prepare be trimmed");
        return (pair, batch);
    }

    /// <summary>What the leaf stored still names the batch, but the batch has ended here since.</summary>
    [Test]
    public async Task New_leaf_that_restarted_after_the_batch_ended_holds_no_read_back(
        [Values] bool snapshot, [Values] bool committed, [Values] bool stillReported)
    {
        var (pair, batch) = await DividedBesideABatchThenReopenedAsync(snapshot);
        var decision = committed ? TxStatus.Committed : TxStatus.Aborted;
        pair.Born.Registry.GetStatusAsync(batch).Returns(stillReported ? decision : TxStatus.Indeterminate);
        pair.Born.Registry.GetRecordedStatusAsync(batch).Returns(decision);

        // An abort goes only to the leaf that has the prepare (#7114).
        if (committed)
        {
            await pair.Born.Grain.ApplyTxTerminalAsync(
                batch, committed: true, new Dictionary<string, byte[]> { ["m06"] = DeferredWorkValue("saga") });
        }

        pair.Born.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        await pair.Born.RestartAsync(cleanly: false);

        Assert.That(await pair.Born.Grain.GetAsync("m06"), Is.EqualTo(DeferredWorkValue(committed ? "saga" : "v14")));
    }

    /// <summary>
    /// The batch ended on the old leaf after the new one had its marker and before the row moved. The row brings the
    /// value along, and no end of the batch ever reaches the new leaf: only the prepare's stamp says so.
    /// </summary>
    [Test]
    public async Task New_leaf_that_restarted_serves_a_row_that_brought_the_batchs_value_along()
    {
        var pair = await DividingPair.DividedAsync();
        var batch = Guid.NewGuid();
        var prepared = HybridLogicalClock.Tick(await pair.Born.Grain.GetClockAsync());
        using (LatticeOriginalPrepareStampContext.With(new Dictionary<string, HybridLogicalClock> { ["m06"] = prepared }))
            await pair.Born.Grain.MarkSagaShadowAsync(batch, ["m06"]);
        await pair.Born.Grain.MergeEntriesAsync(new() { ["m06"] = LwwValue<byte[]>.Create(DeferredWorkValue("saga"), prepared) });
        pair.Born.Registry.GetStatusAsync(batch).Returns(TxStatus.Committed);
        Assert.That(await pair.Born.Grain.GetAsync("m06"), Is.EqualTo(DeferredWorkValue("saga")), "precondition: before the restart");

        pair.Born.OnSave = null;
        await pair.Born.RestartAsync(cleanly: true);

        Assert.That(pair.Born.Stored!.BatchesOpenElsewhere, Is.Not.Null, "precondition: the snapshot names the batch");
        Assert.That(await pair.Born.Grain.GetAsync("m06"), Is.EqualTo(DeferredWorkValue("saga")));
    }

    /// <summary>
    /// The store merged the leaf's newest snapshot with an older one that still named the batch. Nothing of the
    /// batch is left to read in the log. If the marker had the prepare's stamp, so has the older snapshot;
    /// otherwise only the leaf's own record says that the batch has ended here.
    /// </summary>
    [Test]
    public async Task New_leaf_serves_the_batchs_value_when_a_merged_snapshot_still_names_the_batch([Values] bool stampKnown)
    {
        var pair = await DividingPair.DividedAsync();
        var batch = Guid.NewGuid();
        var prepared = HybridLogicalClock.Tick(await pair.Born.Grain.GetClockAsync());
        using (LatticeOriginalPrepareStampContext.With(stampKnown ? new Dictionary<string, HybridLogicalClock> { ["m06"] = prepared } : null))
            await pair.Born.Grain.MarkSagaShadowAsync(batch, ["m06"]);
        pair.Born.OnSave = null;
        await pair.Born.RestartAsync(cleanly: true);
        var (named, stamps) = (pair.Born.Stored!.BatchesOpenElsewhere, pair.Born.Stored.StampsOfBatchesOpenElsewhere);
        Assert.That((named?.ContainsKey("m06"), stamps is not null), Is.EqualTo((true, stampKnown)), "precondition: the older snapshot");

        pair.Born.Registry.GetStatusAsync(batch).Returns(TxStatus.Committed);
        await pair.Born.Grain.ApplyPreparedReplayCommitAsync(
            batch, [new() { TransactionId = batch, Key = "m06", Value = DeferredWorkValue("saga"), Timestamp = prepared, StampIsOriginal = true }], prepared);
        await pair.Born.RestartAsync(cleanly: true);
        Assert.That(pair.Born.Stored!.BatchesOpenElsewhere, Is.Null, "precondition: the leaf itself no longer names it");
        (pair.Born.Stored.BatchesOpenElsewhere, pair.Born.Stored.StampsOfBatchesOpenElsewhere) = (named, stamps);
        pair.Born.Crash();
        await pair.Born.ActivateAsync();

        Assert.That(await pair.Born.Grain.GetAsync("m06"), Is.EqualTo(DeferredWorkValue("saga")));
    }

    /// <summary>The leaf that restarted divides in turn: the next one waits for the value as well, and also after its own restart.</summary>
    [Test]
    public async Task Leaf_that_divides_after_a_restart_passes_on_which_batches_its_keys_wait_for([Values] bool nextRestarts)
    {
        var pair = new DividingPair();
        await pair.WriteAsync();
        var batch = Guid.NewGuid();
        await pair.Donor.Grain.MarkSagaShadowAsync(batch, ["m06"]);
        await pair.Donor.Grain.MergeEntriesAsync(new()
        {
            ["m06"] = LwwValue<byte[]>.Create(DeferredWorkValue("before"), HybridLogicalClock.Tick(await pair.Donor.Grain.GetClockAsync())),
        });
        await pair.Donor.Grain.CaptureSnapshotAsync();
        pair.Donor.Crash();
        await pair.Donor.ActivateAsync();
        await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(pair.Born.Row.LowKeyInclusive, "m06"), Is.LessThanOrEqualTo(0), "precondition: the key moved");
        if (nextRestarts)
            await pair.ReopenBornAsync();

        pair.Born.Registry.GetStatusAsync(batch).Returns(TxStatus.Committed);
        await Assert.ThatAsync(() => pair.Born.Grain.GetAsync("m06"), Throws.InstanceOf<StaleShardRoutingException>());
    }
}
