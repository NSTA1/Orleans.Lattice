using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The end of an atomic batch brings a counter's change to a leaf that has not staged it, or has settled it already
/// (issue #7141). It also brings the value from when the change was staged, with amounts that were deleted since.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>The batch's end as its coordinator sends it to a shard whose leaf may lack the prepare.</summary>
    private static async Task EndAsync(DeletedBatchLeaf it, Guid batch, (byte[] Value, byte[] Delta) staged, bool saysChange = true, HybridLogicalClock? stamp = null, LatticeMergeMode kind = LatticeMergeMode.GCounter)
    {
        it.LogCommit(batch);
        using var stamps = LatticeOriginalPrepareStampContext.With(stamp is { } at ? new() { [it.Key] = at } : null);
        using var changes = LatticeTerminalChangeContext.With(
            saysChange ? new() { [it.Key] = (staged.Delta, it.Leaf.MergeMode is null ? kind : LatticeMergeMode.LwwRegister) } : null);
        await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [it.Key] = staged.Value });
    }

    [Test]
    public async Task What_was_deleted_stays_deleted_when_a_batchs_end_brings_the_counter(
        [Values("no prepare", "no prepare, deleted", "no prepare, ended, deleted", "no prepare, ended, deleted, increased",
            "settled before a delete", "settled before a delete, increased", "ended, deleted", "ended, deleted, increased")] string story,
        [Values] bool undeclared, [Values] bool range, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range, 1, 1) { Undeclared = undeclared };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var batch = Guid.NewGuid();
        var staged = await StageAsync(it, 2);
        if (!story.StartsWith("no prepare"))
            await PrepareAsync(it, batch, staged);

        if (story.Contains("ended"))
            await EndAsync(it, batch, staged);
        else if (story.StartsWith("settled"))
            it.LogCommit(batch);
        if (story.Contains("delete"))
            await it.DeleteAsync();
        if (story.EndsWith("increased"))
            await it.WriteAsync(it.Key, 4);
        await EndAsync(it, batch, staged);

        int? expected = story switch
        {
            "no prepare" => 10,
            "no prepare, deleted" => 2,
            _ when story.EndsWith("increased") => 4,
            _ => null,
        };
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");

        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected), how);
        if (how == "online snapshot")
            return;
        await EndAsync(it, batch, staged);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the end once more");
    }

    /// <summary>
    /// The batch was confirmed, and a plain value replaced what it had added. Its end has not come to this shard yet when the slot moves on, and it comes to the next shard later. That shard has to
    /// know that the change is not missing in the value, but replaced by it: also from a leaf that has opened since and found both in its log.
    /// </summary>
    [Test]
    public async Task A_value_that_replaced_a_batchs_change_says_so_to_the_next_shard(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool isDeletedFirst,
        [Values("stays open", "opens from the log", "opens from a snapshot")] string closing, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (home, away) = (CounterLeaf(mode, undeclared: true), CounterLeaf(mode, undeclared: true));
        await home.OpenAsync();
        await away.OpenAsync();
        var (batch, at) = (Guid.NewGuid(), await NextStampAsync(home));
        await PrepareChangeAsync(home, batch, mode, 4, at, isPassedOn: false);
        home.Decide(batch);
        if (isDeletedFirst)
            await home.Leaf.Grain.DeleteAsync(home.Key);
        await home.Leaf.Grain.SetAsync(home.Key, await PlainAsync(mode, 16));
        await CloseWhileAwayAsync(home, closing, how);
        await SendPageAsync(home, away);
        await away.WriteAsync(away.Key, 32);

        await EndAsync(away, batch, (await PlainAsync(mode, 4), ChangeBy(mode, 4)), stamp: at, kind: mode);

        await HoldsAsync(away, 48, how);
    }

    /// <summary>
    /// The snapshot has the change, and the leaf's row was not written since. The leaf stops, and the end that comes once
    /// more has to find that its change was added.
    /// </summary>
    [Test]
    public async Task What_was_deleted_stays_deleted_when_the_end_comes_again_after_a_snapshot_and_a_stop(
        [Values] bool undeclared, [Values] bool range, [Values] bool staged, [Values] bool deletedBefore, [Values] bool increased)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range, 1, 1) { Undeclared = undeclared, WritesRowRarely = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var batch = Guid.NewGuid();
        var change = await StageAsync(it, 2);
        if (staged)
            await PrepareAsync(it, batch, change);
        await EndAsync(it, batch, change);
        if (deletedBefore)
            await it.DeleteAsync();
        await it.Leaf.Grain.CaptureSnapshotAsync();
        await StoreSnapshotAsync(it);
        if (!deletedBefore)
            await it.DeleteAsync();
        if (increased)
            await it.WriteAsync(it.Key, 4);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        await EndAsync(it, batch, change);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(increased ? 4 : (int?)null));
    }

    /// <summary>The leaf's row was being written when the snapshot was taken, and is not when the leaf stops.</summary>
    [Test]
    public async Task What_was_deleted_stays_deleted_when_the_row_was_being_written_at_the_snapshot()
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 1, 1) { WritesRowRarely = true };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        var change = await StageAsync(it, 2);
        await PrepareAsync(it, batch, change);
        await EndAsync(it, batch, change);
        await it.DeleteAsync();
        it.Leaf.HoldWitnesses = new TaskCompletionSource();
        var writing = it.Leaf.Grain.FlushTerminalWitnessAsync();
        await StoreSnapshotAsync(it);
        it.Leaf.Crash();
        it.Leaf.HoldWitnesses.SetResult();
        await Assert.ThatAsync(() => writing, Throws.InstanceOf<IOException>(), "precondition: the write is lost");
        it.Leaf.HoldWitnesses = null;
        await it.Leaf.ActivateAsync();
        await EndAsync(it, batch, change);

        Assert.That(await it.ReadAsync(it.Key), Is.Null);
    }

    /// <summary>Many batches end before the leaf's row is written again. The snapshot does not grow with them.</summary>
    [Test]
    public async Task A_snapshot_carries_only_so_many_ends_of_batches()
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 1, 1) { WritesRowRarely = true };
        await it.OpenAsync();
        await it.GoOnAsync(10);
        await StoreSnapshotAsync(it);
        var few = it.Leaf.Stored!.UnstoredWitnesses!.Sum(static witness => witness.Keys.Length);
        await it.GoOnAsync(BPlusLeafGrain.MaxWitnessKeysInSnapshot);
        await StoreSnapshotAsync(it);

        Assert.That((few, it.Leaf.Stored!.UnstoredWitnesses), Is.EqualTo((10, (AppliedTerminalWitness[]?)null)));
        Assert.That(it.Leaf.Witnesses, Has.Count.EqualTo(BPlusLeafGrain.MaxWitnessKeysInSnapshot + 10), "all are stored beside the row");
    }

    /// <summary>
    /// Issue #7091. A new leaf has a counter's change from a prepare that is older than its birth. The counter is logged once
    /// more when the batch ends, and that must neither add the change twice nor bring back what is deleted later.
    /// </summary>
    [Test]
    public async Task Counter_changed_by_a_prepare_older_than_the_leaf_is_logged_again_when_the_batch_ends(
        [Values] bool undeclared, [Values("", "trimmed", "deleted", "increased")] string then, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 1, 1) { Undeclared = undeclared };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var batch = Guid.NewGuid();
        var staged = await StageAsync(it, 2);
        await PrepareAsync(it, batch, staged);
        var wal = it.Leaf.Wal[WalPartitionHash.Compute(it.Key, it.Leaf.Wal.Length)];
        var prepare = wal.NewestOffset;
        it.Leaf.EditRow(row => (row.BatchesOpenAtBirth, row.LogEndsAtBirth) = ([new(it.Key, batch, null)], [.. it.Leaf.Wal.Select(static log => log.NewestOffset)]));
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();

        await EndAsync(it, batch, staged);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(10), "the open leaf");
        Assert.That(wal.NewestOffset, Is.EqualTo(prepare + 1), "the counter is logged once more");
        Assert.That(it.Leaf.State.State.BatchesOpenAtBirth, Is.Null, "and the batch is forgotten");
        if (then == "trimmed")
            wal.TrimThrough(prepare);
        else if (then == "deleted")
            await it.DeleteAsync();
        else if (then == "increased")
            await it.WriteAsync(it.Key, 4);
        int? expected = then switch { "deleted" => null, "increased" => 14, _ => 10 };
        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected), how);
    }

    /// <summary>
    /// The row cannot be logged when the batch ends, so the end is not confirmed. The leaf stops, and the prepare is trimmed. Nothing here has what the batch did then, and the leaf must not have noted that
    /// the batch is over for the key: a read waits until the end is sent again. That one, and the same end once more, count once.
    /// </summary>
    [Test]
    public async Task What_an_old_prepare_did_is_not_passed_over_if_it_could_not_be_logged(
        [Values("value", "change", "delete")] string kind, [Values] bool isStamped, [Values] bool trimmed, [Values] bool isToldTwice)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 1, 1) { Undeclared = true };
        await it.OpenAsync();
        it.Leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        var batch = Guid.NewGuid();
        if (kind == "value")
        {
            using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
            using var order = LatticeAtomicBatchContext.With((1, 0), null, null, null);
            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
            await PrepareAsync(it.Leaf.Grain, batch, GCounterState(("r4", 4)), it.Key);
        }
        else
        {
            await StageOnAsync(it.Leaf.Grain, batch, kind == "change" ? 4 : null, it.Key);
        }

        var at = (await it.Leaf.Grain.GetPendingMutationsForSlotsAsync([.. Enumerable.Range(0, 64)], 64)).Single().Timestamp;
        var wal = it.Leaf.Wal[WalPartitionHash.Compute(it.Key, it.Leaf.Wal.Length)];
        var prepare = wal.NewestOffset;
        var known = new BatchOpenElsewhere(it.Key, batch, null);
        if (isStamped)
            known = kind switch { "value" => known with { PreparedAt = at }, "change" => known with { ChangedAt = at }, _ => known with { DeletedAt = at } };
        it.Leaf.EditRow(row => (row.BatchesOpenAtBirth, row.LogEndsAtBirth) = ([known], [.. it.Leaf.Wal.Select(static log => log.NewestOffset)]));
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        it.Leaf.Writer!.HoldAppends = new();
        it.Leaf.Writer.HoldAppends.SetException(new TimeoutException("not appended"));
        await Assert.ThatAsync(SendEndAsync, Throws.InstanceOf<TimeoutException>());
        it.Leaf.Writer.HoldAppends = null;
        int? expected = kind == "delete" ? null : 4;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "precondition: the leaf has it");

        it.Leaf.Crash();
        if (trimmed)
            wal.TrimThrough(prepare);
        await it.Leaf.ActivateAsync();
        if (trimmed && kind != "delete")
            await Assert.ThatAsync(() => it.ReadAsync(it.Key), Throws.InstanceOf<StaleShardRoutingException>(), "it is missing");
        for (var sent = 0; sent < (isToldTwice ? 2 : 1); sent++)
        {
            await SendEndAsync();
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), $"the end is sent again, {sent}");
        }

        for (var opening = 1; opening <= 3; opening++)
        {
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), $"after opening {opening}");
        }

        async Task SendEndAsync()
        {
            if (kind != "delete")
            {
                await EndAsync(it, batch, (GCounterState(("r4", 4)), GCounterDeltaBytes("r4", 4)), saysChange: kind == "change", stamp: at);
                return;
            }

            it.LogCommit(batch);
            using var stamps = LatticeOriginalPrepareStampContext.With(new() { [it.Key] = at });
            using var deletes = LatticeTerminalDeleteContext.With(new() { [it.Key] = false });
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
        }
    }

    /// <summary>
    /// The new leaf has the change from a prepare that is older than its birth, and stops before the batch's end has come and
    /// the change is logged. The end that is sent again has to bring it exactly once, whether or not the prepare is still
    /// there, and not at all once the counter was deleted.
    /// </summary>
    [Test]
    public async Task Counter_gets_a_change_from_an_old_prepare_once_when_the_end_is_sent_again(
        [Values] bool undeclared, [Values] bool appendFails, [Values] bool trimmed, [Values] bool snapshot,
        [Values("", "increased", "deleted", "deleted, increased")] string then)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 1, 1) { Undeclared = undeclared };
        await it.OpenAsync();
        it.Leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        var batch = Guid.NewGuid();
        var staged = await StageAsync(it, 2);
        await PrepareAsync(it, batch, staged);
        var wal = it.Leaf.Wal[WalPartitionHash.Compute(it.Key, it.Leaf.Wal.Length)];
        var prepare = wal.NewestOffset;
        it.Leaf.EditRow(row => (row.BatchesOpenAtBirth, row.LogEndsAtBirth) = ([new(it.Key, batch, null)], [.. it.Leaf.Wal.Select(static log => log.NewestOffset)]));
        await it.WriteAsync(it.Key, 8);
        if (!appendFails)
            it.LogCommit(batch);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        if (appendFails)
        {
            it.Leaf.Writer!.HoldAppends = new();
            it.Leaf.Writer.HoldAppends.SetException(new TimeoutException("not appended"));
            await Assert.ThatAsync(() => EndAsync(it, batch, staged), Throws.InstanceOf<TimeoutException>());
            it.Leaf.Writer.HoldAppends = null;
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(10), "precondition: the leaf has the change");
        if (snapshot)
        {
            it.Leaf.OnSave = null;
            await it.Leaf.Grain.CaptureSnapshotAsync();
            Assert.That(it.Leaf.Stored, Is.Not.Null, "precondition: a snapshot is stored");
        }

        if (then.StartsWith("deleted"))
            await it.DeleteAsync();
        if (then.EndsWith("increased"))
            await it.WriteAsync(it.Key, 4);
        await it.Leaf.Grain.SetPrevSiblingAsync(GrainId.Create("leaf", Guid.NewGuid().ToString("N")));
        Assert.That(it.Leaf.Witnesses.ContainsKey(batch), Is.EqualTo(snapshot || then.StartsWith("deleted")), "whether the row write stored the witness");
        it.Leaf.Crash();
        if (trimmed)
            wal.TrimThrough(prepare);
        await it.Leaf.ActivateAsync();

        int? expected = then switch { "" => 10, "increased" => 14, "deleted" => null, _ => 4 };
        if (trimmed && !snapshot && !then.StartsWith("deleted"))
            await Assert.ThatAsync(() => it.ReadAsync(it.Key), Throws.InstanceOf<StaleShardRoutingException>(), "the change is missing");
        else
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "before the end");
        for (var sent = 0; sent < 2; sent++)
        {
            await EndAsync(it, batch, staged);
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), $"the end, {sent}");
        }

        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "after another restart");
    }

    /// <summary>
    /// The opposite case: the prepare is above the leaf's birth, so its pin keeps it, also if the leaf still waits for the
    /// batch because of a marker that its snapshot names. Nothing is held back and nothing is logged again.
    /// </summary>
    [Test]
    public async Task Leaf_whose_pin_keeps_the_prepare_stores_the_witness_with_its_next_row_and_logs_nothing([Values] bool named)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 1, 1);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var batch = Guid.NewGuid();
        if (named)
            await it.Leaf.Grain.MarkSagaShadowAsync(batch, [it.Key]);
        await StoreSnapshotAsync(it);
        Assert.That(it.Leaf.Stored!.BatchesOpenElsewhere?.ContainsKey(it.Key) == true, Is.EqualTo(named), "precondition: the snapshot names the batch");
        it.Leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        it.Leaf.EditRow(row => row.LogEndsAtBirth = [.. it.Leaf.Wal.Select(static log => log.NewestOffset)]);
        await PrepareAsync(it, batch, await StageAsync(it, 2));
        it.LogCommit(batch);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(10), "precondition: the leaf has read prepare and commit");

        await it.Leaf.Grain.SetPrevSiblingAsync(GrainId.Create("leaf", Guid.NewGuid().ToString("N")));
        Assert.That(it.Leaf.Witnesses.GetValueOrDefault(batch), Is.EqualTo(new[] { it.Key }), "what the row write stored with it");

        var logged = it.Leaf.Writer!.Appended.Count;
        await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
        Assert.That(it.Leaf.Writer.Appended, Has.Count.EqualTo(logged));
    }

    [Test]
    public async Task The_end_of_a_batch_that_says_no_change_keeps_what_was_written_since([Values] bool deleted)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 1, 1);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var staged = await StageAsync(it, 2);
        await it.WriteAsync(it.Key, 4);
        var batch = Guid.NewGuid();
        await EndAsync(it, batch, staged, saysChange: false);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(14));
        if (!deleted)
            return;

        await it.DeleteAsync();
        await EndAsync(it, batch, staged, saysChange: false);
        Assert.That(await it.ReadAsync(it.Key), Is.Null, "a coordinator of v10.6.0 sends the end twice");
    }

    [Test]
    public async Task A_change_that_comes_with_its_stamp_is_added_once([Values] bool undeclared, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 1, 1) { Undeclared = undeclared };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var staged = await StageAsync(it, 2);
        var stamp = await it.Leaf.Grain.GetClockAsync();
        await it.WriteAsync(it.Key, 4);
        var batch = Guid.NewGuid();
        await EndAsync(it, batch, staged, stamp: stamp);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(14), "the row is newer than the stamp, and the change is not in it");

        await it.DeleteAsync();
        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.Null, how);
        if (how == "online snapshot")
            return;
        await EndAsync(it, batch, staged, stamp: stamp);
        Assert.That(await it.ReadAsync(it.Key), Is.Null, "the end once more");
    }

    [Test]
    public async Task The_saga_is_told_the_stamp_of_a_change_that_a_silo_of_v10_6_0_takes_for_a_plain_value([Values] bool undeclared)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 1, 1) { Undeclared = undeclared };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        await PrepareAsync(it, batch, await StageAsync(it, 2));
        var prepared = (await it.Leaf.Grain.GetPendingMutationsForSlotsAsync([0], 1)).Single();
        Assert.That((await it.Leaf.Grain.GetOriginalPrepareStampsAsync(batch))![it.Key], Is.EqualTo(undeclared ? prepared.Timestamp : null));
    }

    [Test]
    public async Task A_plain_value_stays_when_a_batchs_end_brings_a_counters_change()
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 1, 1) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var staged = await StageAsync(it, 2);
        await it.Leaf.Grain.SetAsync(it.Key, "plain"u8.ToArray());
        await EndAsync(it, Guid.NewGuid(), staged);
        Assert.That(await it.Leaf.Grain.GetAsync(it.Key), Is.EqualTo("plain"u8.ToArray()));
    }

    /// <summary>A shard is being split. The new one has the batch's change before the old one, which still owns the key, deletes the counter.</summary>
    [Test]
    public async Task A_counter_deleted_in_the_shard_that_owns_it_is_deleted_in_the_new_one(
        [Values] bool staged, [Values] bool copied, [Values] bool undeclared, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (from, to) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared), CounterLeaf(LatticeMergeMode.GCounter, undeclared));
        await from.OpenAsync();
        await to.OpenAsync();
        await from.WriteAsync(from.Key, 8);
        if (copied)
            await SendAsync(from, to);
        var batch = Guid.NewGuid();
        var change = await StageAsync(from, 2);
        await PrepareAsync(from, batch, change);
        if (staged)
        {
            var prepare = (await from.Leaf.Grain.GetPendingMutationsForSlotsAsync([ShardMap.GetVirtualSlot(from.Key, 64)], 64)).Single();
            using (LatticeOriginalPrepareStampContext.With(new() { [to.Key] = prepare.Timestamp }))
            using (LatticeDeltaContext.With(change.Delta))
            using (LatticeStagedKindContext.With(to.Key, LatticeMergeMode.GCounter))
                await PrepareAsync(to.Leaf.Grain, batch, change.Value, to.Key);
        }

        await EndAsync(from, batch, change);
        await EndAsync(to, batch, change);
        await from.DeleteAsync();
        await SendAsync(from, to);

        Assert.That(await to.ReadAsync(to.Key), Is.Null);
        await to.PadAsync();
        Assert.That(await ReadAfterAsync(to, how, to.Key), Is.Null, how);
    }
}
