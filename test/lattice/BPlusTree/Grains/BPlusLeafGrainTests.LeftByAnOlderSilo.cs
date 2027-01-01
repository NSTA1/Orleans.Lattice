using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A silo of v10.6.0 is replaced while atomic batches are between their decision and their end, in a tree that declares a counter or set (issue #7131). It had carried out a decided batch in memory. What it has left: a snapshot that claims the
/// batch's prepare, no prepare any more in the leaf's row, and a stored witness that the batch is over for the key. No row that is stored has the change.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static readonly LatticeMergeMode[] DeclaredKinds = [LatticeMergeMode.GCounter, LatticeMergeMode.OrSet];

    /// <summary>The value of a key that holds these changes.</summary>
    private static async Task<byte[]> ValueOfAsync(LatticeMergeMode mode, params int[] amounts)
    {
        var other = CounterLeaf(mode, undeclared: false);
        await other.OpenAsync();
        foreach (var amount in amounts)
            await other.WriteAsync(other.Key, amount);
        return (await other.Leaf.Grain.GetAsync(other.Key))!;
    }

    private static async Task PrepareOnAsync(DeletedBatchLeaf it, Guid batch, LatticeMergeMode mode, int amount, byte[] staged)
    {
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        using var delta = LatticeDeltaContext.With(ChangeBy(mode, amount));
        await PrepareAsync(it.Leaf.Grain, batch, staged, it.Key);
    }

    /// <summary>The leaf stops as a silo of v10.6.0 leaves it that had carried out these batches in memory.</summary>
    private static async Task StopAsOlderSiloAsync(DeletedBatchLeaf it, params Guid[] carriedOut)
    {
        await OpenOnceMoreAsync(it);
        await it.Leaf.Grain.DriveStarvedCheckpointAsync();
        await StoreSnapshotAsync(it);
        var stored = it.Leaf.Stored!;
        Assert.That(stored.SnapshotOffsetsByPartition![1], Is.EqualTo(it.Leaf.Wal[1].NewestOffset), "precondition: the snapshot claims the prepares");
        StoreAsOlderSilo(it);
        it.Leaf.EditRow(static row => row.UnresolvedReplayWork = null);
        foreach (var batch in carriedOut)
        {
            it.Decide(batch);
            it.Leaf.Witnesses[batch] = [it.Key];
            it.Leaf.WitnessTimes[batch] = DateTime.UtcNow.Ticks;
        }

        it.Leaf.Stored!.CapturedAtTicks = DateTime.UtcNow.Ticks;
        it.Leaf.Crash();
    }

    /// <summary>As a coordinator ends a batch: with the whole value that was staged, and the change.</summary>
    private static async Task EndWithChangeAsync(DeletedBatchLeaf it, Guid batch, LatticeMergeMode mode, int amount, byte[] staged)
    {
        it.LogCommit(batch);
        using var changes = LatticeTerminalChangeContext.With(new() { [it.Key] = (ChangeBy(mode, amount), mode) });
        await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [it.Key] = staged });
    }

    /// <summary>The end still brings the change. The witness refused it, and the confirmed change was lost.</summary>
    [Test]
    public async Task A_change_that_an_older_silo_had_in_memory_only_comes_with_the_batchs_end(
        [ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode, [Values] bool hadValue, [Values("", "opens", "stores and opens")] string between, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        if (hadValue)
            await it.WriteAsync(it.Key, 8);
        var batch = Guid.NewGuid();
        await PrepareOnAsync(it, batch, mode, 4, await ValueOfAsync(mode, hadValue ? [8, 4] : [4]));
        await StopAsOlderSiloAsync(it, batch);
        await it.Leaf.ActivateAsync();
        if (between.StartsWith("stores"))
            await StoreSnapshotAsync(it);
        if (between.EndsWith("opens"))
            await OpenOnceMoreAsync(it);

        await EndWithChangeAsync(it, batch, mode, 4, await ValueOfAsync(mode, hadValue ? [8, 4] : [4]));

        await HoldsAsync(it, hadValue ? 12 : 4, how);
    }

    /// <summary>The key was deleted after the change had been added. The witness is right then, and the end must not bring the change back.</summary>
    [Test]
    public async Task A_change_that_was_deleted_on_the_older_silo_does_not_come_back_with_the_end([ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode)
    {
        var it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        await PrepareOnAsync(it, batch, mode, 4, await ValueOfAsync(mode, 4));
        await StopAsOlderSiloAsync(it, batch);
        Log(it.Leaf, 1, BuildDelete(it.Key, treeId: MaterialiserTreeId) with { Timestamp = new() { WallClockTicks = DateTime.UtcNow.Ticks }, ShardIndex = 0 });
        await it.Leaf.ActivateAsync();

        await EndWithChangeAsync(it, batch, mode, 4, await ValueOfAsync(mode, 4));

        Assert.That(await it.ReadAsync(it.Key), Is.Null);
    }

    /// <summary>
    /// The end of another batch (2) is over too, and brought nothing since that silo had added the change already. Nobody brings it again, and only the value that this batch has staged on top still holds it. That comes with the end, or is in a
    /// prepare that lies here. However often the leaf opens before, from snapshots of its own.
    /// </summary>
    [Test]
    public async Task A_change_that_only_another_batchs_value_still_holds_is_taken_from_there(
        [ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode, [Values] bool isPreparedAfterTheSnapshot, [Values(0, 1, 2)] int openings, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (older, newer, staged) = (Guid.NewGuid(), Guid.NewGuid(), await ValueOfAsync(mode, 8, 2, 4));
        await PrepareOnAsync(it, older, mode, 2, await ValueOfAsync(mode, 8, 2));
        if (isPreparedAfterTheSnapshot)
        {
            await StopAsOlderSiloAsync(it, older);
            Log(it.Leaf, 1, BuildPreparedSet(newer, it.Key, staged) with
            {
                Delta = ChangeBy(mode, 4), Mode = mode, Timestamp = new() { WallClockTicks = DateTime.UtcNow.Ticks }, ShardIndex = 0,
            });
        }
        else
        {
            await PrepareOnAsync(it, newer, mode, 4, staged);
            await StopAsOlderSiloAsync(it, older, newer);
        }

        it.LogCommit(older);
        await it.Leaf.ActivateAsync();
        for (var opening = 0; opening < openings; opening++)
        {
            await StoreSnapshotAsync(it);
            await OpenOnceMoreAsync(it);
        }

        await EndWithChangeAsync(it, newer, mode, 4, staged);

        await HoldsAsync(it, 14, how);
    }

    /// <summary>
    /// The same, but that silo has stopped before it stored the witness. Only the log says that the older batch (2) is over, and the leaf has nothing of it. The newer one (4) can be decided already, and then the opening carries it out.
    /// </summary>
    [Test]
    public async Task A_change_whose_witness_an_older_silo_has_not_stored_is_taken_from_another_batchs_value(
        [ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode, [Values] bool isDecided, [Values(0, 1, 2)] int openings, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (older, newer, staged) = (Guid.NewGuid(), Guid.NewGuid(), await ValueOfAsync(mode, 8, 2, 4));
        await PrepareOnAsync(it, older, mode, 2, await ValueOfAsync(mode, 8, 2));
        await StopWithoutWitnessAsync(it, older, newer, mode, staged);
        if (isDecided)
            it.Decide(newer);
        await it.Leaf.ActivateAsync();
        for (var opening = 0; opening < openings; opening++)
        {
            await StoreSnapshotAsync(it);
            await OpenOnceMoreAsync(it);
        }

        await EndWithChangeAsync(it, newer, mode, 4, staged);

        await HoldsAsync(it, 14, how);
    }

    /// <summary>An end without a witness can be of a batch that is not for this leaf. Nothing comes back then that was deleted or overwritten after the other batch had read it.</summary>
    [Test]
    public async Task An_end_without_a_witness_brings_nothing_back_that_was_deleted_since(
        [ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode, [Values] bool isDeletedAfterTheTakeover, [Values] bool isDecided, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (notForHere, open, staged) = (Guid.NewGuid(), Guid.NewGuid(), await ValueOfAsync(mode, 8, 4));
        await StopWithoutWitnessAsync(it, notForHere, open, mode, staged);
        if (!isDeletedAfterTheTakeover)
            Log(it.Leaf, 1, BuildDelete(it.Key, treeId: MaterialiserTreeId) with { Timestamp = new() { WallClockTicks = DateTime.UtcNow.Ticks }, ShardIndex = 0 });
        if (isDecided && !isDeletedAfterTheTakeover)
            it.Decide(open);
        await it.Leaf.ActivateAsync();
        if (isDeletedAfterTheTakeover)
            await it.DeleteAsync();

        await EndWithChangeAsync(it, open, mode, 4, staged);

        await HoldsAsync(it, 4, how);
    }

    /// <summary>The opening is cut short after it has read that end, and is tried again by the same activation. Once more the log alone says what is missing.</summary>
    [Test]
    public async Task An_end_without_a_witness_is_found_again_when_the_opening_is_tried_again([ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode, [Values] bool isDecided)
    {
        var it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (older, newer, staged) = (Guid.NewGuid(), Guid.NewGuid(), await ValueOfAsync(mode, 8, 2, 4));
        await PrepareOnAsync(it, older, mode, 2, await ValueOfAsync(mode, 8, 2));
        await StopWithoutWitnessAsync(it, older, newer, mode, staged);
        var isCutShort = false;
        it.Leaf.Registry.GetStatusForSettlementAsync(newer).Returns(_ =>
        {
            if (isCutShort)
                return Task.FromResult(isDecided ? TxStatus.Committed : TxStatus.InFlight);
            isCutShort = true;
            throw new OperationCanceledException("cut short");
        });
        Assert.CatchAsync(it.Leaf.ActivateAsync);
        Assert.That(isCutShort, Is.True, "precondition");
        // The first request still meets the attempt that was cut short.
        Assert.CatchAsync(() => it.Leaf.Grain.GetAsync(it.Key));
        await it.Leaf.Grain.GetRawEntryAsync(it.Key);

        await EndWithChangeAsync(it, newer, mode, 4, staged);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(14));
    }

    /// <summary>The value below the other batch's change has expired, before its prepare or after it. An end that is not for this leaf changes nothing of what is read then.</summary>
    [Test]
    public async Task An_end_without_a_witness_brings_no_expired_value_back([Values] bool hasExpiredBeforeThePrepare, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        const LatticeMergeMode mode = LatticeMergeMode.GCounter;
        var (without, with) = (await TellAsync(false), await TellAsync(true));
        Assert.That(with, Is.EqualTo(without));

        async Task<int?> TellAsync(bool hasEnd)
        {
            var it = CounterLeaf(mode, undeclared: false);
            await it.OpenAsync();
            var expiry = DateTime.UtcNow.AddSeconds(hasExpiredBeforeThePrepare ? -3600 : 1.5);
            await it.WriteAsync(it.Key, 8, expiry.Ticks);
            var (notForHere, open, staged) = (Guid.NewGuid(), Guid.NewGuid(), await ValueOfAsync(mode, hasExpiredBeforeThePrepare ? [4] : [8, 4]));
            await StopWithoutWitnessAsync(it, notForHere, open, mode, staged, hasEnd);
            if (expiry - DateTime.UtcNow is { Ticks: > 0 } left)
                await Task.Delay(left + TimeSpan.FromMilliseconds(20));
            await it.Leaf.ActivateAsync();

            await EndWithChangeAsync(it, open, mode, 4, staged);

            return await ReadAfterAsync(it, how, it.Key);
        }
    }

    /// <summary>The older batch has a second key here, in another part of the log, whose prepare the snapshot does not claim. So the leaf has something of that batch, and still lacks its change of the first key.</summary>
    [Test]
    public async Task A_change_is_missed_also_if_the_leaf_has_another_prepare_of_its_batch([ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode, [Values] bool isDecided, [Values(0, 1)] int openings, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (older, newer, staged) = (Guid.NewGuid(), Guid.NewGuid(), await ValueOfAsync(mode, 8, 2, 4));
        await PrepareOnAsync(it, older, mode, 2, await ValueOfAsync(mode, 8, 2));
        await StopWithoutWitnessAsync(it, older, newer, mode, staged, otherKey: DeferredWorkKey(0, 50));
        if (isDecided)
            it.Decide(newer);
        await it.Leaf.ActivateAsync();
        for (var opening = 0; opening < openings; opening++)
        {
            await StoreSnapshotAsync(it);
            await OpenOnceMoreAsync(it);
        }

        await EndWithChangeAsync(it, newer, mode, 4, staged);

        Assert.That(await it.ReadAsync(DeferredWorkKey(0, 50)), Is.EqualTo(2));
        await HoldsAsync(it, 14, how);
    }

    /// <summary>
    /// The newer batch, and a third one that changes only another key, have ended in the log too, later than the older batch. Neither end hides that the older batch's change is missing.
    /// </summary>
    [Test]
    public async Task The_end_of_a_batch_that_is_here_hides_no_older_end_without_a_witness([ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode, [Values] bool hasThird, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (older, newer, third, staged) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), await ValueOfAsync(mode, 8, 2, 4));
        await PrepareOnAsync(it, older, mode, 2, await ValueOfAsync(mode, 8, 2));
        await StopWithoutWitnessAsync(it, older, newer, mode, staged, otherKey: hasThird ? DeferredWorkKey(0, 50) : null);
        if (hasThird)
            Log(it.Leaf, 0, BuildPreparedSet(third, DeferredWorkKey(0, 51), await ValueOfAsync(mode, 1)) with { Delta = ChangeBy(mode, 1), Mode = mode, Timestamp = new() { WallClockTicks = DateTime.UtcNow.Ticks }, ShardIndex = 0 });
        foreach (var batch in hasThird ? new[] { newer, third } : [newer])
        {
            it.Decide(batch);
            Log(it.Leaf, 0, BuildTerminal(batch, committed: true) with { Timestamp = new() { WallClockTicks = DateTime.UtcNow.Ticks } });
            await Task.Delay(5);
        }

        await it.Leaf.ActivateAsync();

        await HoldsAsync(it, 14, how);
    }

    /// <summary>The leaf stops as a silo of v10.6.0 leaves it that had carried out <paramref name="ended"/>, whose end is in the log and whose witness is not stored. <paramref name="open"/> was prepared after the snapshot.</summary>
    private static async Task StopWithoutWitnessAsync(DeletedBatchLeaf it, Guid ended, Guid open, LatticeMergeMode mode, byte[] staged, bool hasEnd = true, string? otherKey = null)
    {
        await StopAsOlderSiloAsync(it, ended);
        it.Leaf.Witnesses.Clear();
        it.Leaf.WitnessTimes.Clear();
        if (otherKey is not null)
            Log(it.Leaf, 0, BuildPreparedSet(ended, otherKey, await ValueOfAsync(mode, 2)) with { Delta = ChangeBy(mode, 2), Mode = mode, Timestamp = new() { WallClockTicks = DateTime.UtcNow.Ticks }, ShardIndex = 0 });
        Log(it.Leaf, 1, BuildPreparedSet(open, it.Key, staged) with { Delta = ChangeBy(mode, 4), Mode = mode, Timestamp = new() { WallClockTicks = DateTime.UtcNow.Ticks }, ShardIndex = 0 });
        if (hasEnd)
            Log(it.Leaf, 0, BuildTerminal(ended, committed: true) with { Timestamp = new() { WallClockTicks = DateTime.UtcNow.Ticks } });
        await Task.Delay(5);
    }

    /// <summary>Two silos are replaced one after the other, and the second one, still of v10.6.0, has the leaf in between. It stores its own snapshot from this version's, without what that says, and does not get to the batch's end.</summary>
    [Test]
    public async Task A_change_comes_with_the_end_also_after_a_second_older_silo_had_the_leaf([ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode, [Values] bool hasItStoredFirst, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (batch, staged) = (Guid.NewGuid(), await ValueOfAsync(mode, 8, 4));
        await PrepareOnAsync(it, batch, mode, 4, staged);
        await StopAsOlderSiloAsync(it, batch);
        await it.Leaf.ActivateAsync();
        if (hasItStoredFirst)
            await StoreSnapshotAsync(it);
        StoreAsOlderSilo(it);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();

        await EndWithChangeAsync(it, batch, mode, 4, staged);

        await HoldsAsync(it, 12, how);
    }

    private static void StoreAsOlderSilo(DeletedBatchLeaf it)
    {
        var stored = it.Leaf.Stored!;
        it.Leaf.Stored = new()
        {
            SnapshotOffset = stored.SnapshotOffset, SnapshotOffsetsByPartition = stored.SnapshotOffsetsByPartition, Rows = stored.Rows, EncodedRows = stored.EncodedRows,
            SnapshotBytes = stored.SnapshotBytes,
            // It can also be newer than the witness: that silo has opened from one without the change, and stored the next one from there.
            CapturedAtTicks = DateTime.UtcNow.Ticks,
        };
    }

    /// <summary>A witness in doubt whose change is in the row all the same. The end that comes once more, or another batch's, changes nothing more with it than without, also if the key was deleted or overwritten since.</summary>
    [Test]
    public async Task A_witness_in_doubt_changes_nothing_where_the_row_has_the_change(
        [ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode, [Values("", "deleted", "overwritten")] string since, [Values] bool opensBetween, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (batch, other) = (Guid.NewGuid(), Guid.NewGuid());
        await it.PrepareAsync(batch, 4);
        await it.CommitAsync(batch);
        await StopAsOlderSiloAsync(it, batch);
        await it.Leaf.ActivateAsync();
        int[] left = since switch { "deleted" => [], "overwritten" => [1], _ => [8, 4] };
        if (since == "deleted")
            await it.Leaf.Grain.DeleteAsync(it.Key);
        else if (since == "overwritten")
            await it.Leaf.Grain.SetAsync(it.Key, await ValueOfAsync(mode, 1));
        await PrepareOnAsync(it, other, mode, 2, await ValueOfAsync(mode, [.. left, 2]));
        if (opensBetween)
        {
            await StoreSnapshotAsync(it);
            await OpenOnceMoreAsync(it);
        }

        await EndWithChangeAsync(it, batch, mode, 4, await ValueOfAsync(mode, 8, 4));
        await EndWithChangeAsync(it, other, mode, 2, await ValueOfAsync(mode, [.. left, 2]));

        await HoldsAsync(it, left.Sum() + 2, how);
    }

    /// <summary>The leaf stores a snapshot of its own while it opens for the first time, and stops before it has read all. The next opening still has the witness in doubt.</summary>
    [Test]
    public async Task A_witness_stays_in_doubt_when_the_first_opening_is_cut_short_after_a_snapshot([ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode)
    {
        var it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        await PrepareOnAsync(it, batch, mode, 4, await ValueOfAsync(mode, 4));
        await StopAsOlderSiloAsync(it, batch);
        Log(it.Leaf, 1, BuildCommittedSet(DeferredWorkKey(1, 40), await ValueOfAsync(mode, 1)) with { Timestamp = new() { WallClockTicks = DateTime.UtcNow.Ticks }, Delta = ChangeBy(mode, 1), Mode = mode, ShardIndex = 0 });
        var ofOlderSilo = it.Leaf.Stored;
        it.Leaf.Wal[1].OnRead = async () =>
        {
            await it.Leaf.Grain.CaptureSnapshotAsync();
            throw new OperationCanceledException("cut short");
        };
        Assert.CatchAsync<OperationCanceledException>(it.Leaf.ActivateAsync);
        Assert.That(it.Leaf.Stored, Is.Not.SameAs(ofOlderSilo), "precondition: stored");
        Assert.That(it.Leaf.Stored!.LeafClock, Is.Not.Null, "precondition: of its own");
        it.Leaf.Crash();
        it.Leaf.Wal[1].OnRead = null;
        await it.Leaf.ActivateAsync();

        await EndWithChangeAsync(it, batch, mode, 4, await ValueOfAsync(mode, 4));

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(4));
    }

    /// <summary>A plain change (3) came after the delete of a batch that is still open when the other batch's row is logged. The delete's end leaves it.</summary>
    [Test]
    public async Task A_change_after_an_open_delete_stays_in_the_row_that_an_older_silo_logs(
        [ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode, [Values("opens from the log", "online snapshot")] string how)
    {
        var it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        var (ended, delete) = (Guid.NewGuid(), Guid.NewGuid());
        await it.PrepareAsync(ended, 2);
        await PrepareDeleteAsync(it, delete);
        await it.WriteAsync(it.Key, 3);
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, await ValueOfAsync(mode, 3, 2)) with
        {
            Timestamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), Mode = mode, IsBackstop = true, TransactionId = ended, ShardIndex = 0,
        });
        it.LogCommit(ended);
        it.LogCommit(delete);

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.GreaterThanOrEqualTo(3));
    }

    /// <summary>
    /// At a batch's end v10.6.0 logs its whole row with the change in it (4), and names the kind as the mode only. Taken for a plain value, it cancelled the change of the batch that is still open (2). It takes the place of what was in the row before (8): that was
    /// deleted. The same if a log shard on a silo of v10.6.0 has read the record for this leaf, or one of this version.
    /// </summary>
    [Test]
    public async Task The_row_that_an_older_silo_logs_at_a_batchs_end_replaces_the_row_and_no_open_change(
        [ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode, [Values] bool isReadByOlderSilo, [Values("opens from the log", "online snapshot")] string how)
    {
        var it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (ended, open) = (Guid.NewGuid(), Guid.NewGuid());
        await it.PrepareAsync(open, 2);
        var record = BuildCommittedSet(it.Key, await ValueOfAsync(mode, 4)) with
        {
            Timestamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), Mode = mode, IsBackstop = true, TransactionId = ended, ShardIndex = 0,
        };
        Log(it.Leaf, 1, isReadByOlderSilo ? record : WalRecordConverter.FromWalRecord(WalRecordConverter.ToWalRecord(record, mode, string.Empty)));
        it.LogCommit(ended);
        it.LogCommit(open);

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(6));
    }

    /// <summary>
    /// That silo's clock was behind, so the row it logs (8 and the batch's 4) is as old as the direct change before it (8), or older, and the leaf's row lacks the batch's change. It counts all the same. With a delete or a plain value (1) after it, it is gone.
    /// </summary>
    [Test]
    public async Task The_row_that_an_older_silo_logs_counts_also_below_a_newer_row(
        [ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode, [Values(0, -1)] int counter, [Values("", "deleted", "overwritten")] string since, [Values] bool isPrepareInLog, [Values("opens from the log", "online snapshot")] string how)
    {
        var it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        if (isPrepareInLog)
            await it.PrepareAsync(batch, 4);
        await it.WriteAsync(it.Key, 8);
        var at = (await it.Leaf.Grain.GetRawEntryAsync(it.Key))!.Value.Timestamp;
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, await ValueOfAsync(mode, 8, 4)) with
        {
            Timestamp = counter == 0 ? at : at with { WallClockTicks = at.WallClockTicks - 1 }, Mode = mode, IsBackstop = true, TransactionId = batch, ShardIndex = 0,
        });
        if (since == "deleted")
            Log(it.Leaf, 1, BuildDelete(it.Key, treeId: MaterialiserTreeId) with { Timestamp = Later(at, 2), ShardIndex = 0 });
        else if (since == "overwritten")
            Log(it.Leaf, 1, BuildCommittedSet(it.Key, await ValueOfAsync(mode, 1)) with { Timestamp = Later(at, 2), Mode = mode, ShardIndex = 0 });
        it.LogCommit(batch);

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(since switch { "deleted" => (int?)null, "overwritten" => 1, _ => 12 }));
    }

    /// <summary>A batch wrote a whole value (4) over the counter (8), and its end came twice. That silo's row is the value alone then, and so is what it logs. It has replaced the 8, but not the change of the batch that is still open (2).</summary>
    [Test]
    public async Task A_batchs_whole_value_that_an_older_silo_logs_cancels_no_open_change(
        [ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode, [Values("opens from the log", "online snapshot")] string how)
    {
        var it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (ended, open) = (Guid.NewGuid(), Guid.NewGuid());
        await StagePlainAsync(it, ended, mode, 4);
        await it.PrepareAsync(open, 2);
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, await ValueOfAsync(mode, 4)) with
        {
            Timestamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), Mode = mode, IsBackstop = true, TransactionId = ended, ShardIndex = 0,
        });
        it.LogCommit(ended);
        it.LogCommit(open);

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(6));
    }

    /// <summary>The leaf has the prepare of that batch still. The logged row has the change, so the prepare is over: the key was deleted after that, and a later opening does not add the change again.</summary>
    [Test]
    public async Task A_prepare_is_over_once_an_older_silo_has_logged_the_row_with_its_change([ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode)
    {
        var it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        await it.PrepareAsync(batch, 4);
        await OpenOnceMoreAsync(it);
        var at = await it.Leaf.Grain.GetClockAsync();
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, await ValueOfAsync(mode, 4)) with { Timestamp = Later(at, 1), Mode = mode, IsBackstop = true, TransactionId = batch, ShardIndex = 0 });
        Log(it.Leaf, 1, BuildDelete(it.Key, treeId: MaterialiserTreeId) with { Timestamp = Later(at, 2), ShardIndex = 0 });
        it.LogCommit(batch);

        for (var opening = 0; opening < 3; opening++)
        {
            await OpenOnceMoreAsync(it);
            Assert.That(await it.ReadAsync(it.Key), Is.Null, $"opening {opening}");
            await StoreSnapshotAsync(it);
        }
    }
}
