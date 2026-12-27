using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>A batch wrote a key, the key was deleted or expired, and compaction has cleaned it up. It stays gone.</summary>
public partial class BPlusLeafGrainTests
{
    private static readonly LatticeMergeMode[] KindsOfABatch = [LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter, LatticeMergeMode.OrSet];

    private static readonly long LongExpired = DateTime.UtcNow.AddMinutes(-1).Ticks;

    /// <summary>Deletes the key, or writes it with a time to live that has passed.</summary>
    private static Task RemoveAsync(DeletedBatchLeaf it, string how) => (how == "expired", it.IsPlain) switch
    {
        (true, true) => it.Leaf.Grain.SetAsync(it.Key, [4], LongExpired),
        (true, false) => it.WriteAsync(it.Key, 4, LongExpired),
        _ => it.DeleteAsync(),
    };

    private static async Task<byte[]> DigestOfRowsAsync(DeletedBatchLeaf it)
    {
        await it.Leaf.Grain.GetProjectionDigestAsync();
        return [.. it.Leaf.Grain.PersistedProjectionHash!];
    }

    [Test]
    public async Task A_cleaned_up_key_of_a_batch_stays_gone_when_its_leaf_reads_the_log_again(
        [ValueSource(nameof(KindsOfABatch))] LatticeMergeMode mode, [Values("deleted", "range deleted", "expired")] string removed,
        [Values("opens from the log", "opens from a snapshot that claims less", "online snapshot")] string how, [Values(0, 1)] int readLast)
    {
        var it = new DeletedBatchLeaf(mode, removed.StartsWith("range"), 1, readLast);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        await it.PrepareAsync(batch, 2);
        await it.CommitAsync(batch);
        await RemoveAsync(it, removed);
        await it.PadAsync();
        await it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
        Assert.That(await it.Leaf.Grain.GetRawEntryAsync(it.Key), Is.Null, "precondition: cleaned up");
        var digest = await DigestOfRowsAsync(it);

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.Null);

        await it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
        Assert.That(await it.Leaf.Grain.GetRawEntryAsync(it.Key), Is.Null, "the next clean-up takes the tombstone");
        Assert.That(await DigestOfRowsAsync(it), Is.EqualTo(digest), "the digest of the rows");
    }

    /// <summary>A plain value from before the delete can never win again, so it does not hold the key back. A change of a counter can still count.</summary>
    [Test]
    public async Task A_deleted_key_is_cleaned_up_once_no_change_of_a_batch_waits_on_it(
        [ValueSource(nameof(KindsOfABatch))] LatticeMergeMode mode, [Values("deleted", "range deleted", "expired")] string removed, [Values] bool commits, [Values] bool reopens)
    {
        var it = new DeletedBatchLeaf(mode, removed.StartsWith("range"), 1, 0);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var batch = Guid.NewGuid();
        await it.PrepareAsync(batch, 2);
        await RemoveAsync(it, removed);
        await it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
        Assert.That(await it.Leaf.Grain.GetRawEntryAsync(it.Key) is null, Is.EqualTo(it.IsPlain), "only a change holds it back");

        await (commits ? it.CommitAsync(batch) : it.AbortAsync(batch));
        var left = await it.ReadAsync(it.Key);
        if (it.IsPlain)
        {
            Assert.That(left, Is.Null, "the delete is newer than the batch's value");
            if (commits)
                await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [it.Key] = [2] });
            Assert.That(await it.ReadAsync(it.Key), Is.Null, "the end again, with the value");
        }

        await it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
        Assert.That(await it.Leaf.Grain.GetRawEntryAsync(it.Key) is null, Is.EqualTo(left is null), "cleaned up if it is still deleted");
        if (!reopens)
            return;

        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, "opens from the log", it.Key), Is.EqualTo(left));
    }

    /// <summary>The batch never ends. An opening reads its prepare again, and the key is cleaned up once more.</summary>
    [Test]
    public async Task A_batch_that_never_ends_does_not_keep_a_deleted_key([Values] bool prepareSaysItsStamp)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, false, 1, 0);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        if (prepareSaysItsStamp)
            await it.PrepareAsync(Guid.NewGuid(), 2);
        else
            await PrepareAsync(it.Leaf.Grain, Guid.NewGuid(), [2], it.Key);
        await it.DeleteAsync();
        for (var opening = 0; opening < 3; opening++)
        {
            await it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
            Assert.That(await it.Leaf.Grain.GetRawEntryAsync(it.Key), Is.Null, $"cleaned up after {opening} openings");
            await it.PadAsync();
            Assert.That(await ReadAfterAsync(it, "opens from the log", it.Key), Is.Null);
        }
    }

    /// <summary>The row came from another shard while the batch was open, so its tombstone is marked as copied too.</summary>
    [Test]
    public async Task A_copied_row_that_was_cleaned_up_does_not_let_a_batchs_older_value_back(
        [Values("opens from the log", "opens from a snapshot that claims less", "online snapshot")] string how, [Values(0, 1)] int readLast)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, false, 1, readLast);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        await it.PrepareAsync(batch, 2);
        var copy = LwwValue<byte[]>.CreateWithExpiry([4], HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), LongExpired);
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = copy }, isCrossShardMigration: true);
        await it.CommitAsync(batch);
        Assert.That((await it.Leaf.Grain.GetRawEntryAsync(it.Key))?.Timestamp, Is.EqualTo(copy.Timestamp), "precondition: the copy is in the row");
        await it.PadAsync();
        await it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
        Assert.That(await it.Leaf.Grain.GetRawEntryAsync(it.Key), Is.Null, "precondition: cleaned up");

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.Null);
    }

    /// <summary>The log also holds what shard 1 did to the key before it came here: a batch, a write that expired, and its clean-up.</summary>
    [Test]
    public async Task Another_shards_clean_up_counts_for_that_shards_batches_only(
        [Values("nothing more", "written and range deleted there", "a batch here")] string then,
        [Values("opens from the log", "opens from a snapshot that claims less", "online snapshot")] string how, [Values(0, 1)] int readLast)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, range: true, 0, readLast);
        await it.OpenAsync();
        if (then == "a batch here" && how != "opens from the log")
            Assert.Ignore("the batch's value is in the rows then, and loses to the newer row like any other");
        var (there, here) = (Guid.NewGuid(), Guid.NewGuid());
        var stamp = await it.Leaf.Grain.GetClockAsync();
        HybridLogicalClock Next() => stamp = HybridLogicalClock.Tick(stamp);
        if (then == "a batch here")
        {
            await it.PrepareAsync(here, 7);
            await it.CommitAsync(here);
        }
        else
        {
            Log(it.Leaf, 1, BuildPreparedSet(there, it.Key, [3]) with { Timestamp = Next(), ShardIndex = 1, PrepareStampOriginal = true });
            Log(it.Leaf, 0, BuildTerminal(there, committed: true) with { ShardIndex = 1 });
        }

        Log(it.Leaf, 1, BuildCommittedSet(it.Key, [4]) with { Timestamp = Next(), ShardIndex = 1, ExpiresAtTicks = LongExpired });
        Log(it.Leaf, 1, BuildDelete(it.Key, treeId: MaterialiserTreeId) with { Timestamp = stamp, ShardIndex = 1, Kind = MutationKind.Tombstone });
        if (then.StartsWith("written"))
        {
            Log(it.Leaf, 1, BuildCommittedSet(it.Key, [5]) with { Timestamp = Next(), ShardIndex = 1 });
            await LogDeleteOfAnotherShardAsync(it, 0, scoped: true);
        }

        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(then == "a batch here" ? 7 : (int?)null));
    }

    /// <summary>The batch has its stamp and is not known to have come when the key is deleted and compaction runs.</summary>
    [Test]
    public Task A_deleted_key_is_not_cleaned_up_while_a_batch_logs_a_change_of_it([Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(mode, false, 1, 0);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var batch = Guid.NewGuid();
        var held = it.Leaf.Writer!.HoldReplies = new TaskCompletionSource();
        var prepare = it.PrepareAsync(batch, 2);
        it.Leaf.Writer!.HoldReplies = null;
        await it.DeleteAsync();
        await it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
        Assert.That(await it.Leaf.Grain.GetRawEntryAsync(it.Key), Is.Not.Null, "left to a later pass");
        held.SetResult();
        await prepare;
        await it.CommitAsync(batch);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(2), "the open leaf");
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, "opens from the log", it.Key), Is.EqualTo(2));
    });

    /// <summary>
    /// A batch from another region is open on the key, and the newer delete was copied from another shard. The commit keeps
    /// the batch's own stamp, so the delete wins, whether it has been cleaned up by then or not.
    /// </summary>
    [Test]
    public async Task A_batch_of_another_region_loses_to_a_newer_delete_that_a_copy_brought(
        [Values] bool isCopy, [Values] bool isCleanedUp, [Values] bool opensAgain, [Values] bool readsBeforeTheEnd)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.LwwRegister, false, 1, 0);
        await it.OpenAsync();
        if (!isCopy)
            await it.WriteAsync(it.Key, 8);
        var batch = Guid.NewGuid();
        var at = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        await PrepareReplicatedAsync(it, batch, at, passedOn: false);
        if (isCopy)
            await CopyFromOldShardAsync(it, HybridLogicalClock.Tick(at), null);
        else
            await it.DeleteAsync();
        Assert.That(await it.Leaf.Grain.GetRawEntryAsync(it.Key), Is.Not.Null, "precondition: the delete is here");
        if (isCleanedUp)
        {
            await it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
            Assert.That(await it.Leaf.Grain.GetRawEntryAsync(it.Key), Is.Null, "precondition: cleaned up");
        }

        if (opensAgain)
        {
            await it.PadAsync();
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }

        if (readsBeforeTheEnd)
        {
            it.Leaf.Registry.GetStatusAsync(batch).Returns(TxStatus.Committed);
            Assert.That(await it.ReadAsync(it.Key), Is.Null, "confirmed, and its end is on its way");
        }

        await it.CommitAsync(batch);
        Assert.That(await it.ReadAsync(it.Key), Is.Null);
    }
}
