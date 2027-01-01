using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A backup folds the log that all shards share. On its way to this shard (0) a key has records of its former owner (1), and what the ends of batches bring here before the page. No leaf ever held
/// them together, and the backup must come to what the leaf shows (issue #7131).
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A batch's delete has removed the older batch's change, which is passed on as a delete then, and 32 was added since. With the change from the former owner's record beside it, the end deleted the 32 in the backup.
    /// </summary>
    [Test]
    public void A_backup_does_not_lose_what_was_written_after_a_removed_change_was_passed_on() => BackupIs(32, story =>
    {
        story.Change(1, story.First, 2, at: 1);
        story.Log(1, BuildPreparedDelete(story.Second, story.Key) with { PrepareStampOriginal = true }, at: 2);
        story.Log(1, BuildCommittedSet(story.Key, Amounts(32)) with { Value = null, Delta = GCounterDeltaBytes("r32", 32), Mode = LatticeMergeMode.GCounter, BuildsOnDelete = story.At(2) }, at: 3);
        story.Log(0, BuildPreparedDelete(story.First, story.Key) with { IsMigrated = true }, at: 1);
        story.Page(Amounts(32), LatticeMergeMode.GCounter, at: 3, standsOn: 2, open: [story.First]);
    });

    /// <summary>The end brings the change here, then a later batch's value replaces it, and the former owner logs the change once more.</summary>
    [Test]
    public void A_backup_does_not_add_a_change_that_a_former_owner_tells_once_more() => BackupIs(4, story =>
    {
        story.Change(1, story.First, 2, at: 1);
        story.Log(1, BuildPreparedSet(story.Second, story.Key, Amounts(4)) with { PrepareStampOriginal = true }, at: 2);
        story.Told(0, story.First, Amounts(2), LatticeMergeMode.GCounter, at: 1);
        story.Told(0, story.Second, Amounts(4), null, at: 2);
        story.Told(1, story.First, Amounts(2), LatticeMergeMode.GCounter, at: 1);
        story.Page(Amounts(4), LatticeMergeMode.LwwRegister, at: 2, standsOn: 2);
    });

    /// <summary>The former owner logs the later batch's value, and the end brings the older change here. The page has the value alone.</summary>
    [Test]
    public void A_backup_takes_the_page_for_a_row_that_two_shards_have_logged() => BackupIs(4, story =>
    {
        story.Change(1, story.First, 2, at: 1);
        story.Log(1, BuildPreparedSet(story.Second, story.Key, Amounts(4)) with { PrepareStampOriginal = true }, at: 2);
        story.Told(1, story.Second, Amounts(4), null, at: 2);
        story.Told(0, story.First, Amounts(2), LatticeMergeMode.GCounter, at: 1);
        story.Page(Amounts(4), LatticeMergeMode.LwwRegister, at: 2, standsOn: 2);
    });

    /// <summary>The change is passed on open, the page has replaced it, and the former owner logs it once it ends there.</summary>
    [Test]
    public void A_backup_does_not_add_a_change_whose_prepare_here_was_replaced() => BackupIs(4, story =>
    {
        story.Change(1, story.First, 2, at: 1);
        story.Change(0, story.First, 2, at: 1);
        story.Page(Amounts(4), LatticeMergeMode.LwwRegister, at: 3, standsOn: 3);
        story.Told(1, story.First, Amounts(2), LatticeMergeMode.GCounter, at: 1);
    });

    /// <summary>The page names an open delete apart from the open change that is older. The delete is in the former owner's part of the log only, and its end removes the change here too.</summary>
    [Test]
    public void A_backup_removes_an_older_change_with_a_delete_that_the_page_names() => BackupIs(4, story =>
    {
        story.Change(1, story.First, 2, at: 1);
        story.Log(1, BuildPreparedDelete(story.Second, story.Key) with { PrepareStampOriginal = true }, at: 2);
        story.Change(0, story.First, 2, at: 1);
        story.Page(Amounts(4), LatticeMergeMode.LwwRegister, at: 3, standsOn: null, open: [story.First], stays: [new() { Key = story.Key, Batch = story.Second, ReplacesAt = story.At(2), DeletedAt = story.At(2) }]);
    });

    /// <summary>The former owner's row lies below an open delete, and the page has what was added after that. The delete's end takes only what lay below it.</summary>
    [Test]
    public void A_backup_keeps_the_page_when_the_row_before_it_lay_below_an_open_delete() => BackupIs(2, story =>
    {
        story.Change(1, story.First, 64, at: 1);
        story.Log(1, BuildPreparedDelete(story.Second, story.Key) with { PrepareStampOriginal = true }, at: 2);
        story.Told(1, story.First, Amounts(64), LatticeMergeMode.GCounter, at: 1);
        story.Page(Amounts(2), LatticeMergeMode.GCounter, at: 3, standsOn: 2);
    });

    /// <summary>The page has the change, and not what a delete had removed under it. The former owner logs the change once more after that, with its old row, which still has the 8.</summary>
    [Test]
    public void A_backup_does_not_add_a_change_that_a_page_has_brought_before() => BackupIs(34, story =>
    {
        story.Change(1, story.First, 2, at: 1);
        story.Page(Amounts(32, 2), LatticeMergeMode.GCounter, at: 2, standsOn: null);
        story.Told(1, story.First, Amounts(8, 2), LatticeMergeMode.GCounter, at: 3);
    });

    /// <summary>A plain value written here has replaced the 4. Each former owner logs the open change with the 4 it had, and none of them turns the value into a copied one.</summary>
    [Test]
    public void A_backup_does_not_add_what_two_former_owners_had_below_a_value_written_here() => BackupIs(96, story =>
    {
        story.Change(1, story.First, 64, at: 2);
        story.Page(Amounts(4), LatticeMergeMode.GCounter, at: 1, standsOn: null, open: [story.First]);
        story.Change(0, story.First, 64, at: 2);
        story.Log(0, BuildCommittedSet(story.Key, Amounts(32)) with { DeleteScope = DeleteScope.NoneOpen with { OpenBatches = [story.First], CarriedPreparesUpTo = [-1, story.Leaf.Wal[1].NewestOffset] } }, at: 3);
        story.Told(1, story.First, Amounts(4, 64), LatticeMergeMode.GCounter, at: 2);
        story.Told(2, story.First, Amounts(4, 64), LatticeMergeMode.GCounter, at: 2);
    });

    /// <summary>A former owner logs the older change that the newer row of this shard lacks, and it is added. The next one logs the same change, and it counts once.</summary>
    [Test]
    public void A_backup_adds_an_older_change_under_a_newer_row_once_when_two_former_owners_tell_it() => BackupIs(100, story =>
    {
        story.Change(1, story.First, 64, at: 2);
        story.Page(Amounts(4, 32), LatticeMergeMode.GCounter, at: 3, standsOn: null, open: [story.First]);
        story.Told(1, story.First, Amounts(64), LatticeMergeMode.GCounter, at: 2);
        story.Told(2, story.First, Amounts(64), LatticeMergeMode.GCounter, at: 2);
    });

    /// <summary>
    /// A batch's plain value (4) replaces an older change (2), and what was added since (128, with an expiry) stays. Each shard logs the value and then the sum, just above its own row, so the former owner's sum has the very stamp
    /// of this shard's value. The 2 that it brings into the row is gone all the same, whichever of them is read first: a merge of the two would go by the expiry.
    /// </summary>
    [Test]
    public Task A_batchs_plain_value_replaces_what_another_shard_has_brought_under_its_very_stamp([Values("theirs first", "ours first", "ours between")] string order, [Values] bool expires, [Values] bool isLeaf) => OneTurnAtATimeAsync(async () =>
    {
        var story = new TwoShardLog();
        var expiry = expires ? new DateTime(2399, 1, 1, 0, 0, 0, DateTimeKind.Utc).Ticks : 0;
        HybridLogicalClock Raised(int steps) => story.At(3) with { Counter = story.At(3).Counter + steps };
        void Left(int shard, int steps, byte[] value, bool isSum) => Log(story.Leaf, 1, BuildCommittedSet(story.Key, value) with
        {
            Timestamp = Raised(steps), ShardIndex = shard, TransactionId = story.Second, KnowsDeletes = true, JoinedAs = isSum ? LatticeMergeMode.GCounter : null, BuildsOnDelete = isSum ? Raised(steps - 1) : null, ExpiresAtTicks = isSum ? expiry : 0,
        });
        story.Change(1, story.First, 2, at: 1);
        story.Log(1, BuildPreparedSet(story.Second, story.Key, Amounts(4)) with { PrepareStampOriginal = true }, at: 2);
        story.Log(0, BuildCommittedSet(story.Key, Amounts(2, 128)) with
        {
            IsMerge = true, IsMigrated = true, JoinedAs = LatticeMergeMode.GCounter, KnowsDeletes = true, ExpiresAtTicks = expiry,
            DeleteScope = DeleteScope.NoneOpen with { OpenBatches = [], CarriedPreparesUpTo = [-1, story.Leaf.Wal[1].NewestOffset], WhatStays = [new() { Key = story.Key, Batch = story.Second, ReplacesAt = story.At(2), OnRow = story.At(3), Added = new() { Value = Amounts(128), ExpiresAtTicks = expiry }, AddedAs = LatticeMergeMode.GCounter, HoldsOlder = true }] },
        }, at: 3);
        story.Told(0, story.First, Amounts(2, 128), LatticeMergeMode.GCounter, at: 3);
        (int Shard, int Steps, bool IsSum)[] theirs = [(1, 1, false), (1, 2, true)], ours = [(0, 2, false), (0, 3, true)];
        foreach (var (shard, steps, isSum) in order switch { "theirs first" => [.. theirs, .. ours], "ours first" => [.. ours, .. theirs], _ => new[] { ours[0], theirs[0], theirs[1], ours[1] } })
            Left(shard, steps, !isSum ? Amounts(4) : shard == 1 ? Amounts(2, 4, 128) : Amounts(4, 128), isSum);
        story.EndBoth();

        LwwValue<byte[]> row;
        if (isLeaf)
        {
            story.Leaf.Registry.GetStatusAsync(Arg.Any<Guid>()).Returns(TxStatus.Committed);
            story.Leaf.EditRow(static row => row.ShardIndex = 0);
            story.Leaf.Map = RoutedToShard(story.Key, 0);
            await story.Leaf.ActivateAsync();
            row = story.Leaf.Grain.EntriesForTest[story.Key];
            if (story.Leaf.Grain.PersistedProjectionHash is { } digest)
                Assert.That(digest, Is.EqualTo(story.Leaf.Grain.ComputeFullProjectionHashFromState()), "the leaf's digest");
        }
        else
        {
            row = FoldedRow(story.Leaf.Wal, story.Key)!.Value;
        }

        Assert.That((((GCounter)CrdtShape.ForGCounter().DeserializeState(row.Value!)).Value, row.ExpiresAtTicks), Is.EqualTo((132L, expiry)));
    });

    /// <summary>
    /// A batch's delete leaves the 32 that was added after its prepare. The end reaches the former owner and this shard, and the former owner's rows are one step above the ones here, since it had raised its row once more before. So the
    /// row here has the very stamp of the former owner's delete, and stands on less. It is this shard's last word all the same.
    /// </summary>
    [Test]
    public async Task What_a_batchs_delete_has_left_here_stays_when_the_former_owner_is_a_step_ahead([Values] bool isBackup, [Values] bool leavesRow)
    {
        var story = new TwoShardLog();
        story.Change(1, story.First, 2, at: 1);
        story.Log(1, BuildPreparedDelete(story.Second, story.Key) with { PrepareStampOriginal = true }, at: 2);
        story.Log(1, BuildCommittedSet(story.Key, Amounts(32)) with { Value = null, Delta = GCounterDeltaBytes("r32", 32), Mode = LatticeMergeMode.GCounter }, at: 3);
        story.Told(1, story.First, Amounts(32, 2), LatticeMergeMode.GCounter, at: 3);
        story.Page(Amounts(32, 2), LatticeMergeMode.GCounter, at: 3, standsOn: null);
        story.LeftByDelete(1, leavesRow: true, at: 3, step: 2);
        story.LeftByDelete(0, leavesRow, at: 3, step: 1);
        story.EndBoth();

        var shown = isBackup ? FoldOf(story.Leaf.Wal, story.Key, clusterId: null) : await story.OpenAsync();

        Assert.That(shown is null ? (long?)null : ((GCounter)CrdtShape.ForGCounter().DeserializeState(shown)).Value, Is.EqualTo(leavesRow ? 32 : (long?)null));
    }

    /// <summary>
    /// The key had expired here when a batch changed it (2), and the slot had gone. The other shard added 32. The end of the batch takes the expired row out here and leaves the 2, and the page that brings the slot back holds both. The
    /// expiry is of what is gone, and comes back with neither.
    /// </summary>
    [Test]
    public async Task An_expired_row_that_a_batchs_end_took_out_here_does_not_hide_what_comes_back_with_the_slot([Values] bool isBackup)
    {
        var story = new TwoShardLog();
        story.Log(0, BuildCommittedSet(story.Key, Amounts(4)) with { ExpiresAtTicks = PassedExpiry }, at: 1);
        story.Log(0, BuildPreparedSet(story.Second, story.Key, Amounts(2)) with { PrepareStampOriginal = true, Delta = GCounterDeltaBytes("r2", 2), Mode = LatticeMergeMode.GCounter, BuildsOnDelete = story.At(1) }, at: 2);
        // An older batch (8) ends on the expired row first. That lifts the row by a step.
        var expired = story.At(1) with { Counter = 1 };
        var left = BuildCommittedSet(story.Key, Amounts(4, 8)) with { ShardIndex = 0, Category = MutationCategory.Maintenance, JoinedAs = LatticeMergeMode.GCounter, KnowsDeletes = true };
        Log(story.Leaf, 1, left with { Timestamp = expired, TransactionId = story.First, BuildsOnDelete = story.At(1), ExpiresAtTicks = PassedExpiry });
        story.Log(1, BuildCommittedSet(story.Key, Amounts(32)) with { Value = null, Delta = GCounterDeltaBytes("r32", 32), Mode = LatticeMergeMode.GCounter, BuildsOnDelete = story.At(1) }, at: 3);
        Log(story.Leaf, 1, BuildDelete(story.Key, treeId: MaterialiserTreeId) with { Timestamp = expired, ShardIndex = 0, TransactionId = story.Second, DeleteScope = DeleteScope.NoneOpen with { OpenBatches = [story.Second] } });
        Log(story.Leaf, 1, left with { Value = Amounts(2), Timestamp = story.At(2) with { Counter = 1 }, TransactionId = story.Second, BuildsOnDelete = expired });
        Log(story.Leaf, 1, left with { Value = Amounts(32, 2), Timestamp = story.At(3), TransactionId = default, Category = default, IsMerge = true, IsMigrated = true, BuildsOnDelete = expired, DeleteScope = DeleteScope.NoneOpen with { OpenBatches = [] } });
        story.EndBoth();

        var shown = !isBackup ? await story.OpenAsync() : FoldedRow(story.Leaf.Wal, story.Key) is { IsTombstone: false } row && !row.IsExpired(DateTime.UtcNow.Ticks) ? row.Value : null;

        Assert.That(shown is null ? (long?)null : ((GCounter)CrdtShape.ForGCounter().DeserializeState(shown)).Value, Is.EqualTo(34));
    }

    /// <summary>
    /// A write (32) was passed on by a move before the open batch's prepare was. The row does not say that the batch is open, and this shard logs the prepare behind it. So its change (2) is not in the row, and the end adds it.
    /// </summary>
    [Test]
    public async Task A_change_that_is_passed_on_after_a_silent_copy_of_the_row_counts([Values] bool isBackup, [Values] bool isCopiedOnceMore)
    {
        var story = new TwoShardLog();
        void Silent() => story.Log(0, BuildCommittedSet(story.Key, Amounts(32)) with { IsMerge = true, IsMigrated = true, JoinedAs = LatticeMergeMode.GCounter, KnowsDeletes = true }, at: 3);
        story.Change(1, story.First, 2, at: 1);
        story.Log(1, BuildCommittedSet(story.Key, Amounts(32)) with { Value = null, Delta = GCounterDeltaBytes("r32", 32), Mode = LatticeMergeMode.GCounter }, at: 3);
        Silent();
        story.Change(0, story.First, 2, at: 1);
        if (isCopiedOnceMore)
            Silent();
        story.EndBoth();

        var shown = isBackup ? FoldOf(story.Leaf.Wal, story.Key, clusterId: null) : await story.OpenAsync();

        Assert.That(((GCounter)CrdtShape.ForGCounter().DeserializeState(shown!)).Value, Is.EqualTo(34));
    }

    /// <summary>A batch's plain value (4) came with the slot and has replaced an older batch's change (2). That one is decided and has not ended, so the backup brings it in itself: not over the value, though that is a copied row.</summary>
    [Test]
    public void A_backup_does_not_put_a_replaced_change_over_a_copied_value()
    {
        var story = new TwoShardLog();
        story.Change(1, story.First, 2, at: 1);
        story.Change(0, story.First, 2, at: 1);
        foreach (var shard in new[] { 1, 0 })
            story.Log(shard, BuildPreparedSet(story.Second, story.Key, Amounts(4)) with { PrepareStampOriginal = true, IsMigrated = shard == 0 }, at: 2);
        story.Page(Amounts(4), LatticeMergeMode.LwwRegister, at: 2, standsOn: 2, open: [story.Second]);
        var folder = new SnapshotProjectionFolder(MaterialiserTreeId, new()) { Shard = 0 };
        foreach (var entry in story.Leaf.Wal[1].Entries)
            folder.Apply(entry.Mutation, partition: 1, entry.Offset);
        folder.Apply(BuildTerminal(story.Second, committed: true) with { ShardIndex = 0 });

        folder.ResolvePendingAgainst(new Dictionary<Guid, TxStatus> { [story.First] = TxStatus.Committed }, alreadyTerminal: null);

        Assert.That(((GCounter)CrdtShape.ForGCounter().DeserializeState(folder.Entries[story.Key].Value!)).Value, Is.EqualTo(4));
    }

    /// <summary>
    /// A batch's change (2) was open when the slot went away and came back, and 32 was added here since. The batch ends on both shards. What its end has left in the other shard's row is older than the row here, and is passed over: it does
    /// not settle the change, which this shard's own end adds. A delete here in between still removes it.
    /// </summary>
    [Test]
    public async Task What_an_end_left_in_another_shards_older_row_does_not_settle_the_change_that_was_prepared_here([Values] bool isBackup, [Values] bool isDeletedHere)
    {
        var story = new TwoShardLog();
        story.Log(0, BuildPreparedSet(story.First, story.Key, Amounts(2)) with { PrepareStampOriginal = true, Delta = GCounterDeltaBytes("r2", 2), Mode = LatticeMergeMode.GCounter, BuildsOnDelete = HybridLogicalClock.Zero }, at: 1);
        if (isDeletedHere)
            story.Log(0, BuildDelete(story.Key, treeId: MaterialiserTreeId) with { DeleteScope = DeleteScope.NoneOpen }, at: 2);
        story.Log(0, BuildCommittedSet(story.Key, Amounts(32)) with { Value = null, Delta = GCounterDeltaBytes("r32", 32), Mode = LatticeMergeMode.GCounter, BuildsOnDelete = isDeletedHere ? story.At(2) : null, KnowsDeletes = true }, at: 3);
        Log(story.Leaf, 1, BuildCommittedSet(story.Key, Amounts(2)) with
        {
            Timestamp = TreeShardConsolidationGrain.JustAbove(story.At(1)), ShardIndex = 1, TransactionId = story.First, IsBackstop = true, KnowsDeletes = true, JoinedAs = LatticeMergeMode.GCounter, Category = MutationCategory.Maintenance,
        });
        story.EndBoth();

        var shown = isBackup ? FoldOf(story.Leaf.Wal, story.Key, clusterId: null) : await story.OpenAsync();

        Assert.That(((GCounter)CrdtShape.ForGCounter().DeserializeState(shown!)).Value, Is.EqualTo(isDeletedHere ? 32 : 34));
    }

    /// <summary>
    /// Two batches came here open with a move: one deletes the key, the next writes a plain value. The second one ends, and the leaf logs its value with the stamp of its prepare. The first one is decided, and its end has not been
    /// logged. Its delete is older than the value, which is this shard's own row and no copy any more.
    /// </summary>
    [Test]
    public async Task A_batchs_value_stays_over_an_older_delete_whose_end_is_not_in_the_log([Values] bool isBackup, [Values(null, LatticeMergeMode.LwwRegister)] LatticeMergeMode? declared)
    {
        var story = new TwoShardLog();
        foreach (var shard in new[] { 1, 0 })
        {
            story.Log(shard, BuildPreparedDelete(story.First, story.Key) with { PrepareStampOriginal = true, IsMigrated = shard == 0 }, at: 1);
            story.Log(shard, BuildPreparedSet(story.Second, story.Key, Amounts(4)) with { PrepareStampOriginal = true, IsMigrated = shard == 0, ValueOrder = BatchValueOrder.ByPrepares }, at: 2);
        }

        story.Log(0, BuildCommittedSet(story.Key, Amounts(4)) with { TransactionId = story.Second, IsBackstop = true, BuildsOnDelete = story.At(2), DeleteScope = DeleteScope.NoneOpen with { OpenBatches = [] } }, at: 2);
        foreach (var shard in new[] { 1, 0 })
            Log(story.Leaf, 0, BuildTerminal(story.Second, committed: true) with { ShardIndex = shard });
        story.Leaf.MergeMode = declared;

        var shown = !isBackup ? await story.OpenAsync() : FoldedRow(story.Leaf.Wal, story.Key, declared: declared, committed: story.First) is { IsTombstone: false } row ? row.Value : null;

        Assert.That(shown, Is.EqualTo(Amounts(4)));
    }

    /// <summary>A batch's change (2) is deleted before the batch has ended everywhere. A leaf that opens then hands the batch on once more, and the log has its prepare behind the delete too. The change stays deleted.</summary>
    [Test]
    public void A_backup_does_not_bring_a_deleted_change_back_when_its_prepare_is_logged_once_more([Values(0, 1)] int loggedAgainBy)
    {
        var story = new TwoShardLog();
        story.Change(0, story.First, 2, at: 1);
        story.Change(1, story.First, 2, at: 1);
        story.Log(0, BuildDelete(story.Key, treeId: MaterialiserTreeId) with { DeleteScope = DeleteScope.NoneOpen with { CarriedPreparesUpTo = [-1, story.Leaf.Wal[1].NewestOffset] } }, at: 2);
        story.Log(loggedAgainBy, BuildPreparedSet(story.First, story.Key, Amounts(2)) with { PrepareStampOriginal = true, IsMigrated = true, Delta = GCounterDeltaBytes("r2", 2), Mode = LatticeMergeMode.GCounter }, at: 1);
        story.EndBoth();

        Assert.That(FoldOf(story.Leaf.Wal, story.Key, clusterId: null), Is.Null);
    }

    private static byte[] Amounts(params int[] amounts) => GCounterState([.. amounts.Select(static amount => ($"r{amount}", amount))]);

    private static void BackupIs(int expected, Action<TwoShardLog> tell)
    {
        var story = new TwoShardLog();
        tell(story);
        story.EndBoth();
        var folded = FoldOf(story.Leaf.Wal, story.Key, clusterId: null);
        Assert.That(folded is { } value ? CrdtShape.ForGCounter().DeserializeState(value) is GCounter counter ? counter.Value : -1 : (long?)null, Is.EqualTo((long?)expected));
    }

    private sealed class TwoShardLog
    {
        private static readonly HybridLogicalClock Start = new() { WallClockTicks = DateTime.UtcNow.AddMinutes(-1).Ticks };

        internal DeferredWorkLeaf Leaf { get; } = new() { WritesLog = true };

        internal string Key { get; } = DeferredWorkKey(1, 20);

        internal Guid First { get; } = Guid.NewGuid();

        internal Guid Second { get; } = Guid.NewGuid();

        internal HybridLogicalClock At(int seconds) => Later(Start, seconds);

        internal void Log(int shard, LatticeMutation record, int at) => BPlusLeafGrainTests.Log(Leaf, 1, record with { Timestamp = At(at), ShardIndex = shard });

        internal void Change(int shard, Guid batch, int amount, int at) => Log(shard, BuildPreparedSet(batch, Key, Amounts(amount)) with
        {
            PrepareStampOriginal = true, IsMigrated = shard == 0, Delta = GCounterDeltaBytes($"r{amount}", amount), Mode = LatticeMergeMode.GCounter, BuildsOnDelete = HybridLogicalClock.Zero,
        }, at);

        /// <summary>What the end of a batch brings to a shard.</summary>
        internal void Told(int shard, Guid batch, byte[] value, LatticeMergeMode? kind, int at)
        {
            var stamp = kind is null ? At(at) : TreeShardConsolidationGrain.JustAbove(At(at));
            BPlusLeafGrainTests.Log(Leaf, 1, BuildCommittedSet(Key, value) with { Timestamp = stamp, ShardIndex = shard, TransactionId = batch, IsBackstop = true, IsMigrated = true, JoinedAs = kind });
        }

        internal void Page(byte[] value, LatticeMergeMode kind, int at, int? standsOn, Guid[]? open = null, BatchOpenElsewhere[]? stays = null) => Log(0, BuildCommittedSet(Key, value) with
        {
            IsMerge = true, IsMigrated = true, JoinedAs = kind, KnowsDeletes = true, BuildsOnDelete = standsOn is { } on ? At(on) : null,
            DeleteScope = DeleteScope.NoneOpen with { OpenBatches = open ?? [], WhatStays = stays, CarriedPreparesUpTo = [-1, Leaf.Wal[1].NewestOffset] },
        }, at);

        /// <summary>What the end of the second batch, a delete, logs of the row: what it took out, and the 32 if that is left.</summary>
        internal void LeftByDelete(int shard, bool leavesRow, int at, int step)
        {
            var deleted = At(at) with { Counter = step };
            BPlusLeafGrainTests.Log(Leaf, 1, BuildDelete(Key, treeId: MaterialiserTreeId) with { Timestamp = deleted, ShardIndex = shard, TransactionId = Second, DeleteScope = DeleteScope.NoneOpen });
            if (leavesRow)
            {
                BPlusLeafGrainTests.Log(Leaf, 1, BuildCommittedSet(Key, Amounts(32)) with
                {
                    Timestamp = deleted with { Counter = step + 1 }, ShardIndex = shard, TransactionId = Second, Category = MutationCategory.Maintenance, JoinedAs = LatticeMergeMode.GCounter, BuildsOnDelete = deleted, KnowsDeletes = true,
                });
            }
        }

        /// <summary>This shard's leaf opens and reads all of it. Both batches are decided.</summary>
        internal async Task<byte[]?> OpenAsync()
        {
            Leaf.Registry.GetStatusAsync(Arg.Any<Guid>()).Returns(TxStatus.Committed);
            Leaf.Registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(TxStatus.Committed);
            Leaf.Map = ShardMap.CreateDefault(1, 1);
            Leaf.EditRow(static row => row.ShardIndex = 0);
            await Leaf.ActivateAsync();
            return await Leaf.Grain.GetAsync(Key);
        }

        internal void EndBoth()
        {
            foreach (var shard in new[] { 1, 0 })
            {
                BPlusLeafGrainTests.Log(Leaf, 0, BuildTerminal(Second, committed: true) with { ShardIndex = shard });
                BPlusLeafGrainTests.Log(Leaf, 0, BuildTerminal(First, committed: true) with { ShardIndex = shard });
            }
        }
    }
}