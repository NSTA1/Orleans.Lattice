using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A slot leaves this shard and comes back. The leaf still has the row it had then, and that row counts for no more than an old copy of the one that comes
/// back: what was deleted or replaced elsewhere is gone from it, also if a batch's change was added to it late. What is written here once the slot is back is
/// this shard's own again, and a late page of the copy takes nothing from it (issues #5130, #7067 and #7131).
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static readonly string[] ClosingsWhileAway = ["stays open", "opens from the log", "opens from a snapshot", "opens from a snapshot, the log is trimmed"];

    private static int[] SlotOf(DeletedBatchLeaf it) => [ShardMap.GetVirtualSlot(it.Key, ConsolidationVirtualShardCount)];

    /// <summary>The same for the maps of <see cref="RoutedToShard"/>, for a leaf that goes by both.</summary>
    private static (int[] Slots, int Count) SlotInMapOf(DeletedBatchLeaf it)
    {
        var count = RoutedToShard(it.Key, 0).VirtualShardCount;
        return ([ShardMap.GetVirtualSlot(it.Key, count)], count);
    }

    private static async Task CloseWhileAwayAsync(DeletedBatchLeaf home, string closing, string how)
    {
        if (closing.EndsWith("trimmed") && how.EndsWith("less"))
            Assert.Ignore("the log is trimmed only as far as the snapshot claims");
        if (closing == "stays open")
            return;
        if (closing.EndsWith("trimmed"))
            await home.Leaf.Grain.DriveStarvedCheckpointAsync();
        if (closing.Contains("snapshot"))
            await StoreSnapshotAsync(home);
        home.Leaf.Crash();
        for (var partition = 0; closing.EndsWith("trimmed") && partition < home.Leaf.Wal.Length; partition++)
        {
            var covered = home.Leaf.Stored!.SnapshotOffsetsByPartition![partition];
            Assert.That(covered, Is.GreaterThanOrEqualTo(home.Leaf.Wal[partition].NewestOffset), "precondition: the snapshot covers the whole log");
            home.Leaf.Wal[partition].TrimThrough(covered);
        }

        await home.Leaf.ActivateAsync();
    }

    /// <summary>As the coordinator of a move does.</summary>
    private static async Task SendPageAsync(DeletedBatchLeaf from, DeletedBatchLeaf to)
    {
        var page = await from.Leaf.Grain.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), SlotOf(from), ConsolidationVirtualShardCount);
        var batch = new CopyBatch(100);
        foreach (var (key, row) in page.Delta.Entries)
            batch.Add(key, row, page.Delta);
        await batch.SendAsync(rows => to.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
    }

    /// <summary>As a fold brings a slot back: the copy twice, the leaf takes the slot, and a last page after that.</summary>
    private static async Task ComeBackAsync(DeletedBatchLeaf away, DeletedBatchLeaf home)
    {
        await SendPageAsync(away, home);
        await SendPageAsync(away, home);
        await home.Leaf.Grain.UnmarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        await SendLastPageAsync(away, home);
    }

    private static async Task SendLastPageAsync(DeletedBatchLeaf away, DeletedBatchLeaf home)
    {
        using var last = LatticeFinaliseDrainContext.BeginScope();
        await SendPageAsync(away, home);
    }

    /// <summary>
    /// The new owner has the plain value (4) that replaced a batch's change (2). The old one has opened since the map changed: it reads none of the key's records any more, but the batch's end, and its last page has the change
    /// again, alone or on an older row (8). The value replaced all of that where it was written. What was added on either side after the value counts (issue #7131).
    /// </summary>
    [Test]
    public async Task The_last_page_of_a_move_does_not_add_to_a_plain_value_what_that_had_replaced(
        [Values] bool hadRow, [Values] bool isAddedHere, [Values("the old change", "a later change", "both")] string sent, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (reopened, from, to) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared: true), CounterLeaf(LatticeMergeMode.GCounter, undeclared: true), CounterLeaf(LatticeMergeMode.GCounter, undeclared: true));
        foreach (var leaf in new[] { reopened, from, to })
            await leaf.OpenAsync();
        if (hadRow)
            await reopened.Leaf.Grain.SetAsync(reopened.Key, GCounterState(("r8", 8)));
        await reopened.WriteAsync(reopened.Key, 2);
        await from.Leaf.Grain.SetAsync(from.Key, GCounterState(("r4", 4)));
        await SendPageAsync(from, to);
        if (isAddedHere)
            await to.WriteAsync(to.Key, 16);

        if (sent != "the old change")
        {
            await from.WriteAsync(from.Key, 32);
            await SendLastPageAsync(from, to);
        }

        if (sent != "a later change")
            await SendLastPageAsync(reopened, to);

        await HoldsAsync(to, 4 + (isAddedHere ? 16 : 0) + (sent != "the old change" ? 32 : 0), how);
    }

    /// <summary>
    /// As above, but the plain value (4) was written while the batch was open, so its change (2) belongs on top. The old owner opens once the map has changed, adds the change to what its snapshot has, and its last page is passed
    /// over for that. The new owner has the change all the same: from its own prepare, or from the batch's end, which brings it, since a page has named the batch as open.
    /// </summary>
    [Test]
    public Task A_change_that_belongs_on_a_plain_value_counts_although_the_last_page_of_a_move_is_passed_over(
        [Values] bool hadRow, [Values] bool hasPrepare, [Values] bool endsFirst, [Values] bool opensBetween, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var (home, away) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared: true), CounterLeaf(LatticeMergeMode.GCounter, undeclared: true));
        await home.OpenAsync();
        await away.OpenAsync();
        if (hadRow)
            await home.Leaf.Grain.SetAsync(home.Key, GCounterState(("r8", 8)));
        var (batch, at) = (Guid.NewGuid(), await NextStampAsync(home));
        await PrepareChangeAsync(home, batch, LatticeMergeMode.GCounter, 2, at, isPassedOn: false);
        if (hasPrepare)
            await PrepareChangeAsync(away, batch, LatticeMergeMode.GCounter, 2, at, isPassedOn: true);
        await home.Leaf.Grain.DriveStarvedCheckpointAsync();
        await StoreSnapshotAsync(home);
        await home.Leaf.Grain.SetAsync(home.Key, GCounterState(("t", 4)));
        var written = (await home.Leaf.Grain.GetRawEntryAsync(home.Key))!.Value.Timestamp;
        await SendPageAsync(home, away);
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        home.LogCommit(batch);
        away.Decide(batch);
        home.Leaf.Crash();
        home.Leaf.Map = RoutedToShard(home.Key, 1);
        await home.Leaf.ActivateAsync();
        var page = await home.Leaf.Grain.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), SlotOf(home), ConsolidationVirtualShardCount);
        if (hadRow)
            Assert.That((home.Decode(page.Delta.Entries[home.Key].Value!), page.Delta.Entries[home.Key].Timestamp < written), Is.EqualTo((10, true)), "precondition: the last page has the change on the old row");

        if (endsFirst)
            await EndAsync();
        if (opensBetween)
        {
            away.Leaf.Crash();
            await away.Leaf.ActivateAsync();
        }

        await SendLastPageAsync(home, away);
        if (!endsFirst)
            await EndAsync();

        await HoldsAsync(away, 6, how);

        async Task EndAsync()
        {
            away.LogCommit(batch);
            using var stamp = LatticeOriginalPrepareStampContext.With(new() { [away.Key] = at });
            using var change = LatticeTerminalChangeContext.With(new() { [away.Key] = (ChangeBy(LatticeMergeMode.GCounter, 2), LatticeMergeMode.GCounter) });
            await away.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [away.Key] = GCounterState(("r2", 2)) });
        }
    });

    /// <summary>A batch's change, prepared here or passed on by the other shard, with the stamp it has there.</summary>
    private static async Task PrepareChangeAsync(DeletedBatchLeaf to, Guid batch, LatticeMergeMode mode, int amount, HybridLogicalClock at, bool isPassedOn)
    {
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        if (!isPassedOn)
            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
        using var stamp = isPassedOn ? LatticeOriginalPrepareStampContext.With(new() { [to.Key] = at }) : LatticeHlcOverrideContext.With(at);
        using var delta = LatticeDeltaContext.With(ChangeBy(mode, amount));
        using var kind = LatticeStagedKindContext.With(to.Key, mode);
        await PrepareAsync(to.Leaf.Grain, batch, "staged"u8.ToArray(), to.Key);
    }

    private static async Task<HybridLogicalClock> NextStampAsync(DeletedBatchLeaf it) => HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());

    /// <summary>
    /// A batch's change (2) was passed on to this shard, and the slot has left again. The leaf opens meanwhile and passes the prepare over. The slot comes back with the key deleted or written anew (4), and nothing open; or it comes back as
    /// it was, and is deleted or written here. A later opening reads the prepare, and it stays over.
    /// </summary>
    [Test]
    public Task A_change_that_an_opening_has_passed_over_stays_deleted_when_the_slot_is_back([Values] bool isWrittenAnew, [Values] bool isChangedHere, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var (home, at) = await NewOwnerAsync();
        var batch = Guid.NewGuid();
        await SweepChangeAsync(home, batch, 2, at);
        await home.PadAsync();
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        home.Leaf.Crash();
        home.Leaf.Map = RoutedToShard(home.Key, 1);
        await home.Leaf.ActivateAsync();
        home.Decide(batch);

        var sent = isChangedHere ? LwwValue<byte[]>.Create(GCounterState(("r2", 2)), Later(at, 1))
            : isWrittenAnew ? LwwValue<byte[]>.Create(GCounterState(("r4", 4)), Later(at, 2)) : LwwValue<byte[]>.Tombstone(Later(at, 2));
        // A move copies its rows more than once.
        for (var i = 0; i < 2; i++)
            await SendAsync(new LwwEntry(home.Key, sent, isChangedHere ? LatticeMergeMode.GCounter : null) { DeletedUpTo = isChangedHere ? default(HybridLogicalClock) : sent.Timestamp, OpenChanges = [] }, home);
        await home.Leaf.Grain.UnmarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        home.Leaf.Map = RoutedToShard(home.Key, 0);
        if (isChangedHere && isWrittenAnew)
            await home.Leaf.Grain.SetAsync(home.Key, GCounterState(("r4", 4)));
        else if (isChangedHere)
            await home.Leaf.Grain.DeleteAsync(home.Key);

        await HoldsAsync(home, isWrittenAnew ? 4 : null, how);
    });

    private static async Task HoldsAsync(DeletedBatchLeaf home, int? expected, string how)
    {
        Assert.That(await home.ReadAsync(home.Key), Is.EqualTo(expected), "the open leaf");
        await home.PadAsync();
        Assert.That(await ReadAfterAsync(home, how, home.Key), Is.EqualTo(expected), how);
    }

    /// <summary>
    /// The slot has gone to another shard. A leaf that opens then passes over the key's records, but it had noted an open batch's change (2) in its own row. That alone is not what the key holds: the last page of the move
    /// would bring it to the new owner, over what replaced it there.
    /// </summary>
    [Test]
    public Task A_former_owner_that_opens_does_not_send_an_open_change_alone([Values] bool isDecided, [Values] bool hasAnotherKey) => OneTurnAtATimeAsync(async () =>
    {
        var home = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await home.OpenAsync();
        var batch = Guid.NewGuid();
        await PrepareChangeAsync(home, batch, LatticeMergeMode.GCounter, 2, await NextStampAsync(home), isPassedOn: false);
        if (hasAnotherKey)
            await home.PrepareAsync(batch, 1, DeferredWorkKey(1, 40));
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        await home.Leaf.Grain.DriveStarvedCheckpointAsync();
        await StoreSnapshotAsync(home);
        Assert.That(home.Leaf.Row.UnresolvedReplayWork?.Any(work => work.Mutation.Key == home.Key), Is.True, "precondition: the leaf's row holds the prepare");
        if (isDecided)
            home.Decide(batch);
        home.Leaf.Crash();
        home.Leaf.Map = RoutedToShard(home.Key, 1);
        await home.Leaf.ActivateAsync();

        var page = await home.Leaf.Grain.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), SlotOf(home), ConsolidationVirtualShardCount);
        Assert.That(page.Delta.Entries.ContainsKey(home.Key), Is.False);
    });

    /// <summary>
    /// The same leaf gets the slot back. A value (4) that replaced the open change where the slot was comes with it, and does not name the batch any more. The log of this shard still has the prepare: the page's record has to say that the batch is over,
    /// or an opening adds the 2 when it reads the end.
    /// </summary>
    [Test]
    public Task A_change_that_an_opening_passed_over_does_not_come_back_with_the_slot([Values] bool isDecided, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var home = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await home.OpenAsync();
        var (batch, at) = (Guid.NewGuid(), await NextStampAsync(home));
        await PrepareChangeAsync(home, batch, LatticeMergeMode.GCounter, 2, at, isPassedOn: false);
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        await home.Leaf.Grain.DriveStarvedCheckpointAsync();
        await StoreSnapshotAsync(home);
        if (isDecided)
            home.Decide(batch);
        home.Leaf.Crash();
        home.Leaf.Map = RoutedToShard(home.Key, 1);
        await home.Leaf.ActivateAsync();

        await SendAsync(new LwwEntry(home.Key, LwwValue<byte[]>.Create(GCounterState(("v", 4)), Later(at, 5)), null) { DeletedUpTo = default(HybridLogicalClock), OpenChanges = [], OpenChangesPreparedAt = [] }, home);
        await home.Leaf.Grain.UnmarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        home.Leaf.Map = RoutedToShard(home.Key, 0);
        await home.CommitAsync(batch);

        await HoldsAsync(home, 4, how);
    });

    /// <summary>
    /// The key was deleted here after the last snapshot, and the slot went away. A leaf that opens then has the row of the snapshot (8) again: it passes the delete over with all else that the log says of the key. What comes back (2) was written on that
    /// delete and names it, but a leaf that has opened there as well says that it may not know all deletes. The one that it names is enough: the older row is gone. A row that is newer than the delete stays, and is joined. So is one
    /// that holds the change (4) of a batch that has ended here and is still open where the copy comes from: the copy lacks that change, and a deleted amount too many is better than a confirmed one lost.
    /// </summary>
    [Test]
    public Task A_row_that_was_deleted_before_its_slot_went_away_does_not_come_back_with_the_slot(
        [Values("older", "newer", "older, with a change that the copy lacks")] string row, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var home = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await home.OpenAsync();
        var (isRowNewer, hasChange, batch) = (row == "newer", row.EndsWith("lacks"), Guid.NewGuid());
        if (isRowNewer)
        {
            await home.WriteAsync(home.Key, 4);
            await home.Leaf.Grain.DeleteAsync(home.Key);
        }

        var deletedAt = isRowNewer ? (await home.Leaf.Grain.GetRawEntryAsync(home.Key))!.Value.Timestamp : default;
        await home.WriteAsync(home.Key, 8);
        if (hasChange)
        {
            await PrepareChangeAsync(home, batch, LatticeMergeMode.GCounter, 4, await NextStampAsync(home), isPassedOn: false);
            await home.CommitAsync(batch);
        }

        await home.Leaf.Grain.DriveStarvedCheckpointAsync();
        await StoreSnapshotAsync(home);
        if (!isRowNewer)
        {
            await home.Leaf.Grain.DeleteAsync(home.Key);
            deletedAt = (await home.Leaf.Grain.GetRawEntryAsync(home.Key))!.Value.Timestamp;
        }

        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        home.Leaf.Crash();
        home.Leaf.Map = RoutedToShard(home.Key, 1);
        await home.Leaf.ActivateAsync();
        Assert.That((await home.Leaf.Grain.GetRawEntryAsync(home.Key))!.Value.IsTombstone, Is.False, "precondition: the opening has passed the delete over");

        var written = LwwValue<byte[]>.Create(GCounterState(("elsewhere", 2)), Later(await home.Leaf.Grain.GetClockAsync(), 5));
        var page = new CopyBatch(1);
        page.Add(home.Key, written, new StateDelta
        {
            Entries = new() { [home.Key] = written }, Version = new VersionVector(), DeletesUnknownUpTo = written.Timestamp, DeletesUnderRows = new() { [home.Key] = deletedAt },
            Kinds = new() { [home.Key] = LatticeMergeMode.GCounter }, OpenChanges = hasChange ? new() { [home.Key] = [batch] } : [],
        });
        await page.SendAsync(rows => home.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        await home.Leaf.Grain.UnmarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        home.Leaf.Map = RoutedToShard(home.Key, 0);

        await HoldsAsync(home, isRowNewer ? 10 : hasChange ? 14 : 2, how);
    });

    /// <summary>
    /// A leaf that a division made beside an open batch's change (2), and that opens from its row alone while the slot is away. The batch is decided where the slot is, and the row that comes back has the change and does not name the batch any more. Nothing more is to come,
    /// so a read does not wait for the batch's end. It still does for a row that names the batch, or that is no newer than the change: that one can have been read before the prepare.
    /// </summary>
    [Test]
    public Task A_row_that_comes_back_with_a_batchs_change_ends_the_name_that_the_leaf_has_from_its_birth(
        [Values("has it", "names it", "is older")] string copy, [Values] bool opensOnceMore, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var home = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await home.OpenAsync();
        await home.WriteAsync(home.Key, 8);
        var (batch, held) = (Guid.NewGuid(), (await home.Leaf.Grain.GetRawEntryAsync(home.Key))!.Value.Timestamp);
        var preparedAt = Later(held, 5);
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        home.Leaf.Crash();
        home.Leaf.EditRow(row => (row.BatchesOpenAtBirth, row.LogEndsAtBirth) = ([new(home.Key, batch, null, ChangedAt: preparedAt)], [.. home.Leaf.Wal.Select(static _ => -1L)]));
        home.Leaf.Map = RoutedToShard(home.Key, 1);
        await home.Leaf.ActivateAsync();
        if (opensOnceMore)
        {
            // From what the leaf has stored meanwhile, which has to say as much as its birth did.
            await home.Leaf.Grain.CaptureSnapshotAsync();
            home.Leaf.Crash();
            await home.Leaf.ActivateAsync();
        }

        home.Decide(batch);
        var isWhole = copy == "has it";
        await SendAsync(new LwwEntry(home.Key, LwwValue<byte[]>.Create(isWhole ? GCounterState(("r8", 8), ("r2", 2)) : GCounterState(("r8", 8), ("later", 1)), Later(copy == "is older" ? held : preparedAt, 2)), LatticeMergeMode.GCounter)
            { DeletedUpTo = default(HybridLogicalClock), OpenChanges = copy == "names it" ? [batch] : [], OpenChangesPreparedAt = copy == "names it" ? [preparedAt] : [] }, home);
        await home.Leaf.Grain.UnmarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        home.Leaf.Map = RoutedToShard(home.Key, 0);

        if (isWhole)
            await HoldsAsync(home, 10, how);
        else
            Assert.ThrowsAsync<StaleShardRoutingException>(() => home.Leaf.Grain.GetAsync(home.Key));
    });

    /// <summary>
    /// This shard gave the slot away with an older batch's change (2) open. The change was removed here when a newer batch that writes 4 ended. The shard in between has not heard of that end yet, and
    /// passes the change on once more when the slot comes back. It is the same prepare, and stays removed.
    /// </summary>
    [Test]
    public Task A_change_that_a_batchs_value_removed_does_not_come_back_with_the_slot([ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var home = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await home.OpenAsync();
        var (older, newer, at) = (Guid.NewGuid(), Guid.NewGuid(), await NextStampAsync(home));
        await PrepareChangeAsync(home, older, LatticeMergeMode.GCounter, 2, at, isPassedOn: false);
        using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
        {
            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
            await PrepareAsync(home.Leaf.Grain, newer, GCounterState(("v", 4)), home.Key);
        }

        await home.CommitAsync(newer);
        await PrepareChangeAsync(home, older, LatticeMergeMode.GCounter, 2, at, isPassedOn: true);
        await home.CommitAsync(older);

        await HoldsAsync(home, 4, how);
    });

    /// <summary>
    /// A leaf that opens after its slot has gone over passes the open batches over, but still has the key's row from its snapshot and sends it with the last page of the move. A plain value was written there after a batch had
    /// prepared its change (4), which is added on top at the batch's end. The page has to say that the row does not have it yet: the new owner took it for one that was over, and the change was lost.
    /// </summary>
    [Test]
    public Task A_former_owner_that_opens_still_says_that_a_batchs_change_is_open([ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var (home, away) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared: true), CounterLeaf(LatticeMergeMode.GCounter, undeclared: true));
        await home.OpenAsync();
        await away.OpenAsync();
        var (batch, at) = (Guid.NewGuid(), await NextStampAsync(home));
        await PrepareChangeAsync(home, batch, LatticeMergeMode.GCounter, 4, at, isPassedOn: false);
        await PrepareChangeAsync(away, batch, LatticeMergeMode.GCounter, 4, at, isPassedOn: true);
        await home.Leaf.Grain.SetAsync(home.Key, GCounterState(("t", 4)));
        await SendPageAsync(home, away);
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        await home.Leaf.Grain.DriveStarvedCheckpointAsync();
        await StoreSnapshotAsync(home);
        home.Leaf.Crash();
        home.Leaf.Map = RoutedToShard(home.Key, 1);
        await home.Leaf.ActivateAsync();
        Assert.That((await home.Leaf.Grain.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), SlotOf(home), ConsolidationVirtualShardCount)).Delta.Entries.ContainsKey(home.Key), Is.True, "precondition: it still sends the row");

        await SendLastPageAsync(home, away);
        await away.CommitAsync(batch);

        await HoldsAsync(away, 8, how);
    });

    /// <summary>
    /// As above, through a coordinator of v10.6.0: it passes on no value or delete that lies under a newer row, and its copy says nothing beside the rows. The row itself names the open batch that has replaced the older
    /// one's change (2), so that change is gone when that batch ends.
    /// </summary>
    [Test]
    public async Task A_copy_through_v10_6_0_says_that_an_open_batch_has_replaced_an_older_change([Values] bool isDelete, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (home, away) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared: true), CounterLeaf(LatticeMergeMode.GCounter, undeclared: true));
        await home.OpenAsync();
        await away.OpenAsync();
        var (older, newer) = (Guid.NewGuid(), Guid.NewGuid());
        await StageChangeAndReplacementAsync(home, away, older, newer, isDelete);
        await home.Leaf.Grain.SetAsync(home.Key, GCounterState(("t", 4)));
        var page = await home.Leaf.Grain.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), SlotOf(home), ConsolidationVirtualShardCount);

        await away.Leaf.Grain.MergeManyAsync(page.Delta.Entries.ToDictionary(), isCrossShardMigration: true);
        await away.CommitAsync(newer);
        await away.CommitAsync(older);

        await HoldsAsync(away, 4, how);
    }

    /// <summary>The names cost bytes in every copy of a row, so only a row says them that has two batches open on it, the newer of which replaces what the older one does. They go when the batches have ended.</summary>
    [TestCase("change, replacement", true)]
    [TestCase("change", false)]
    [TestCase("replacement", false)]
    [TestCase("replacement, change", false)]
    [TestCase("change, replacement, both end", false)]
    public async Task A_row_names_an_open_replacement_only_beside_an_older_open_change(string open, bool names)
    {
        foreach (var isDelete in new[] { false, true })
        {
            var home = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
            await home.OpenAsync();
            await home.WriteAsync(home.Key, 8);
            var batches = new List<Guid>();
            foreach (var step in open.Split(", "))
            {
                if (step == "both end")
                {
                    foreach (var batch in batches)
                        await home.CommitAsync(batch);
                    break;
                }

                batches.Add(Guid.NewGuid());
                await StageChangeAndReplacementAsync(home, null, step == "change" ? batches[^1] : null, step == "change" ? null : batches[^1], isDelete);
            }

            var row = (await home.Leaf.Grain.GetRawEntryAsync(home.Key))!.Value;
            var said = RowNotes.TryRead(row.ToLwwValue() with { VectorClock = row.VectorClock }, out var read) ? read.Replacements ?? [] : [];
            Assert.That(said.Select(static one => (one.Batch, one.Deletes)), Is.EqualTo(names ? [(batches[^1], isDelete)] : Array.Empty<(Guid, bool)>()), $"deletes: {isDelete}");
            Assert.That(row.VectorClock?.Entries.Keys.Count(static name => name.Contains("/value/") || name.Contains("/delete/")) ?? 0, Is.EqualTo(names ? 1 : 0), "the clock");
        }
    }

    /// <summary>An older batch's change (2) on both leaves, and a newer batch that writes 4 or deletes the key, on the first only.</summary>
    private static async Task StageChangeAndReplacementAsync(DeletedBatchLeaf home, DeletedBatchLeaf? away, Guid? older, Guid? newer, bool isDelete)
    {
        if (older is { } change)
        {
            var at = await NextStampAsync(home);
            await PrepareChangeAsync(home, change, LatticeMergeMode.GCounter, 2, at, isPassedOn: false);
            if (away is not null)
                await PrepareChangeAsync(away, change, LatticeMergeMode.GCounter, 2, at, isPassedOn: true);
        }

        if (newer is not { } replacement)
            return;
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
        if (isDelete)
            await StageDeleteAsync(home, replacement);
        else
            await PrepareAsync(home.Leaf.Grain, replacement, GCounterState(("v", 4)), home.Key);
    }

    /// <summary>
    /// A coordinator of v10.6.0 brings the slot back and does not note that in the map. The leaf opens before the map changes, and stores a snapshot. It has to have the rows it was sent then: its next opening reads on from
    /// there. In a cluster without an older silo the coordinator would have noted it, and the leaf passes over the records of a slot it has given away, as ever.
    /// </summary>
    [Test]
    public Task A_leaf_that_opens_beside_an_older_silo_keeps_the_rows_that_come_back([Values] bool besideOlderSilo, [Values] bool isDeletedFirst) => OneTurnAtATimeAsync(async () =>
    {
        var (home, away) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared: true), CounterLeaf(LatticeMergeMode.GCounter, undeclared: true));
        home.Leaf.BesideOlderSilo = besideOlderSilo;
        await home.OpenAsync();
        await away.OpenAsync();
        await home.WriteAsync(home.Key, 8);
        await SendPageAsync(home, away);
        var (slots, count) = SlotInMapOf(home);
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(slots, count);
        await StoreAndMoveOnAsync();
        if (isDeletedFirst)
            await away.Leaf.Grain.DeleteAsync(away.Key);
        await away.WriteAsync(away.Key, 32);
        var page = await away.Leaf.Grain.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), SlotOf(away), ConsolidationVirtualShardCount);
        await home.Leaf.Grain.MergeManyAsync(page.Delta.Entries.ToDictionary(), isCrossShardMigration: true);

        home.Leaf.Crash();
        home.Leaf.Map = RoutedToShard(home.Key, 1);
        await home.Leaf.ActivateAsync();
        await StoreAndMoveOnAsync();
        await home.Leaf.Grain.UnmarkSlotsMovedAwayAsync(slots, count);
        home.Leaf.Crash();
        home.Leaf.Map = RoutedToShard(home.Key, 0);
        await home.Leaf.ActivateAsync();

        Assert.That(await home.ReadAsync(home.Key), Is.EqualTo(besideOlderSilo ? isDeletedFirst ? 32 : 40 : 8));

        async Task StoreAndMoveOnAsync()
        {
            await StoreSnapshotAsync(home);
            await home.Leaf.Grain.DriveStarvedCheckpointAsync();
        }
    });

    /// <summary>
    /// A fold is bringing the slot back and has given this shard an open batch's change (2). The leaf opens before the map changes, and stores how far it has read. It has to know the change then: a caller replaces or deletes the value that came
    /// with the slot before the batch is decided, and that took the change for one of a batch that was over. The note that the fold leaves on the map when it starts says that the slot is coming. Beside an older silo the leaf takes the
    /// slots it has given away for ones that are coming, and the noted ones as well.
    /// </summary>
    [Test]
    public Task A_change_that_a_fold_has_brought_counts_although_the_leaf_opened_before_the_slot_was_here(
        [Values] bool isDelete, [Values("had the slot", "never had it", "gave another one away, beside an older silo")] string before, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var (home, away) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared: true), CounterLeaf(LatticeMergeMode.GCounter, undeclared: true));
        var hadSlot = before == "had the slot";
        home.Leaf.BesideOlderSilo = before.EndsWith("silo");
        await home.OpenAsync();
        await away.OpenAsync();
        await away.WriteAsync(away.Key, 8);
        var (slots, count) = SlotInMapOf(home);
        if (hadSlot)
            await home.Leaf.Grain.MarkSlotsMovedAwayAsync(slots, count);
        else if (home.Leaf.BesideOlderSilo)
            await home.Leaf.Grain.MarkSlotsMovedAwayAsync([(slots[0] + 1) % count], count);
        var (batch, at) = (Guid.NewGuid(), await NextStampAsync(away));
        await PrepareChangeAsync(away, batch, LatticeMergeMode.GCounter, 2, at, isPassedOn: false);
        await PrepareChangeAsync(home, batch, LatticeMergeMode.GCounter, 2, at, isPassedOn: true);
        home.Leaf.Crash();
        var folding = RoutedToShard(home.Key, 1);
        folding.FoldNotes = [new ShardFoldNote(DonorShardIndex: 1, SurvivorShardIndex: 0, BeforeLastCopy: true)];
        home.Leaf.Map = folding;
        await home.Leaf.ActivateAsync();
        await StoreSnapshotAsync(home);
        await home.Leaf.Grain.DriveStarvedCheckpointAsync();

        await SendPageAsync(away, home);
        if (hadSlot)
            await home.Leaf.Grain.UnmarkSlotsMovedAwayAsync(slots, count);
        home.Leaf.Crash();
        home.Leaf.Map = RoutedToShard(home.Key, 0);
        await home.Leaf.ActivateAsync();
        if (isDelete)
            await home.Leaf.Grain.DeleteAsync(home.Key);
        else
            await home.Leaf.Grain.SetAsync(home.Key, GCounterState(("t", 4)));
        await home.CommitAsync(batch);

        await HoldsAsync(home, isDelete ? 2 : 6, how);
    });

    /// <summary>
    /// The leaf also held a newer batch's value or delete, which replaces the older one's change when it ends. The page says both after the opening, just as before: of the change alone the new owner would add it for good.
    /// </summary>
    [Test]
    public Task A_former_owner_that_opens_says_of_its_row_what_it_said_before([Values] bool isDelete) => OneTurnAtATimeAsync(async () =>
    {
        var home = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await home.OpenAsync();
        var (older, newer) = (Guid.NewGuid(), Guid.NewGuid());
        await StageChangeAndReplacementAsync(home, null, older, newer, isDelete);
        await home.Leaf.Grain.SetAsync(home.Key, GCounterState(("t", 4)));
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        await home.Leaf.Grain.DriveStarvedCheckpointAsync();
        await StoreSnapshotAsync(home);
        var before = await SaidAsync();
        home.Leaf.Crash();
        home.Leaf.Map = RoutedToShard(home.Key, 1);
        await home.Leaf.ActivateAsync();

        Assert.That(before, Is.EqualTo(($"{older}", $"{newer}")), "precondition");
        Assert.That(await SaidAsync(), Is.EqualTo(before));

        async Task<(string, string)> SaidAsync()
        {
            var page = (await home.Leaf.Grain.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), SlotOf(home), ConsolidationVirtualShardCount)).Delta;
            return (string.Join(' ', page.OpenChanges?.GetValueOrDefault(home.Key) ?? []), string.Join(' ', page.OpenReplacements?.GetValueOrDefault(home.Key)?.Select(static one => one.Batch) ?? []));
        }
    });

    /// <summary>
    /// The same leaf has the prepare from two other shards' records too, in the log that all share: from the one that had the key first, and from the one that has it next. Its stored row keeps its own beside those,
    /// so what was open here is open after an opening, and its end counts. The row does not have the change yet.
    /// </summary>
    [Test]
    public Task A_change_that_a_former_owner_keeps_is_its_own([Values] bool undeclared) => OneTurnAtATimeAsync(async () =>
    {
        var (home, away) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared), CounterLeaf(LatticeMergeMode.GCounter, undeclared));
        await home.OpenAsync();
        await away.OpenAsync();
        var (batch, at) = (Guid.NewGuid(), await NextStampAsync(home));
        await PrepareChangeAsync(away, batch, LatticeMergeMode.GCounter, 4, at, isPassedOn: true);
        var prepare = away.Leaf.Wal.SelectMany(static log => log.Entries).Last(static record => record.Mutation.IsPrepared).Mutation;
        Log(home.Leaf, 1, prepare with { ShardIndex = 1, IsMigrated = false });
        await OpenOnceMoreAsync(home);
        await PrepareChangeAsync(home, batch, LatticeMergeMode.GCounter, 4, at, isPassedOn: true);
        Log(home.Leaf, 1, prepare with { ShardIndex = 2 });
        await away.WriteAsync(away.Key, 32);
        await SendPageAsync(away, home);
        await OpenOnceMoreAsync(home);
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        await home.Leaf.Grain.DriveStarvedCheckpointAsync();
        await StoreSnapshotAsync(home);
        home.Leaf.Crash();
        home.Leaf.Map = RoutedToShard(home.Key, 1);
        await home.Leaf.ActivateAsync();

        await home.CommitAsync(batch);
        await home.Leaf.Grain.UnmarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        home.Leaf.Map = RoutedToShard(home.Key, 0);

        Assert.That(await home.ReadAsync(home.Key), Is.EqualTo(36));
        await OpenOnceMoreAsync(home);
        Assert.That(await home.ReadAsync(home.Key), Is.EqualTo(36), "after an opening");
    });

    /// <summary>
    /// A caller's plain value (4) was written over two open batches, came to a second shard, was increased there (32) after the older batch had ended (2), and went on to a third. The newer batch replaces the older one's change when
    /// it ends, so the third puts the value back and the 32 on it. It logs both, also of a value that it has from a copy: an opening found the 4 alone.
    /// </summary>
    [Test]
    public Task What_was_added_to_a_copied_value_is_not_lost_when_a_batchs_end_puts_the_value_back(
        [Values] bool isDelete, [Values] bool opensInBetween, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var (first, second, third) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared: true), CounterLeaf(LatticeMergeMode.GCounter, undeclared: true), CounterLeaf(LatticeMergeMode.GCounter, undeclared: true));
        foreach (var leaf in new[] { first, second, third })
            await leaf.OpenAsync();
        var (older, newer) = (Guid.NewGuid(), Guid.NewGuid());
        await StageChangeAndReplacementAsync(first, second, older, newer, isDelete);
        await first.Leaf.Grain.SetAsync(first.Key, GCounterState(("t", 4)));
        await SendPageAsync(first, second);
        await second.CommitAsync(older);
        await second.WriteAsync(second.Key, 32);
        if (opensInBetween)
            await OpenOnceMoreAsync(second);
        await SendPageAsync(second, third);

        await third.CommitAsync(newer);

        await HoldsAsync(third, 36, how);
    });

    /// <summary>
    /// The slot comes back with a batch still open. This leaf had opened in between and read the other shard's prepare in the log that both share. The sweep then brings it the prepare as well, and it logs that itself: the
    /// change is not in the copied row, whatever the other shard has added there.
    /// </summary>
    [Test]
    public async Task A_change_that_comes_back_open_counts_although_the_leaf_had_read_the_other_shards_prepare(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool undeclared, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (home, away) = (CounterLeaf(mode, undeclared), CounterLeaf(mode, undeclared));
        await home.OpenAsync();
        await away.OpenAsync();
        var (batch, at) = (Guid.NewGuid(), await NextStampAsync(home));
        await PrepareChangeAsync(away, batch, mode, 4, at, isPassedOn: true);
        Log(home.Leaf, 1, away.Leaf.Wal.SelectMany(static log => log.Entries).Last(static record => record.Mutation.IsPrepared).Mutation with { ShardIndex = 1 });
        await OpenOnceMoreAsync(home);
        await PrepareChangeAsync(home, batch, mode, 4, at, isPassedOn: true);
        await away.WriteAsync(away.Key, 32);
        await SendPageAsync(away, home);

        await home.CommitAsync(batch);

        await HoldsAsync(home, 36, how);
    }

    /// <summary>
    /// The shard in between has not heard that the batch was aborted, so its delete names the batch as open. This leaf has, also if it has opened since, and
    /// although the registry has forgotten the batch. Nothing of the batch is in its row, so the delete counts.
    /// </summary>
    [Test]
    public async Task A_key_deleted_while_its_slot_was_away_stays_deleted_beside_an_aborted_batch(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool undeclared, [Values] bool isWrittenAgain,
        [ValueSource(nameof(ClosingsWhileAway))] string closing, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (home, away) = (CounterLeaf(mode, undeclared), CounterLeaf(mode, undeclared));
        await home.OpenAsync();
        await away.OpenAsync();
        await home.WriteAsync(home.Key, 8);
        var (batch, at) = (Guid.NewGuid(), await NextStampAsync(home));
        await PrepareChangeAsync(home, batch, mode, 4, at, isPassedOn: false);
        await PrepareChangeAsync(away, batch, mode, 4, at, isPassedOn: true);
        await SendPageAsync(home, away);
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        await home.AbortAsync(batch);
        await away.Leaf.Grain.DeleteAsync(away.Key);
        if (isWrittenAgain)
            await away.WriteAsync(away.Key, 32);
        Assert.That((await away.Leaf.Grain.GetRawEntryAsync(away.Key))!.Value.OpenChanges, Is.EqualTo(new[] { batch }), "precondition: the copy names the batch");
        await CloseWhileAwayAsync(home, closing, how);

        await ComeBackAsync(away, home);

        await HoldsAsync(home, isWrittenAgain ? 32 : null, how);
    }

    /// <summary>
    /// The batch was committed. Its prepare comes once more, as from a sweep that runs late, and is thrown away like that of an aborted one. The change is in the row all
    /// the same, and the delete, which knows the batch as open, must not take it.
    /// </summary>
    [Test]
    public async Task A_confirmed_change_whose_prepare_comes_once_more_is_not_taken_for_an_aborted_one(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool undeclared,
        [ValueSource(nameof(ClosingsWhileAway))] string closing, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (home, away) = (CounterLeaf(mode, undeclared), CounterLeaf(mode, undeclared));
        await home.OpenAsync();
        await away.OpenAsync();
        var (batch, at) = (Guid.NewGuid(), await NextStampAsync(home));
        await PrepareChangeAsync(home, batch, mode, 4, at, isPassedOn: false);
        await PrepareChangeAsync(away, batch, mode, 4, at, isPassedOn: true);
        await SendPageAsync(home, away);
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        await away.WriteAsync(away.Key, 32);
        await away.Leaf.Grain.DeleteAsync(away.Key);
        await home.CommitAsync(batch);
        home.Leaf.Grain.PlantPreparedMutationForTest(batch, home.Key, await PlainAsync(mode, 4));
        await home.CommitAsync(batch);
        Assert.That(home.Leaf.Grain.PendingTransactionCount, Is.Zero, "precondition: the late prepare was thrown away");
        await CloseWhileAwayAsync(home, closing, how);

        await ComeBackAsync(away, home);

        await HoldsAsync(home, 4, how);
    }

    /// <summary>A plain value of before the move was joined with the counter that had replaced it: 4 and 32 more, for 32.</summary>
    [Test]
    public async Task A_plain_value_replaced_while_its_slot_was_away_does_not_come_back(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values("deleted", "replaced")] string with,
        [ValueSource(nameof(ClosingsWhileAway))] string closing, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (home, away) = (CounterLeaf(mode, undeclared: true), CounterLeaf(mode, undeclared: true));
        await home.OpenAsync();
        await away.OpenAsync();
        await home.Leaf.Grain.SetAsync(home.Key, await PlainAsync(mode, 4));
        await SendPageAsync(home, away);
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        if (with == "deleted")
            await away.Leaf.Grain.DeleteAsync(away.Key);
        else
            await away.Leaf.Grain.SetAsync(away.Key, await PlainAsync(mode, 16));
        await away.WriteAsync(away.Key, 32);
        await CloseWhileAwayAsync(home, closing, how);

        await ComeBackAsync(away, home);

        await HoldsAsync(home, with == "deleted" ? 32 : 48, how);
    }

    /// <summary>
    /// The copy the shard in between got did not say what had been deleted under it, as from a silo of v10.6.0. Its row was deleted since, and begins anew: nothing of that copy
    /// is in what it sends back, and the old row here is not added to it.
    /// </summary>
    [Test]
    public async Task What_a_deleted_copy_did_not_say_is_not_said_of_the_row_that_comes_after_it(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [ValueSource(nameof(ClosingsWhileAway))] string closing, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (home, away) = (CounterLeaf(mode, undeclared: true), CounterLeaf(mode, undeclared: true));
        await home.OpenAsync();
        await away.OpenAsync();
        await home.WriteAsync(home.Key, 4);
        await away.Leaf.Grain.MergeManyAsync(new() { [away.Key] = (await home.Leaf.Grain.GetRawEntryAsync(home.Key))!.Value.ToLwwValue() }, isCrossShardMigration: true);
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        await away.WriteAsync(away.Key, 2);
        await away.Leaf.Grain.DeleteAsync(away.Key);
        await away.WriteAsync(away.Key, 32);
        await CloseWhileAwayAsync(home, closing, how);

        await ComeBackAsync(away, home);

        await HoldsAsync(home, 32, how);
    }

    /// <summary>
    /// A batch deleted the key while an older one was open, and ended here after the slot had left. That removed the older batch's change. The slot comes back, and the sweep brings the prepare of that change with it.
    /// It is the one that was removed, not a new one: its end adds nothing.
    /// </summary>
    [Test]
    public async Task A_change_that_a_batchs_delete_removed_does_not_come_back_with_the_slot(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [ValueSource(nameof(ClosingsWhileAway))] string closing, [Values] bool opensAgain, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        if (closing.EndsWith("trimmed"))
            Assert.Ignore("the log keeps the prepare of an open batch");
        var home = CounterLeaf(mode, undeclared: true);
        await home.OpenAsync();
        var (older, newer, at) = (Guid.NewGuid(), Guid.NewGuid(), await NextStampAsync(home));
        await PrepareChangeAsync(home, older, mode, 4, at, isPassedOn: false);
        await StageDeleteAsync(home, newer);
        await home.WriteAsync(home.Key, 32);
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        await home.CommitAsync(newer);
        await CloseWhileAwayAsync(home, closing, how);

        await PrepareChangeAsync(home, older, mode, 4, at, isPassedOn: true);
        await home.Leaf.Grain.UnmarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        if (opensAgain)
        {
            home.Leaf.Crash();
            await home.Leaf.ActivateAsync();
        }

        await home.CommitAsync(older);

        await HoldsAsync(home, 32, how);
    }

    /// <summary>The batch's change came to this leaf by itself, before the copy, and gave the old row a stamp above the delete.</summary>
    [Test]
    public async Task A_change_added_late_does_not_save_an_old_row_that_was_deleted_while_its_slot_was_away(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool isPlain, [Values] bool undeclared, [Values] bool isEndKnownAway,
        [ValueSource(nameof(ClosingsWhileAway))] string closing, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        if (isPlain && !undeclared)
            Assert.Ignore("a tree that declares its kind takes no plain value");
        if (!isEndKnownAway && closing.Contains("snapshot"))
            Assert.Ignore("the copy lacks the change, and a snapshot does not tell it from the old row: both stay, as in v10.6.0");
        var (home, away) = (CounterLeaf(mode, undeclared), CounterLeaf(mode, undeclared));
        await home.OpenAsync();
        await away.OpenAsync();
        if (isPlain)
            await home.Leaf.Grain.SetAsync(home.Key, await PlainAsync(mode, 8));
        else
            await home.WriteAsync(home.Key, 8);
        await SendPageAsync(home, away);
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        await away.Leaf.Grain.DeleteAsync(away.Key);
        var (batch, at) = (Guid.NewGuid(), await NextStampAsync(away));
        await PrepareChangeAsync(away, batch, mode, 4, at, isPassedOn: false);
        if (isEndKnownAway)
            await away.CommitAsync(batch);
        await PrepareChangeAsync(home, batch, mode, 4, at, isPassedOn: true);
        await home.CommitAsync(batch);
        await CloseWhileAwayAsync(home, closing, how);

        await ComeBackAsync(away, home);

        await HoldsAsync(home, 4, how);
    }

    /// <summary>
    /// The batch's change was passed on open when the slot went away. There a newer batch wrote a plain value or deleted the key, which takes the older change out, and the copy that comes back names
    /// nothing as open. This leaf held the change it had prepared itself on, and its end added it: 6 for 4. If the other shard still has it open, the copy names it, and it counts.
    /// </summary>
    [Test]
    public async Task A_change_that_was_replaced_while_its_slot_was_away_is_not_added_by_its_end(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values("a value", "a delete", "nothing")] string replacedBy,
        [ValueSource(nameof(ClosingsWhileAway))] string closing, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        if (closing.EndsWith("trimmed"))
            Assert.Ignore("the log keeps the prepare of an open batch");
        var (home, away) = (CounterLeaf(mode, undeclared: true), CounterLeaf(mode, undeclared: true));
        await home.OpenAsync();
        await away.OpenAsync();
        var (batch, newer, at) = (Guid.NewGuid(), Guid.NewGuid(), await NextStampAsync(home));
        await PrepareChangeAsync(home, batch, mode, 2, at, isPassedOn: false);
        await PrepareChangeAsync(away, batch, mode, 2, at, isPassedOn: true);
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        if (replacedBy == "a delete")
        {
            await StageDeleteAsync(away, newer);
        }
        else if (replacedBy == "a value")
        {
            using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
            await PrepareAsync(away.Leaf.Grain, newer, await PlainAsync(mode, 16), away.Key);
        }
        else
        {
            await away.WriteAsync(away.Key, 32);
        }

        if (replacedBy != "nothing")
            await away.CommitAsync(newer);
        Assert.That((await away.Leaf.Grain.GetRawEntryAsync(away.Key))?.OpenChanges ?? [], Is.EqualTo(replacedBy == "nothing" ? new[] { batch } : []), "precondition: what the copy names");
        await CloseWhileAwayAsync(home, closing, how);

        await ComeBackAsync(away, home);
        await home.CommitAsync(batch);

        await HoldsAsync(home, replacedBy switch { "a value" => 16, "a delete" => null, _ => 34 }, how);
    }

    /// <summary>The plain value is newer than all that is here. The log has to say that it replaced the batch's change, or the next opening adds the two.</summary>
    [Test]
    public async Task A_plain_value_written_while_its_slot_was_away_replaces_a_batchs_change_for_good(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool isEndedAfterClosing,
        [ValueSource(nameof(ClosingsWhileAway))] string closing, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        if (isEndedAfterClosing && closing.EndsWith("trimmed"))
            Assert.Ignore("the log keeps the prepare of an open batch");
        var (home, away) = (CounterLeaf(mode, undeclared: true), CounterLeaf(mode, undeclared: true));
        await home.OpenAsync();
        await away.OpenAsync();
        var (batch, at) = (Guid.NewGuid(), await NextStampAsync(home));
        await PrepareChangeAsync(home, batch, mode, 4, at, isPassedOn: false);
        await PrepareChangeAsync(away, batch, mode, 4, at, isPassedOn: true);
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        await away.CommitAsync(batch);
        await away.Leaf.Grain.SetAsync(away.Key, await PlainAsync(mode, 16));
        // It does not know any more what its plain value replaced.
        away.Leaf.Crash();
        await away.Leaf.ActivateAsync();
        if (!isEndedAfterClosing)
            await home.CommitAsync(batch);
        await CloseWhileAwayAsync(home, closing, how);
        if (isEndedAfterClosing)
            await home.CommitAsync(batch);

        await ComeBackAsync(away, home);

        await HoldsAsync(home, 16, how);
    }

    /// <summary>
    /// The batch ended while the slot was away, before the key was deleted there. The row that comes back stands on that delete and lists what is open: nothing. This shard's log has the batch's prepare, and an opening
    /// reads its end after the row.
    /// </summary>
    [Test]
    public async Task A_change_that_was_deleted_while_its_slot_was_away_is_not_added_by_an_end_that_is_read_later(
        [Values] bool endsHereFirst, [Values] bool opensThere, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (home, away) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared: true), CounterLeaf(LatticeMergeMode.GCounter, undeclared: true));
        await home.OpenAsync();
        await away.OpenAsync();
        var (batch, at) = (Guid.NewGuid(), await NextStampAsync(home));
        await PrepareChangeAsync(home, batch, LatticeMergeMode.GCounter, 4, at, isPassedOn: false);
        await PrepareChangeAsync(away, batch, LatticeMergeMode.GCounter, 4, at, isPassedOn: true);
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        await away.CommitAsync(batch);
        if (endsHereFirst)
            await home.CommitAsync(batch);
        await away.Leaf.Grain.DeleteAsync(away.Key);
        await away.WriteAsync(away.Key, 2);
        if (opensThere)
        {
            away.Leaf.Crash();
            await away.Leaf.ActivateAsync();
        }

        await ComeBackAsync(away, home);
        if (!endsHereFirst)
            await home.CommitAsync(batch);

        await HoldsAsync(home, 2, how);
    }

    /// <summary>
    /// The shard in between has never heard of the batch, and says of nothing that it was deleted or replaced. Then the old row is no danger, and it has the only
    /// copy of the change.
    /// </summary>
    [Test]
    public async Task A_change_that_only_this_shard_has_stays_where_nothing_was_removed_while_its_slot_was_away(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool undeclared,
        [ValueSource(nameof(ClosingsWhileAway))] string closing, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (home, away) = (CounterLeaf(mode, undeclared), CounterLeaf(mode, undeclared));
        await home.OpenAsync();
        await away.OpenAsync();
        await home.WriteAsync(home.Key, 8);
        await SendPageAsync(home, away);
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        var batch = Guid.NewGuid();
        await PrepareChangeAsync(home, batch, mode, 4, await NextStampAsync(home), isPassedOn: true);
        await home.CommitAsync(batch);
        await away.WriteAsync(away.Key, 32);
        await CloseWhileAwayAsync(home, closing, how);

        await ComeBackAsync(away, home);

        await HoldsAsync(home, 44, how);
    }

    /// <summary>The slot is back, and a caller writes here. The last page of the copy comes after that.</summary>
    [Test]
    public async Task What_is_written_once_the_slot_is_back_is_no_old_copy(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values("deleted", "replaced", "changed")] string what, [Values] bool wasDeletedAway,
        [ValueSource(nameof(ClosingsWhileAway))] string closing, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (home, away) = (CounterLeaf(mode, undeclared: true), CounterLeaf(mode, undeclared: true));
        await home.OpenAsync();
        await away.OpenAsync();
        await home.Leaf.Grain.SetAsync(home.Key, await PlainAsync(mode, 4));
        await SendPageAsync(home, away);
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        if (wasDeletedAway)
            await away.Leaf.Grain.DeleteAsync(away.Key);
        await away.WriteAsync(away.Key, 32);
        await ComeBackAsync(away, home);
        switch (what)
        {
            case "deleted":
                await home.Leaf.Grain.DeleteAsync(home.Key);
                break;
            case "replaced":
                await home.Leaf.Grain.SetAsync(home.Key, await PlainAsync(mode, 16));
                break;
            default:
                await home.WriteAsync(home.Key, 64);
                break;
        }

        await CloseWhileAwayAsync(home, closing, how);
        await SendLastPageAsync(away, home);

        await HoldsAsync(home, what switch { "deleted" => null, "replaced" => 16, _ => (wasDeletedAway ? 32 : 36) + 64 }, how);
    }

    /// <summary>
    /// The very row that left comes back. The shard in between was not told that it is a counter or set. This leaf knows it, and passes it on as one:
    /// as a plain value it would replace what a third shard adds.
    /// </summary>
    [Test]
    public async Task A_row_that_comes_back_unchanged_is_still_known_as_what_it_was(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode,
        [ValueSource(nameof(ClosingsWhileAway))] string closing, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (home, away) = (CounterLeaf(mode, undeclared: true), CounterLeaf(mode, undeclared: true));
        await home.OpenAsync();
        await away.OpenAsync();
        await home.Leaf.Grain.SetAsync(home.Key, await PlainAsync(mode, 4));
        var batch = Guid.NewGuid();
        await StageDeleteAsync(home, batch);
        await home.WriteAsync(home.Key, 32);
        await home.CommitAsync(batch);
        // As a silo of v10.6.0 passes it on: without what the leaf says of the row.
        await away.Leaf.Grain.MergeManyAsync(new() { [away.Key] = (await home.Leaf.Grain.GetRawEntryAsync(home.Key))!.Value.ToLwwValue() }, isCrossShardMigration: true);
        Assert.That((await away.Leaf.Grain.GetRawEntryAsync(away.Key))!.Value.MergeMode, Is.Null, "precondition: the other shard does not know the kind");
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        await CloseWhileAwayAsync(home, closing, how);
        var closed = (await home.Leaf.Grain.GetRawEntryAsync(home.Key))!.Value;

        await ComeBackAsync(away, home);

        var after = (await home.Leaf.Grain.GetRawEntryAsync(home.Key))!.Value;
        Assert.That((after.MergeMode, after.Timestamp), Is.EqualTo((closed.MergeMode, closed.Timestamp)));
        await HoldsAsync(home, 32, how);
    }

    /// <summary>
    /// The leaf that had the slot in between divided, so the key came back from one without the batch's prepare. Meanwhile the batch has ended here, and this leaf divided too. In a tree of plain values
    /// no copy says that it lacks such a value: the stamps do.
    /// </summary>
    [Test]
    public async Task A_batchs_value_that_ended_here_while_its_slot_was_away_is_not_replaced_by_the_older_row_that_comes_back([Values] bool opensAgain, [Values] bool isDivided)
    {
        const string key = "m11";
        int[] slot = [ShardMap.GetVirtualSlot(key, ConsolidationVirtualShardCount)];
        var home = new StoryShard(maxLeafKeys: 6, LatticeMergeMode.LwwRegister) { ClusterId = "here" };
        await home.OpenRootAsync();
        await home.Root.SetAsync(key, "before"u8.ToArray());
        var batch = new StoryBatch(4) { Values = { [key] = "the batch's"u8.ToArray() } };
        Assert.That(await home.PrepareAsync(batch), Is.True);
        var asItLeft = await (await LeafAsync()).GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), slot, ConsolidationVirtualShardCount);
        await (await LeafAsync()).MarkSlotsMovedAwayAsync(slot, ConsolidationVirtualShardCount);
        await home.DecideAsync(batch, committed: true);
        await home.EndAsync(batch, logs: true);
        if (isDivided)
            await MoveAsync(home, key, "a");
        if (opensAgain)
            await OpenAllAsync(home);

        await SendAsync();
        await SendAsync();
        await (await LeafAsync()).UnmarkSlotsMovedAwayAsync(slot, ConsolidationVirtualShardCount);
        using (LatticeFinaliseDrainContext.BeginScope())
            await SendAsync();

        Assert.That(Encoding.UTF8.GetString((await home.Root.GetAsync(key))!), Is.EqualTo("the batch's"), "at once");
        await OpenAllAsync(home);
        Assert.That(Encoding.UTF8.GetString((await home.Root.GetAsync(key))!), Is.EqualTo("the batch's"), "after an opening");

        async Task<BPlusLeafGrain> LeafAsync() => home.LeafOf((await home.Root.GetLeafIdForKeyAsync(key))!.Value).Grain;

        async Task SendAsync()
        {
            var (leaf, copy) = (await LeafAsync(), new CopyBatch(100));
            foreach (var (of, row) in asItLeft.Delta.Entries)
                copy.Add(of, row, asItLeft.Delta);
            await copy.SendAsync(rows => leaf.MergeManyAsync(rows, isCrossShardMigration: true));
        }
    }

    /// <summary>
    /// A sweep marks the key for each batch that it hands on. This leaf has the prepare too and knows that it is a plain value, which a newer write has replaced already. A copy that named it as an
    /// open change would make the next shard wait for it, and nobody would bring it.
    /// </summary>
    [Test]
    public async Task A_batchs_plain_value_that_was_handed_on_is_not_named_as_an_open_change([Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool deletes)
    {
        var leaf = CounterLeaf(mode, undeclared: true);
        await leaf.OpenAsync();
        await leaf.WriteAsync(leaf.Key, 8);
        var (batch, at) = (Guid.NewGuid(), await NextStampAsync(leaf));
        using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
        using (LatticeOriginalPrepareStampContext.With(new() { [leaf.Key] = at }))
        {
            if (deletes)
                await StageDeleteAsync(leaf, batch);
            else
                await PrepareAsync(leaf.Leaf.Grain, batch, await PlainAsync(mode, 4), leaf.Key);
            await leaf.Leaf.Grain.MarkSagaShadowAsync(batch, [leaf.Key]);
        }

        await leaf.Leaf.Grain.SetAsync(leaf.Key, await PlainAsync(mode, 16));

        Assert.That((await leaf.Leaf.Grain.GetRawEntryAsync(leaf.Key))!.Value.OpenChanges, Is.Empty);
    }
}
