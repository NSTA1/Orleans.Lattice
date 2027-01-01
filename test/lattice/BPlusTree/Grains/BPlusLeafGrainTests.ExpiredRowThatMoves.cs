using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A key had expired, a batch changed it after that, and its slot moves to another shard while the batch is open. Once the batch has ended the key shows the change alone, and nothing of the expired row comes back with
/// its expiry to hide that: not from the log, not from the former owner, and not in a backup.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static LwwValue<byte[]> ExpiredRow(HybridLogicalClock at, params (string Replica, long Amount)[] amounts) =>
        LwwValue<byte[]>.Create(GCounterState(amounts), at) with { ExpiresAtTicks = PassedExpiry };

    private static async Task<(DeletedBatchLeaf It, HybridLogicalClock At)> NewOwnerAsync()
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        return (it, Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60));
    }

    /// <summary>The prepare of a batch of changes, as the sweep of a move brings it with its stamp.</summary>
    private static async Task SweepChangeAsync(DeletedBatchLeaf it, Guid batch, int amount, HybridLogicalClock stamp)
    {
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        using var stamps = LatticeOriginalPrepareStampContext.With(new() { [it.Key] = stamp });
        using var delta = LatticeDeltaContext.With(GCounterDeltaBytes($"r{amount}", amount));
        using var kind = LatticeStagedKindContext.With(it.Key, LatticeMergeMode.GCounter);
        await PrepareAsync(it.Leaf.Grain, batch, GCounterState(($"r{amount}", amount)), it.Key);
    }

    private static void LogOfFormerOwner(DeletedBatchLeaf it, LatticeMutation record, int shard = 1) =>
        it.Leaf.Wal[1].GrowTo(Math.Max(1, it.Leaf.Wal[1].NewestOffset + 1), _ => record with { TreeId = MaterialiserTreeId, Key = it.Key, ShardIndex = shard });

    private static void LogOfThisShard(DeletedBatchLeaf it, LatticeMutation record) => LogOfFormerOwner(it, record, shard: 0);

    private static async Task ShowsWithoutExpiryAsync(DeletedBatchLeaf it, int expected)
    {
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        var stored = FoldedRow(it.Leaf.Wal, it.Key)!.Value;
        Assert.That((it.Decode(stored.Value!), stored.ExpiresAtTicks), Is.EqualTo((expected, 0L)), "a backup");
        for (var i = 1; i < 3; i++)
        {
            await OpenOnceMoreAsync(it);
            Assert.That((await it.ReadAsync(it.Key), it.Leaf.Grain.EntriesForTest[it.Key].ExpiresAtTicks), Is.EqualTo((expected, 0L)), $"opening {i}");
        }
    }

    /// <summary>The plain value (4) had replaced a counter, so the copy of it names itself. The leaf stores a snapshot and then reads its own log again, with the copy in it.</summary>
    [Test]
    public Task An_expired_value_that_a_move_copied_does_not_hide_a_batchs_change_once_the_leaf_reads_on([Values] bool storesSnapshot) => OneTurnAtATimeAsync(async () =>
    {
        var (it, at) = await NewOwnerAsync();
        var batch = Guid.NewGuid();
        await SweepChangeAsync(it, batch, 2, Later(at, 2));
        await SendAsync(new LwwEntry(it.Key, ExpiredRow(Later(at, 1), ("t", 4)), null) { DeletedUpTo = Later(at, 1), OpenChanges = [batch] }, it);
        await it.CommitAsync(batch);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(2), "after the end");

        if (storesSnapshot)
            await it.Leaf.Grain.CaptureSnapshotAsync();
        await it.Leaf.Grain.DriveStarvedCheckpointAsync();

        await ShowsWithoutExpiryAsync(it, 2);
    });

    /// <summary>The batch with 8 was prepared before the key was written with an expiry, so it goes with the key, although it ends last. The former owner ends it on the expired row, and logs that.</summary>
    [Test]
    public Task A_change_from_before_the_expiry_does_not_come_back_with_a_later_batchs([Values] bool hasMoved, [Values] bool isFirstDecided) => OneTurnAtATimeAsync(async () =>
    {
        var (it, at) = await NewOwnerAsync();
        var (before, after, written) = (Guid.NewGuid(), Guid.NewGuid(), Later(at, 2));
        await SweepChangeAsync(it, before, 8, Later(at, 1));
        if (hasMoved)
            await SendAsync(new LwwEntry(it.Key, ExpiredRow(written, ("t", 4)), null) { DeletedUpTo = written, OpenChanges = [before] }, it);
        else
            await it.Leaf.Grain.SetAsync(it.Key, GCounterState(("t", 4)), PassedExpiry);
        await SweepChangeAsync(it, after, 2, Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), 1));
        if (isFirstDecided)
            it.Decide(before);

        await it.CommitAsync(after);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(2), "after the first end");
        if (hasMoved)
        {
            LogOfFormerOwner(it, new()
            {
                Kind = MutationKind.Set, Value = GCounterState(("t", 4), ("r8", 8)), Timestamp = written with { Counter = 1 }, ExpiresAtTicks = PassedExpiry, TransactionId = before,
                JoinedAs = LatticeMergeMode.GCounter, BuildsOnDelete = written, KnowsDeletes = true, Category = MutationCategory.Maintenance,
            });
        }

        await it.CommitAsync(before);

        await ShowsWithoutExpiryAsync(it, 2);
    });

    /// <summary>The copy of the former owner has the batch's change and no expiry, and says that it stands on the row that had expired. That one is still here.</summary>
    [Test]
    public Task A_copy_that_was_made_on_an_expired_row_replaces_that_row() => OneTurnAtATimeAsync(async () =>
    {
        var (it, at) = await NewOwnerAsync();
        var written = Later(at, 1);
        using (LatticeHlcOverrideContext.With(written))
            await it.Leaf.Grain.SetAsync(it.Key, GCounterState(("t", 4)), PassedExpiry);

        await SendAsync(new LwwEntry(it.Key, LwwValue<byte[]>.Create(GCounterState(("r2", 2)), Later(at, 2)), LatticeMergeMode.GCounter) { DeletedUpTo = written, OpenChanges = [] }, it);

        await ShowsWithoutExpiryAsync(it, 2);
    });

    /// <summary>A copy that does not say what was deleted is joined with the row under a new time. Both had expired when the batch changed the key, and the row may not seem to be newer than the change.</summary>
    [Test]
    public Task An_expired_row_that_is_joined_with_a_copy_stays_older_than_an_open_change() => OneTurnAtATimeAsync(async () =>
    {
        var (it, at) = await NewOwnerAsync();
        var batch = Guid.NewGuid();
        using (LatticeHlcOverrideContext.With(Later(at, 1)))
            await it.WriteAsync(it.Key, 4, PassedExpiry);
        await SweepChangeAsync(it, batch, 2, Later(at, 3));
        var page = new CopyBatch(100);
        page.Add(it.Key, ExpiredRow(Later(at, 2), ("r4", 4), ("i", 32)), new() { Entries = [], Version = new(), DeletesUnknownUpTo = Later(at, 2), Kinds = new() { [it.Key] = LatticeMergeMode.GCounter }, OpenChanges = [] });
        await page.SendAsync(rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));

        await it.CommitAsync(batch);

        await ShowsWithoutExpiryAsync(it, 2);
    });

    /// <summary>The former owner ends the batch too, on its row, and its records stand before the ones of this shard: what it removed and what it kept. This shard's row was newer, since another batch had ended on it.</summary>
    [Test]
    public Task What_the_former_owner_left_of_an_expired_row_is_not_joined_with_the_one_here() => OneTurnAtATimeAsync(async () =>
    {
        var (it, at) = await NewOwnerAsync();
        var (earlier, batch, written, changed) = (Guid.NewGuid(), Guid.NewGuid(), Later(at, 1), Later(at, 2));
        await SweepChangeAsync(it, batch, 2, changed);
        await SendAsync(new LwwEntry(it.Key, ExpiredRow(written with { Counter = 1 }, ("i", 32), ("r8", 8)), LatticeMergeMode.GCounter) { DeletedUpTo = HybridLogicalClock.Zero, OpenChanges = [batch] }, it);
        await EndAsync(it, earlier, (GCounterState(("r8", 8)), it.Change(8)), stamp: at, kind: LatticeMergeMode.GCounter);
        LogOfFormerOwner(it, new() { Kind = MutationKind.Delete, IsTombstone = true, Timestamp = written, TransactionId = batch, DeleteScope = new() { OpenBatches = [batch] }, Category = MutationCategory.Maintenance });
        LogOfFormerOwner(it, new()
        {
            Kind = MutationKind.Set, Value = GCounterState(("r2", 2)), Timestamp = changed with { Counter = 1 }, TransactionId = batch,
            JoinedAs = LatticeMergeMode.GCounter, BuildsOnDelete = written, KnowsDeletes = true, Category = MutationCategory.Maintenance,
        });

        await it.CommitAsync(batch);

        await ShowsWithoutExpiryAsync(it, 2);
    });

    /// <summary>
    /// The former owner's clock is ahead, so the expired row that was copied has a stamp that lies in the future. What is prepared here after that counts all the same: its stamp is above the row's, whatever the clock
    /// here says, and it has not gone with the row when another batch brings the key back.
    /// </summary>
    [Test]
    public Task A_change_prepared_after_the_copy_of_an_expired_row_counts_although_that_came_from_a_clock_ahead([Values] bool opensBetween, [Values] bool isSecondFirst) => OneTurnAtATimeAsync(async () =>
    {
        var (it, at) = await NewOwnerAsync();
        var ahead = Later(at, 600);
        await SendAsync(new LwwEntry(it.Key, ExpiredRow(ahead, ("t", 4)), null) { DeletedUpTo = ahead, OpenChanges = [] }, it);
        Guid[] batches = [Guid.NewGuid(), Guid.NewGuid()];
        using (LatticeStagedKindContext.With(it.Key, LatticeMergeMode.GCounter))
        {
            await it.PrepareAsync(batches[0], 2);
            await it.PrepareAsync(batches[1], 8);
        }

        if (opensBetween)
            await OpenOnceMoreAsync(it);
        await it.CommitAsync(batches[isSecondFirst ? 1 : 0]);
        await it.CommitAsync(batches[isSecondFirst ? 0 : 1]);

        await ShowsWithoutExpiryAsync(it, 10);
    });

    /// <summary>
    /// The slot had been here, with a counter that an expired value replaced and a batch that ended on that. It comes back with the change of a later batch. The copy names the expired value, which this
    /// shard has noted already, and the row that the batch left here was newer.
    /// </summary>
    [Test]
    public Task What_this_shard_held_of_an_expired_key_does_not_come_back_from_its_log_once_the_slot_is_back([Values] bool storesSnapshot) => OneTurnAtATimeAsync(async () =>
    {
        var (it, _) = await NewOwnerAsync();
        var before = Guid.NewGuid();
        await it.WriteAsync(it.Key, 16);
        using (LatticeStagedKindContext.With(it.Key, LatticeMergeMode.GCounter))
            await it.PrepareAsync(before, 8);
        await it.Leaf.Grain.SetAsync(it.Key, GCounterState(("t", 4)), PassedExpiry);
        var written = it.Leaf.Grain.EntriesForTest[it.Key].Timestamp;
        await it.CommitAsync(before);
        var held = it.Leaf.Grain.EntriesForTest[it.Key];
        Assert.That((held.IsExpired(DateTime.UtcNow.Ticks), await it.ReadAsync(it.Key)), Is.EqualTo((true, (int?)null)), "precondition: it is hidden");

        await SendAsync(new LwwEntry(it.Key, LwwValue<byte[]>.Create(GCounterState(("r2", 2)), Later(held.Timestamp, 1)), LatticeMergeMode.GCounter) { DeletedUpTo = written, OpenChanges = [] }, it);
        if (storesSnapshot)
            await it.Leaf.Grain.CaptureSnapshotAsync();
        await it.Leaf.Grain.DriveStarvedCheckpointAsync();

        await ShowsWithoutExpiryAsync(it, 2);
    });

    /// <summary>
    /// The batch was prepared after the key had expired, so the key lives again with what is added now. The leaf divides while the batch is open: a caller's increase lands on the new leaf, and the prepare is on the old one.
    /// </summary>
    [Test]
    public Task An_increase_counts_on_the_new_leaf_when_the_change_that_brings_the_key_back_is_on_the_old_one([Values] bool isDecidedBefore, [Values] bool opensBetween) => OneTurnAtATimeAsync(async () =>
    {
        const string key = "m5";
        var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1) };
        await shard.OpenRootAsync();
        await shard.Root.SetAsync("z2", [1]);
        await shard.Root.SetAsync(key, GCounterState(("t", 4)), PassedExpiry);
        var batch = new StoryBatch(1) { Values = { [key] = GCounterState(("r2", 2)) }, Changes = { [key] = (GCounterDeltaBytes("r2", 2), LatticeMergeMode.GCounter) } };
        Assert.That(await shard.PrepareAsync(batch), Is.True);
        await MoveAsync(shard, key, "a0");
        if (isDecidedBefore)
            await shard.DecideAsync(batch, committed: true);

        await shard.Root.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("i", 32));
        if (opensBetween)
            await OpenAllAsync(shard);
        if (!isDecidedBefore)
            await shard.DecideAsync(batch, committed: true);
        await shard.EndAsync(batch, logs: true);

        for (var openings = 0; openings < 3; openings++)
        {
            Assert.That(await AmountAsync(shard, key), Is.EqualTo(34), $"after {openings} openings");
            await OpenAllAsync(shard);
        }
    });

    /// <summary>
    /// The newer of two changes came back with the slot, in a page that names the older one as open. Its prepare is done with then. That may not count as a value that would still replace the older
    /// change, whose end another shard has told first.
    /// </summary>
    [Test]
    public Task An_open_change_counts_beside_a_newer_one_that_came_with_a_copy() => OneTurnAtATimeAsync(async () =>
    {
        var (it, _) = await NewOwnerAsync();
        var (older, newer) = (Guid.NewGuid(), Guid.NewGuid());
        await it.WriteAsync(it.Key, 16);
        await it.DeleteAsync();
        var deleted = it.Leaf.Grain.EntriesForTest[it.Key].Timestamp;
        using (LatticeStagedKindContext.With(it.Key, LatticeMergeMode.GCounter))
        {
            await it.PrepareAsync(older, 2);
            await it.PrepareAsync(newer, 4);
        }

        var row = (await it.Leaf.Grain.GetClockAsync()) with { Counter = 1 };
        await it.CommitAsync(newer);
        await SendAsync(new LwwEntry(it.Key, LwwValue<byte[]>.Create(GCounterState(("r4", 4)), row), LatticeMergeMode.GCounter) { DeletedUpTo = deleted, OpenChanges = [older] }, it);
        LogOfFormerOwner(it, new()
        {
            Kind = MutationKind.Set, Value = GCounterState(("r4", 4), ("r2", 2)), Timestamp = row with { Counter = 2 }, TransactionId = older, IsBackstop = true,
            JoinedAs = LatticeMergeMode.GCounter, BuildsOnDelete = deleted, Category = MutationCategory.Maintenance,
        });

        await it.CommitAsync(older);

        await ShowsWithoutExpiryAsync(it, 6);
    });

    /// <summary>
    /// A caller's value replaced the change of a batch that was decided, and another batch is still open. Another shard tells the open batch's change first, in a row that still has the replaced one. The backup leaves that
    /// row aside and takes the change from its own prepare.
    /// </summary>
    [Test]
    public Task A_change_that_a_value_replaced_does_not_come_back_with_what_another_shard_tells_of_a_later_end([Values] bool isReplacedNewer) => OneTurnAtATimeAsync(async () =>
    {
        var (it, _) = await NewOwnerAsync();
        var (replaced, open) = (Guid.NewGuid(), Guid.NewGuid());
        using (LatticeStagedKindContext.With(it.Key, LatticeMergeMode.GCounter))
        {
            await it.PrepareAsync(isReplacedNewer ? open : replaced, isReplacedNewer ? 8 : 2);
            await it.PrepareAsync(isReplacedNewer ? replaced : open, isReplacedNewer ? 2 : 8);
        }

        var prepared = await it.Leaf.Grain.GetClockAsync();
        it.Decide(replaced);
        await it.Leaf.Grain.SetAsync(it.Key, GCounterState(("t", 4)));
        // The leaf divides, which logs its rows once more. The batches end on the new leaf.
        var written = it.Leaf.Grain.EntriesForTest[it.Key].Timestamp;
        LogOfThisShard(it, new() { Kind = MutationKind.Set, Value = GCounterState(("t", 4)), Timestamp = written, IsMerge = true, IsMigrated = true, KnowsDeletes = true, Category = MutationCategory.Maintenance });
        LogOfFormerOwner(it, new()
        {
            Kind = MutationKind.Set, Value = GCounterState(("r2", 2), ("r8", 8)), Timestamp = prepared with { Counter = prepared.Counter + 1 }, TransactionId = open, IsBackstop = true, IsMigrated = true,
            JoinedAs = LatticeMergeMode.GCounter, Category = MutationCategory.Maintenance,
        });

        it.LogCommit(replaced);
        LogOfThisShard(it, new()
        {
            Kind = MutationKind.Set, Value = GCounterState(("t", 4), ("r8", 8)), Timestamp = written with { Counter = written.Counter + 1 }, TransactionId = open, IsBackstop = true, IsMigrated = true,
            JoinedAs = LatticeMergeMode.GCounter, Category = MutationCategory.Maintenance,
        });
        it.LogCommit(open);
        await OpenOnceMoreAsync(it);

        await ShowsWithoutExpiryAsync(it, 12);
    });

    /// <summary>
    /// The slot has moved after the batch was decided on the former owner, and before its end came there. This shard has logged what the end brought and then the page with the same row. Both shards use the same log, so the
    /// opening finds the expired row of the other shard first. What this shard has done itself is apart from that, and has no expiry.
    /// </summary>
    [Test]
    public Task What_the_end_of_a_batch_brought_has_not_the_expiry_of_the_former_owners_row([Values] bool isPlainBefore, [Values("nothing", "the expired row", "a counter from before")] string held) => OneTurnAtATimeAsync(async () =>
    {
        var (it, at) = await NewOwnerAsync();
        var (batch, written, prepared) = (Guid.NewGuid(), Later(at, 1), Later(at, 2));
        var page = new LatticeMutation
        {
            Kind = MutationKind.Set, Value = GCounterState(("r2", 2)), Timestamp = prepared with { Counter = 1 }, JoinedAs = LatticeMergeMode.GCounter, BuildsOnDelete = written,
            Category = MutationCategory.Maintenance,
        };
        if (held == "the expired row")
        {
            using (LatticeHlcOverrideContext.With(Later(at, 1) with { Counter = 1 }))
                await it.Leaf.Grain.SetAsync(it.Key, GCounterState(("t", 4)), PassedExpiry);
        }
        else if (held == "a counter from before")
        {
            using (LatticeHlcOverrideContext.With(at))
                await it.WriteAsync(it.Key, 8);
        }

        LogOfFormerOwner(it, isPlainBefore
            ? new() { Kind = MutationKind.Set, Value = GCounterState(("t", 4)), Timestamp = written, ExpiresAtTicks = PassedExpiry }
            : new() { Kind = MutationKind.Set, Delta = GCounterDeltaBytes("i", 128), Mode = LatticeMergeMode.GCounter, Timestamp = written, ExpiresAtTicks = PassedExpiry, KnowsDeletes = true });
        LogOfThisShard(it, page with { TransactionId = batch, IsBackstop = true });
        LogOfFormerOwner(it, new() { Kind = MutationKind.Delete, IsTombstone = true, Timestamp = written, TransactionId = batch, DeleteScope = new() { OpenBatches = [batch] }, Category = MutationCategory.Maintenance });
        LogOfThisShard(it, page with { IsMerge = true, IsMigrated = true, KnowsDeletes = true, DeleteScope = new() { OpenBatches = [] } });
        await OpenOnceMoreAsync(it);

        await ShowsWithoutExpiryAsync(it, 2);
    });

    /// <summary>
    /// A batch was prepared before the key expired, and has ended here: its change is in the expired row, and cannot be told apart. Where the slot is now the batch is still open, the key had expired and was written anew. The
    /// slot comes back with a copy that names the batch. What is here stays with it, or the batch's confirmed change would be lost, but the expiry that has passed does not hide the copy. The amount that expired (4) comes back.
    /// If the batch is not over here, the copy is all there is. Another batch that ends while the copy is being logged waits for it: on the expired row it would be lost at the next opening and in a backup.
    /// </summary>
    [Test]
    public Task A_copy_that_names_a_batch_that_is_over_here_is_not_hidden_by_the_expiry_of_the_row_it_finds(
        [Values] bool opensBetween, [Values] bool knowsDeletes, [Values] bool endsAnotherMeanwhile, [Values] bool isOverHere) => OneTurnAtATimeAsync(async () =>
    {
        var (home, written, at) = await ExpiringRowAsync();
        var (batch, another) = (Guid.NewGuid(), Guid.NewGuid());
        if (isOverHere)
            await PrepareChangeAsync(home, batch, LatticeMergeMode.GCounter, 2, Later(at, 3), isPassedOn: false);
        if (endsAnotherMeanwhile)
            await PrepareChangeAsync(home, another, LatticeMergeMode.GCounter, 16, Later(at, 4), isPassedOn: false);
        if (isOverHere)
            await home.CommitAsync(batch);
        await GiveSlotAwayAsync(home, opensBetween);

        var landing = endsAnotherMeanwhile ? home.Leaf.Writer!.HoldAppends = new() : null;
        var returning = SendBackAsync(home, written, Later(at, 20), knowsDeletes, [batch, another]);
        if (landing is not null)
        {
            home.Leaf.Writer!.HoldAppends = null;
            var ending = home.CommitAsync(another);
            landing.SetResult();
            await ending;
        }

        await returning;

        await ShowsWithoutExpiryAsync(home, 8 + (isOverHere ? 6 : 0) + (endsAnotherMeanwhile ? 16 : 0));
    });

    /// <summary>The same, but the prepare was passed on to this shard, and the batch has ended after the slot had left again. The leaf knows such a change apart, and the expired amount does not come back.</summary>
    [Test]
    public Task A_passed_on_change_that_ended_after_the_slot_had_left_is_added_to_the_copy_without_the_expired_row([Values] bool knowsDeletes) => OneTurnAtATimeAsync(async () =>
    {
        var (home, written, at) = await ExpiringRowAsync();
        var batch = Guid.NewGuid();
        await PrepareChangeAsync(home, batch, LatticeMergeMode.GCounter, 2, Later(at, 3), isPassedOn: true);
        await GiveSlotAwayAsync(home, opens: false);
        await home.CommitAsync(batch);

        await SendBackAsync(home, written, Later(at, 20), knowsDeletes, [batch]);

        await ShowsWithoutExpiryAsync(home, 10);
    });

    /// <summary>A counter (4) that was written a second after <c>At</c> and expires nine seconds later, all of it in the past.</summary>
    private static async Task<(DeletedBatchLeaf Home, HybridLogicalClock Written, HybridLogicalClock At)> ExpiringRowAsync()
    {
        var (home, at) = await NewOwnerAsync();
        using (LatticeHlcOverrideContext.With(Later(at, 1)))
            await home.WriteAsync(home.Key, 4, Later(at, 10).WallClockTicks);
        return (home, Later(at, 1), at);
    }

    private static async Task GiveSlotAwayAsync(DeletedBatchLeaf home, bool opens)
    {
        await home.Leaf.Grain.DriveStarvedCheckpointAsync();
        await StoreSnapshotAsync(home);
        await home.Leaf.Grain.MarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        if (!opens)
            return;
        home.Leaf.Crash();
        home.Leaf.Map = RoutedToShard(home.Key, 1);
        await home.Leaf.ActivateAsync();
    }

    /// <summary>The slot comes back with 8, which was written anew where the key had expired.</summary>
    private static async Task SendBackAsync(DeletedBatchLeaf home, HybridLogicalClock expired, HybridLogicalClock stamp, bool knowsDeletes, Guid[] open)
    {
        var copy = LwwValue<byte[]>.Create(GCounterState(("elsewhere", 8)), stamp);
        var page = new CopyBatch(1);
        page.Add(home.Key, copy, new()
        {
            Entries = [], Version = new(), DeletesUnknownUpTo = knowsDeletes ? HybridLogicalClock.Zero : stamp, DeletesUnderRows = new() { [home.Key] = expired },
            Kinds = new() { [home.Key] = LatticeMergeMode.GCounter }, OpenChanges = new() { [home.Key] = open },
        });
        await page.SendAsync(rows => home.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        await home.Leaf.Grain.UnmarkSlotsMovedAwayAsync(SlotOf(home), ConsolidationVirtualShardCount);
        home.Leaf.Map = RoutedToShard(home.Key, 0);
    }

    /// <summary>
    /// A counter with an expiry was deleted, and the slot has moved with the delete. The leaf reads on and finds the counter's record once more behind the delete. What is added to the key after that does not expire, also not
    /// after an opening. A leaf of an older build stores and sends such a delete with the counter's expiry.
    /// </summary>
    [Test]
    public Task What_is_added_after_a_delete_has_not_the_expiry_of_the_counter_that_was_deleted([Values] bool hasPassed, [Values] bool isSentByOlderBuild) => OneTurnAtATimeAsync(async () =>
    {
        var (it, at) = await NewOwnerAsync();
        var (expiry, deleted) = (hasPassed ? PassedExpiry : DateTime.UtcNow.AddHours(1).Ticks, Later(at, 2));

        await SendAsync(new LwwEntry(it.Key, LwwValue<byte[]>.Tombstone(deleted) with { ExpiresAtTicks = isSentByOlderBuild ? expiry : 0 }, null), it, saysDeletes: false);
        if (!isSentByOlderBuild)
        {
            // As the leaf applies it when it reads on.
            ((ILeafProjection)it.Leaf.Grain).Apply(new()
            {
                TreeId = MaterialiserTreeId, Key = it.Key, ShardIndex = 1, Kind = MutationKind.Set, Delta = GCounterDeltaBytes("i", 128), Mode = LatticeMergeMode.GCounter,
                Timestamp = Later(at, 1), ExpiresAtTicks = expiry, KnowsDeletes = true,
            });
            Assert.That(it.Leaf.Grain.EntriesForTest[it.Key].IsTombstone, Is.True, "precondition: the delete is newer");
        }

        await it.Leaf.Grain.DriveStarvedCheckpointAsync();
        await it.Leaf.Grain.CaptureSnapshotAsync();
        await it.Leaf.Grain.DriveStarvedCheckpointAsync();

        await it.WriteAsync(it.Key, 32);

        await ShowsWithoutExpiryAsync(it, 32);
    });

    /// <summary>The same in a backup that starts from rows which a leaf of an older build has stored: what a batch adds after the delete does not expire.</summary>
    [Test]
    public void A_batchs_change_in_a_backup_has_not_the_expiry_that_an_older_build_left_on_a_delete([Values] bool endIsInLog)
    {
        const string key = "k";
        var (batch, deleted) = (Guid.NewGuid(), new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.Ticks });
        var folder = new SnapshotProjectionFolder(MaterialiserTreeId, new()) { Shard = 0 };
        folder.SeedRow(key, LwwValue<byte[]>.Tombstone(deleted) with { ExpiresAtTicks = PassedExpiry });
        folder.Apply(new()
        {
            TreeId = MaterialiserTreeId, Key = key, Kind = MutationKind.Set, IsPrepared = true, TransactionId = batch, Value = GCounterState(("r2", 2)), Delta = GCounterDeltaBytes("r2", 2), Mode = LatticeMergeMode.GCounter,
            Timestamp = Later(deleted, 1), BuildsOnDelete = deleted,
        });
        if (endIsInLog)
            folder.Apply(new() { TreeId = MaterialiserTreeId, Key = "0", Kind = MutationKind.TxCommit, TransactionId = batch, Timestamp = Later(deleted, 2) });
        else
            folder.ResolvePendingAgainst(new Dictionary<Guid, TxStatus> { [batch] = TxStatus.Committed }, null);

        var row = folder.Entries[key];
        Assert.That((row.IsTombstone, row.ExpiresAtTicks), Is.EqualTo((false, 0L)));
    }

    /// <summary>
    /// A tree that declares a counter, in two clusters. One reads the delete first and the other the change it deleted: both hold the same row, and their digests agree. Where a silo of an older build has left the expiry on the
    /// delete they do not agree, until a repair has sent the rows over. Both then have that expiry, and what is added after it does not expire.
    /// </summary>
    [Test]
    public Task Two_clusters_agree_on_a_delete_whichever_they_read_first([Values] bool isOneOfAnOlderBuild) => OneTurnAtATimeAsync(async () =>
    {
        var at = new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.AddMinutes(-1).Ticks };
        var (one, other) = (await ClusterAsync("east"), await ClusterAsync("west"));
        var change = new LatticeMutation { TreeId = MaterialiserTreeId, Key = one.Key, Kind = MutationKind.Set, Delta = GCounterDeltaBytes("i", 128), Mode = LatticeMergeMode.GCounter, Timestamp = Later(at, 1), ExpiresAtTicks = PassedExpiry };
        var delete = new LatticeMutation { TreeId = MaterialiserTreeId, Key = one.Key, Kind = MutationKind.Delete, IsTombstone = true, Timestamp = Later(at, 2) };
        Read(one, change, delete);
        Read(other, delete, change);
        if (isOneOfAnOlderBuild)
        {
            await RepairAsync(other, LwwValue<byte[]>.Tombstone(delete.Timestamp) with { ExpiresAtTicks = PassedExpiry });
            Assert.That(await DigestAsync(one), Is.Not.EqualTo(await DigestAsync(other)), "precondition: the older build has the expiry");
            var (its, theirs) = (RowOf(one), RowOf(other));
            await RepairAsync(one, theirs);
            await RepairAsync(other, its);
        }

        Assert.That((RowOf(one).IsTombstone, RowOf(one).ExpiresAtTicks, await DigestAsync(one)), Is.EqualTo((true, RowOf(other).ExpiresAtTicks, await DigestAsync(other))));

        await one.WriteAsync(one.Key, 32);
        await OpenOnceMoreAsync(one);
        Assert.That((await one.ReadAsync(one.Key), RowOf(one).ExpiresAtTicks), Is.EqualTo((32, 0L)), "added after the delete");

        static async Task<DeletedBatchLeaf> ClusterAsync(string id)
        {
            var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 1) { ClusterId = id };
            await it.Leaf.ActivateAsync();
            return it;
        }

        static void Read(DeletedBatchLeaf it, params LatticeMutation[] records) => Array.ForEach(records, record => ((ILeafProjection)it.Leaf.Grain).Apply(record));
        static LwwValue<byte[]> RowOf(DeletedBatchLeaf it) => it.Leaf.Grain.EntriesForTest[it.Key];
        static Task RepairAsync(DeletedBatchLeaf it, LwwValue<byte[]> row) => it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row });
        static async Task<string> DigestAsync(DeletedBatchLeaf it) => Convert.ToHexString((await it.Leaf.Grain.GetProjectionDigestAsync()).Hash);
    });
}
