using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A copy of a counter says what had been deleted under it on the shard it comes from (issues #7049 and #7064), and its
/// record says so too. Without it a leaf cannot tell a deleted amount from one that the copy lacks. The tests in
/// which a copy says nothing, as one of v10.6.0, are in the files on copies next to this one.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static async Task SendAsync(DeletedBatchLeaf from, DeletedBatchLeaf to, bool saysDeletes = true) =>
        await SendAsync((await from.Leaf.Grain.GetRawEntryAsync(from.Key))!.Value, to, saysDeletes);

    private static Task SendAsync(LwwEntry copy, DeletedBatchLeaf to, bool saysDeletes = true) =>
        CopyBatch.SendAsync(saysDeletes ? copy : copy with { DeletedUpTo = null }, rows => to.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));

    private static DeletedBatchLeaf CounterLeaf(LatticeMergeMode mode, bool undeclared, bool range = false, int rangeIn = 1) =>
        new(mode, range, rangeIn, 1) { Undeclared = undeclared };

    [Test]
    public async Task A_counter_that_was_deleted_elsewhere_comes_back_with_only_what_was_added_since(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool undeclared, [Values] bool range,
        [Values] bool changedOnBothShards, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (home, away) = (CounterLeaf(mode, undeclared), CounterLeaf(mode, undeclared, range));
        await home.OpenAsync();
        await away.OpenAsync();
        await home.WriteAsync(home.Key, 8);
        await SendAsync(home, away);
        if (changedOnBothShards)
            await away.WriteAsync(away.Key, 2);
        await away.DeleteAsync();
        await away.WriteAsync(away.Key, 5);

        await SendAsync(away, home);

        Assert.That(await home.ReadAsync(home.Key), Is.EqualTo(5));
        await home.PadAsync();
        Assert.That(await ReadAfterAsync(home, how, home.Key), Is.EqualTo(5));
    }

    /// <summary>
    /// The new copy of a tree that is being resized takes the row beside a batch's change of its own, and the delete
    /// after that (issue #7138).
    /// </summary>
    [Test]
    public async Task A_row_that_a_resize_copies_is_removed_by_a_delete_that_was_on_its_way(
        [Values] bool undeclared, [Values] bool saysDeletes, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (tree, copy) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared), CounterLeaf(LatticeMergeMode.GCounter, undeclared));
        await tree.OpenAsync();
        await copy.OpenAsync();
        await tree.WriteAsync(tree.Key, 8);
        var row = (await tree.Leaf.Grain.GetRawEntryAsync(tree.Key))!.Value;
        await copy.WriteAsync(copy.Key, 2);
        await tree.DeleteAsync();
        var delete = (await tree.Leaf.Grain.GetRawEntryAsync(tree.Key))!.Value;

        foreach (var sent in new[] { saysDeletes ? row : row with { DeletedUpTo = null }, delete })
        {
            using var join = LatticeCrdtJoinMergeContext.BeginScope();
            await CopyBatch.SendAsync([sent], 10, rows => copy.Leaf.Grain.MergeManyAsync(rows));
        }

        // An older silo's row says nothing, and keeps getting a new time.
        int? expected = saysDeletes ? null : 10;
        Assert.That(await copy.ReadAsync(copy.Key), Is.EqualTo(expected));
        await copy.PadAsync();
        Assert.That(await ReadAfterAsync(copy, how, copy.Key), Is.EqualTo(expected));
    }

    [Test]
    public async Task Copied_rows_that_say_nothing_travel_apart_from_those_that_do()
    {
        static LwwEntry Row(string key, long at, bool says) =>
            new(key, LwwValue<byte[]>.Create([1], new() { WallClockTicks = at })) { DeletedUpTo = says ? default(HybridLogicalClock) : null };
        var sent = new List<string>();

        await CopyBatch.SendAsync([Row("a", 1, true), Row("b", 9, false), Row("c", 2, true), Row("d", 3, true), Row("c", 4, true)], 2, rows =>
        {
            var notes = CopyBatch.TakeNotes();
            sent.Add(string.Join(",", rows.Select(row => row.Key + (notes.KnowsDeletesUnder(row.Key, row.Value.Timestamp) ? "" : "?"))));
            return Task.CompletedTask;
        });

        Assert.That(sent, Is.EqualTo(new[] { "a,c", "d,c", "b?" }));
    }

    /// <summary>Nothing was deleted, so every amount of both shards counts, whichever copy comes first.</summary>
    [Test]
    public async Task Copies_that_name_no_delete_count_every_amount_once(
        [Values] bool undeclared, [Values] bool newestFirst, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (from, to) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared), CounterLeaf(LatticeMergeMode.GCounter, undeclared));
        await from.OpenAsync();
        await to.OpenAsync();
        await from.WriteAsync(from.Key, 2);
        var older = (await from.Leaf.Grain.GetRawEntryAsync(from.Key))!.Value;
        await from.WriteAsync(from.Key, 4);
        var newer = (await from.Leaf.Grain.GetRawEntryAsync(from.Key))!.Value;

        await SendAsync(newestFirst ? newer : older, to);
        await to.WriteAsync(to.Key, 8);
        await SendAsync(newestFirst ? older : newer, to);

        Assert.That(await to.ReadAsync(to.Key), Is.EqualTo(14));
        await to.PadAsync();
        Assert.That(await ReadAfterAsync(to, how, to.Key), Is.EqualTo(14));
    }

    /// <summary>
    /// The last copy of a counter holds more than the one before it, but has the same stamp or an older one (issue #7081).
    /// That happens when the old shard's leaf has opened again in between, or its clock is behind.
    /// </summary>
    [Test]
    public async Task The_fuller_of_two_copies_counts_whatever_their_stamps(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool undeclared, [Values(-1, 0)] int lastIsNewerBy,
        [Values] bool changedHere, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (from, to) = (CounterLeaf(mode, undeclared), CounterLeaf(mode, undeclared));
        await from.OpenAsync();
        await to.OpenAsync();
        await from.WriteAsync(from.Key, 2);
        await from.WriteAsync(from.Key, 9);
        var before = (await from.Leaf.Grain.GetRawEntryAsync(from.Key))!.Value;
        await from.WriteAsync(from.Key, 4);
        var last = (await from.Leaf.Grain.GetRawEntryAsync(from.Key))!.Value with { Timestamp = Steps(before.Timestamp with { Counter = 5 }, lastIsNewerBy) };

        await SendAsync(before with { Timestamp = before.Timestamp with { Counter = 5 } }, to);
        if (changedHere)
            await to.WriteAsync(to.Key, 16);
        await SendAsync(last, to);

        var expected = changedHere ? 31 : 15;
        Assert.That(await to.ReadAsync(to.Key), Is.EqualTo(expected));
        await to.PadAsync();
        Assert.That(await ReadAfterAsync(to, how, to.Key), Is.EqualTo(expected));
    }

    /// <summary>Two ordinary values with one stamp: the larger bytes win, whichever comes first, as on every other silo and in every other cluster.</summary>
    [Test]
    public async Task Of_two_copies_of_a_plain_value_with_one_stamp_the_same_one_counts_in_any_order([Values] bool largerFirst)
    {
        var to = CounterLeaf(LatticeMergeMode.LwwRegister, undeclared: true);
        await to.OpenAsync();
        var stamp = HybridLogicalClock.Tick(await to.Leaf.Grain.GetClockAsync());
        foreach (var value in largerFirst ? new byte[] { 9, 2 } : [2, 9])
            await SendAsync(new LwwEntry(to.Key, LwwValue<byte[]>.Create([value], stamp)) { DeletedUpTo = default(HybridLogicalClock) }, to);

        Assert.That(await to.Leaf.Grain.GetAsync(to.Key), Is.EqualTo(new byte[] { 9 }));
    }

    /// <summary>
    /// The two copies stand on both sides of a delete. One of them can come from a silo of v10.6.0, which does not say so.
    /// The leaf that gets that one last has the other's delete to compare it with.
    /// </summary>
    [Test]
    public async Task What_was_deleted_between_two_copies_does_not_count_in_any_order(
        [Values] bool undeclared, [Values] bool newestFirst, [Values] bool olderSaysNothing, [Values] bool changedHere,
        [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (from, to) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared), CounterLeaf(LatticeMergeMode.GCounter, undeclared));
        await from.OpenAsync();
        await to.OpenAsync();
        await from.WriteAsync(from.Key, 2);
        var older = (await from.Leaf.Grain.GetRawEntryAsync(from.Key))!.Value;
        await from.DeleteAsync();
        await from.WriteAsync(from.Key, 4);
        var newer = (await from.Leaf.Grain.GetRawEntryAsync(from.Key))!.Value;

        await SendAsync(newestFirst ? newer : older, to, saysDeletes: newestFirst || !olderSaysNothing);
        if (changedHere && newestFirst)
            await to.WriteAsync(to.Key, 8);
        await SendAsync(newestFirst ? older : newer, to, saysDeletes: !newestFirst || !olderSaysNothing);

        var expected = changedHere && newestFirst ? 12 : 4;
        Assert.That(await to.ReadAsync(to.Key), Is.EqualTo(expected));
        await to.PadAsync();
        Assert.That(await ReadAfterAsync(to, how, to.Key), Is.EqualTo(expected));
    }

    /// <summary>
    /// A range delete has its stamp and is on its way (issue #7053). A copy that is joined before it arrives does not
    /// make the row newer than the delete, also if the delete is only one step newer than what is joined.
    /// </summary>
    [Test]
    public async Task A_copy_that_is_joined_ahead_of_a_range_delete_goes_with_it(
        [Values] bool undeclared, [Values] bool holdsMore, [Values] bool deleteIsOneStepNewer, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var (from, to) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared), CounterLeaf(LatticeMergeMode.GCounter, undeclared, range: true));
        await from.OpenAsync();
        await to.OpenAsync();
        await from.WriteAsync(from.Key, 2);
        await SendAsync(from, to);
        if (holdsMore)
            await from.WriteAsync(from.Key, 4);
        await to.WriteAsync(to.Key, 8);
        var newest = to.Leaf.Grain.EntriesForTest[to.Key].Timestamp;
        var stamp = deleteIsOneStepNewer ? newest with { Counter = newest.Counter + 1 } : HybridLogicalClock.Tick(newest);

        await SendAsync(from, to);
        using (LatticeHlcOverrideContext.With(stamp))
            await to.DeleteAsync();

        Assert.That(await to.ReadAsync(to.Key), Is.Null);
        await to.WriteAsync(to.Key, 3);
        await to.PadAsync();
        Assert.That(await to.ReadAsync(to.Key), Is.EqualTo(3));
        Assert.That(await ReadAfterAsync(to, how, to.Key), Is.EqualTo(3));
    }

    /// <summary>What the leaf writes while a joined copy is being logged is newer than that copy.</summary>
    [Test]
    public async Task The_clock_is_at_or_above_a_joined_copy_before_it_is_logged()
    {
        var (from, to) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared: true), CounterLeaf(LatticeMergeMode.GCounter, undeclared: true));
        await from.OpenAsync();
        await to.OpenAsync();
        await to.WriteAsync(to.Key, 8);
        await from.WriteAsync(from.Key, 2);
        var copy = (await from.Leaf.Grain.GetRawEntryAsync(from.Key))!.Value;
        var ahead = copy with { Timestamp = copy.Timestamp with { WallClockTicks = copy.Timestamp.WallClockTicks + TimeSpan.TicksPerHour } };

        var hold = to.Leaf.Writer!.HoldAppends = new TaskCompletionSource();
        var landing = SendAsync(ahead, to);
        to.Leaf.Writer.HoldAppends = null;
        Assert.That(landing.IsCompleted, Is.False, "precondition: it is being logged");
        Assert.That(await to.Leaf.Grain.GetClockAsync(), Is.GreaterThan(ahead.Timestamp));
        hold.SetResult();
        await landing;

        Assert.That(await to.ReadAsync(to.Key), Is.EqualTo(10));
    }

    /// <summary>
    /// A copy can be read again after its key was deleted here and cleaned up (issue #7078). The delete can be one that an
    /// older build logged, which an opening applies after everything else.
    /// </summary>
    [Test]
    public async Task A_copied_counter_that_was_cleaned_up_stays_deleted_when_the_log_is_read_from_the_start(
        [Values] bool undeclared, [Values] bool range, [Values(0, 1)] int rangeIn, [Values] bool saysDeletes, [Values] bool comesAgain, [Values] bool opensInBetween, [Values] bool byAnOlderBuild)
    {
        var (from, to) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared), CounterLeaf(LatticeMergeMode.GCounter, undeclared, range, rangeIn));
        to.Leaf.CleansUpAfter = TimeSpan.Zero;
        await from.OpenAsync();
        await to.OpenAsync();
        await from.WriteAsync(from.Key, 2);
        await SendAsync(from, to, saysDeletes);
        await to.DeleteAsync();
        await to.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
        Assert.That(to.Leaf.Grain.EntriesForTest.ContainsKey(to.Key), Is.False, "precondition: cleaned up");
        if (opensInBetween)
        {
            // The leaf no longer remembers the delete then, and does not read it again.
            await to.Leaf.Grain.DriveStarvedCheckpointAsync();
            await to.Leaf.Grain.CaptureSnapshotAsync();
            to.Leaf.Crash();
            await to.Leaf.ActivateAsync();
        }

        if (comesAgain)
        {
            await from.DeleteAsync();
            await from.WriteAsync(from.Key, 4);
            await SendAsync(from, to, saysDeletes);
        }
        else
        {
            await to.WriteAsync(to.Key, 4);
        }

        Assert.That(await to.ReadAsync(to.Key), Is.EqualTo(4), "precondition: the open leaf");
        await to.PadAsync();
        var rebuilt = CounterLeaf(LatticeMergeMode.GCounter, undeclared);
        rebuilt.Leaf.EditRow(row => row.ShardIndex = 0);
        for (var partition = 0; partition < 2; partition++)
        {
            foreach (var record in await LogOfAsync(to, partition))
                Log(rebuilt.Leaf, partition, byAnOlderBuild ? record with { DeleteScope = null, MatchedKeys = null } : record);
        }

        await rebuilt.Leaf.ActivateAsync();
        Assert.That(await rebuilt.ReadAsync(to.Key), Is.EqualTo(4), "rebuilt from the whole log");

        var folder = new SnapshotProjectionFolder(MaterialiserTreeId, new CrdtShapeRegistry()) { Shard = 0 };
        var ranges = new List<LatticeMutation>();
        for (var partition = 0; partition < 2; partition++)
        {
            foreach (var record in await LogOfAsync(to, partition))
            {
                if (SnapshotProjectionFolder.IsDeferredKind(record.Kind))
                    ranges.Add(record);
                else
                    folder.Apply(record);
            }
        }

        foreach (var record in ranges)
            folder.Apply(record);
        Assert.That(to.Decode(folder.Entries[to.Key].Value!), Is.EqualTo(4), "in a backup");
    }

    /// <summary>
    /// While its slot is still on its way here, another shard's range delete says nothing about what this shard holds if the copy said what had been deleted
    /// (issue #7054). If it did not, the delete is all there is to go by (issue #7052). Once the slot is here the last copy has come, and it says nothing in either case.
    /// </summary>
    [Test]
    public async Task Another_shards_range_delete_removes_only_a_copy_that_does_not_say_what_was_deleted(
        [Values] bool undeclared, [Values] bool saysDeletes, [Values] bool divided, [Values] bool isHere, [Values("opens from the log", "opens from a snapshot that claims less")] string how)
    {
        var (from, to) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared), CounterLeaf(LatticeMergeMode.GCounter, undeclared));
        await from.OpenAsync();
        await to.OpenAsync();
        await from.WriteAsync(from.Key, 3);
        await SendAsync(from, to, saysDeletes);
        // The leaf knows that it holds a counter.
        await SendAsync(from, to, saysDeletes);
        if (undeclared && !saysDeletes)
            Assert.That(to.Leaf.Grain.CacheForTest.GetMergeMode(to.Key), Is.Null, "precondition: this copy does not say so");
        if (divided)
        {
            var newLeaf = CounterLeaf(LatticeMergeMode.GCounter, undeclared);
            await newLeaf.OpenAsync();
            await to.Leaf.Grain.HandOverAsync(newLeaf.Leaf.Grain, new() { [to.Key] = to.Leaf.Grain.EntriesForTest[to.Key] }, 0);
            to = newLeaf;
        }

        // Shard 2 is merged into this one. Its delete does not list the keys, as of v10.6.0: a listed key that the map still gives to it is not even read here.
        var stamp = HybridLogicalClock.Tick(await to.Leaf.Grain.GetClockAsync()) with { Counter = 100 };
        Log(to.Leaf, 1, BuildDeleteRange(to.RangeStart, to.Neighbour + "\0", stamp.WallClockTicks, treeId: MaterialiserTreeId) with
        {
            Timestamp = stamp, ShardIndex = 2, DeleteScope = isHere ? DeleteScope.NoneOpen : null, MatchedKeys = isHere ? [to.Key] : null,
        });
        await to.PadAsync();
        Assert.That(await to.ReadAsync(to.Key), Is.EqualTo(3), "precondition: the open leaf");
        var map = RoutedToShard(to.Key, isHere ? 0 : 2);
        map.FoldNotes = isHere ? null : [new(2, 0)];

        Assert.That(await ReadAfterAsync(to, how, to.Key, map), isHere || saysDeletes || undeclared ? Is.EqualTo(3) : Is.Null);
    }

    /// <summary>A row that came without a word on its deletes is passed on without one.</summary>
    [Test]
    public async Task A_leaf_does_not_vouch_for_a_copy_that_said_nothing([Values] bool undeclared, [Values] bool saysDeletes)
    {
        var (from, to) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared), CounterLeaf(LatticeMergeMode.GCounter, undeclared));
        await from.OpenAsync();
        await to.OpenAsync();
        await from.WriteAsync(from.Key, 3);
        await SendAsync(from, to, saysDeletes);
        await to.WriteAsync(to.Key, 2);

        var entry = (await to.Leaf.Grain.GetRawEntryAsync(to.Key))!.Value;
        var page = await to.Leaf.Grain.GetDeltaSinceForSlotsAsync(new VersionVector(), [.. Enumerable.Range(0, 64)], 64);

        Assert.That(entry.DeletedUpTo, saysDeletes ? Is.EqualTo(default(HybridLogicalClock)) : Is.Null);
        Assert.That(page.DeletesUnknownUpTo < entry.Timestamp, Is.EqualTo(saysDeletes));
    }

    /// <summary>
    /// In a tree without a declared kind the sender says that the row is a counter. Bytes that are none are not joined, and
    /// the newer of the two stays, as for any other value.
    /// </summary>
    [Test]
    public async Task A_copied_counter_that_meets_a_plain_value_is_not_joined_with_it([Values] bool copyIsNewer)
    {
        var (from, to) = (CounterLeaf(LatticeMergeMode.GCounter, undeclared: true), CounterLeaf(LatticeMergeMode.GCounter, undeclared: true));
        await from.OpenAsync();
        await to.OpenAsync();
        if (copyIsNewer)
            await to.Leaf.Grain.MergeManyAsync(new() { [to.Key] = LwwValue<byte[]>.Create([255, 254], HybridLogicalClock.Tick(default)) }, isCrossShardMigration: true);
        await from.WriteAsync(from.Key, 3);
        if (!copyIsNewer)
            await to.Leaf.Grain.MergeManyAsync(new() { [to.Key] = LwwValue<byte[]>.Create([255, 254], HybridLogicalClock.Tick(await from.Leaf.Grain.GetClockAsync())) }, isCrossShardMigration: true);

        await SendAsync(from, to);

        if (copyIsNewer)
            Assert.That(await to.ReadAsync(to.Key), Is.EqualTo(3));
        else
            Assert.That(await to.Leaf.Grain.GetAsync(to.Key), Is.EqualTo(new byte[] { 255, 254 }));
        Assert.That(to.Leaf.Grain.CacheForTest.GetMergeMode(to.Key), Is.EqualTo(copyIsNewer ? LatticeMergeMode.GCounter : (LatticeMergeMode?)null));
    }

    /// <summary>A write on the new shard after the move can have a lower stamp than a delete on the old one, if a clock is behind.</summary>
    [Test]
    public async Task A_plain_value_written_after_the_move_stays_whatever_delete_the_last_copy_names()
    {
        var (from, to) = (CounterLeaf(LatticeMergeMode.LwwRegister, undeclared: true), CounterLeaf(LatticeMergeMode.LwwRegister, undeclared: true));
        await from.OpenAsync();
        await to.OpenAsync();
        await to.WriteAsync(to.Key, 7);
        await from.WriteAsync(from.Key, 1);
        await from.DeleteAsync();
        await from.Leaf.Grain.MergeManyAsync(new() { [from.Key] = LwwValue<byte[]>.Create([2], HybridLogicalClock.Tick(await from.Leaf.Grain.GetClockAsync())) });
        var copy = (await from.Leaf.Grain.GetRawEntryAsync(from.Key))!.Value;

        await SendAsync(copy with { DeletedUpTo = copy.Timestamp with { WallClockTicks = copy.Timestamp.WallClockTicks - 1 } }, to);

        Assert.That(await to.Leaf.Grain.GetAsync(to.Key), Is.EqualTo(new byte[] { 7 }));
    }

    [Test]
    public void A_batch_of_copies_keeps_its_notes_within_the_limit_and_says_nothing_twice()
    {
        var row = LwwValue<byte[]>.Create([1], new() { WallClockTicks = 20 });
        var batch = new CopyBatch(4);
        var page = new StateDelta
        {
            Entries = [], Version = new(), DeletesUnknownUpTo = new() { WallClockTicks = 5 },
            DeletesUnderRows = new() { ["a"] = new() { WallClockTicks = 10 } }, Kinds = new() { ["a"] = LatticeMergeMode.GCounter },
        };
        batch.Add("a", row, page);
        batch.Add("b", LwwValue<byte[]>.Create([1], new() { WallClockTicks = 4 }), page);
        SplitTransferScope.Notes sent = default;
        batch.SendAsync(_ => { sent = CopyBatch.TakeNotes(); return Task.CompletedTask; }).GetAwaiter().GetResult();

        Assert.That(sent.KnowsDeletesUnder("a", row.Timestamp), Is.True);
        Assert.That(sent.KnowsDeletesUnder("b", new() { WallClockTicks = 4 }), Is.False, "the leaf does not know");
        Assert.That((sent.DeleteUnder("a"), sent.DeleteUnder("b"), sent.KindOf("a")), Is.EqualTo((new HybridLogicalClock { WallClockTicks = 10 }, (HybridLogicalClock?)null, (LatticeMergeMode?)LatticeMergeMode.GCounter)));
        Assert.That(batch.Rows, Is.Empty);

        batch.Add("b", row, page);
        batch.SendAsync(_ => { sent = CopyBatch.TakeNotes(); return Task.CompletedTask; }).GetAwaiter().GetResult();
        Assert.That((sent.DeletesUnderRows, sent.Kinds, CopyBatch.TakeNotes().DeletesUnknownUpTo), Is.EqualTo((default(Dictionary<string, HybridLogicalClock>), default(Dictionary<string, LatticeMergeMode>), default(HybridLogicalClock?))));

        var longKey = new string('k', 1 << 20);
        for (var i = 0; i < 9 && !batch.IsFull(100); i++)
            batch.Add(longKey + i, row, page with { DeletesUnderRows = new() { [longKey + i] = new() { WallClockTicks = 10 } } });
        Assert.That(batch.Rows, Has.Count.LessThan(9), "it is sent before the notes get too large for a message's header");
    }

    /// <summary>
    /// One call can carry rows of a v10.6.0 leaf, which says nothing of them, and of one of this build. Each is taken for what it is, also if there are hundreds, and after the call has been
    /// divided among leaves.
    /// </summary>
    [Test]
    public async Task Silent_rows_and_others_in_one_call_are_told_apart([Values(1, 400)] int count, [Values] bool isPage)
    {
        HybridLogicalClock at = new() { WallClockTicks = 1_000 }, delete = new() { WallClockTicks = 500 };
        var silent = Enumerable.Range(0, count).ToDictionary(static i => $"s{i}", i => LwwValue<byte[]>.Create([1], at with { WallClockTicks = 2_000 + i }));
        var ours = LwwValue<byte[]>.Create([2], at);
        var batch = new CopyBatch(count + 1);
        if (isPage)
        {
            batch.Add("ours", ours, new() { Entries = [], Version = new(), DeletesUnknownUpTo = default(HybridLogicalClock), DeletesUnderRows = new() { ["ours"] = delete }, OpenChanges = [] });
            foreach (var (key, row) in silent)
                batch.Add(key, row, new() { Entries = silent, Version = new() });
        }
        else
        {
            batch.Add(new LwwEntry("ours", ours) { DeletedUpTo = delete, OpenChanges = [] });
            foreach (var (key, row) in silent)
                batch.Add(new LwwEntry(key, row) { OpenChangesPreparedAt = null });
        }

        SplitTransferScope.Notes notes = default;
        await batch.SendAsync(_ =>
        {
            notes = CopyBatch.TakeNotes();
            return Task.CompletedTask;
        });
        foreach (var part in new[] { notes, notes.For(new() { ["ours"] = ours, ["s0"] = silent["s0"] }) })
        {
            Assert.That((part.IsSilent("ours"), part.KnowsDeletesUnder("ours", at), part.DeleteUnder("ours"), part.SaysWhatIsOpen("ours")), Is.EqualTo((false, true, (HybridLogicalClock?)delete, true)));
            Assert.That((part.IsSilent("s0"), part.KnowsDeletesUnder("s0", silent["s0"].Timestamp), part.SaysWhatIsOpen("s0")), Is.EqualTo((true, false, false)));
        }

        Assert.That(notes.Silent, Is.EquivalentTo(silent.Keys));
        Assert.That(new LwwEntry("k", ours).OpenChangesPreparedAt, Is.Not.Null, "an entry of this build says that it does not know");
    }

    /// <summary>A page of an older build says nothing. One row for which the leaf speaks must not make it look as if the others had said that they have no open batch.</summary>
    [Test]
    public void Copies_that_do_not_say_what_is_open_are_told_apart_from_those_that_do([Values] bool silentFirst)
    {
        var row = LwwValue<byte[]>.Create([1], new() { WallClockTicks = 20 });
        var silent = new StateDelta { Entries = [], Version = new() };
        var open = new[] { Guid.NewGuid() };
        var speaks = silent with { OpenChanges = new() { ["b"] = open } };
        var batch = new CopyBatch(4);
        SplitTransferScope.Notes Send()
        {
            SplitTransferScope.Notes sent = default;
            batch.SendAsync(_ => { sent = CopyBatch.TakeNotes(); return Task.CompletedTask; }).GetAwaiter().GetResult();
            return sent;
        }

        foreach (var (key, page) in silentFirst ? new[] { ("a", silent), ("b", speaks), ("c", speaks) } : [("c", speaks), ("b", speaks), ("a", silent)])
            batch.Add(key, row, page);
        Assert.That(Send().OpenChanges, Is.EquivalentTo(new Dictionary<string, Guid[]?> { ["a"] = null, ["b"] = open }));

        batch.Add("a", row, silent);
        Assert.That(Send().OpenChanges, Is.Null, "none has said anything");
    }
}
