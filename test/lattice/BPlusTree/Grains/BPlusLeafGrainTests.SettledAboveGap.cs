using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6979. A log partition shows a reader nothing at or above an append that is still
/// open, although later appends are stored and acknowledged. A leaf that opens then has to
/// hold what it owns above that append, and must never count as read what the append may
/// still land below.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// Every kind of record lies above the open append of partition 0: a write over an older
    /// one, a delete, a range delete of a key of partition 1, and the prepare of a saga whose
    /// commit is readable in partition 1, which is read last and so applies it in place.
    /// </summary>
    [Test]
    public async Task Opening_leaf_holds_what_is_stored_above_an_open_append_and_does_not_count_it_as_read(
        [Values] bool firstRecord, [Values(1, int.MaxValue)] int recordsPerPage)
    {
        var (written, deleted, prepared, late) = (DeferredWorkKey(0), DeferredWorkKey(0, 1), DeferredWorkKey(0, 2), DeferredWorkKey(0, 3));
        var (ranged, other) = (DeferredWorkKey(1), DeferredWorkKey(1, 1));
        var saga = Guid.NewGuid();
        var open = firstRecord ? 0L : 3L;
        var leaf = new DeferredWorkLeaf();
        var log = leaf.Wal[0];
        log.HoldOpen(open);
        log.GrowTo(open + 4, o => (o - open) switch
        {
            1 => BuildCommittedSet(written, DeferredWorkValue("new"), hlcPhysical: 200),
            2 => BuildDelete(deleted, hlcPhysical: 210, treeId: MaterialiserTreeId),
            3 => BuildDeleteRange(ranged, ranged + "\0", hlcPhysical: 300, treeId: MaterialiserTreeId),
            4 => BuildPreparedSet(saga, prepared, DeferredWorkValue("saga"), hlcPhysical: 220),
            _ => BuildCommittedSet(o == 1 ? written : deleted, DeferredWorkValue("old"), hlcPhysical: 100),
        });
        log.MaxRecordsPerSlice = recordsPerPage;
        leaf.Wal[1].GrowTo(6, o => o switch
        {
            1 => BuildCommittedSet(ranged, DeferredWorkValue("old"), hlcPhysical: 100),
            6 => BuildTerminal(saga, committed: true),
            _ => BuildCommittedSet(other, DeferredWorkValue("other"), hlcPhysical: 100 + o),
        });

        await leaf.ActivateAsync();

        await AssertValuesAsync("behind the open append");
        Assert.That(leaf.Grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(open - 1), "the open append is still to be read");

        await leaf.RestartAsync(cleanly: true);
        await AssertValuesAsync("after a restart behind it");
        Assert.That(leaf.Row.ProjectionCheckpointOffsetsByPartition?[0] ?? -1, Is.LessThan(open), "nor does the saved checkpoint pass it");

        log.Land(open, BuildCommittedSet(late, DeferredWorkValue("late"), hlcPhysical: 150));
        await leaf.Grain.DriveStarvedCheckpointAsync();
        await AssertValuesAsync("once it has landed");
        Assert.That(await leaf.Grain.GetAsync(late), Is.EqualTo(DeferredWorkValue("late")));
        Assert.That(leaf.Grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(log.NewestOffset));

        async Task AssertValuesAsync(string when)
        {
            var found = new List<string>();
            foreach (var key in new[] { written, deleted, prepared, ranged, other })
                found.Add(await leaf.Grain.GetAsync(key) is { } value ? System.Text.Encoding.UTF8.GetString(value) : "absent");
            Assert.That(string.Join(' ', found), Is.EqualTo("new absent saga absent other"), when);
        }
    }

    /// <summary>
    /// Load shedding, which one slow or failed append starts, defers the timer's other reads. It
    /// must not defer this one: until then the leaf answers without an acknowledged write.
    /// </summary>
    [Test]
    public async Task Timer_reads_an_append_that_landed_after_the_leaf_opened_also_while_the_storage_sheds_load()
    {
        var key = DeferredWorkKey(0);
        var leaf = new DeferredWorkLeaf();
        var log = leaf.Wal[0];
        log.HoldOpen(0);
        log.GrowTo(0);
        await leaf.ActivateAsync();
        var shedding = new SheddingGate();
        leaf.Grain.UseEstateLoadSheddingForTest(shedding);
        log.Land(0, BuildCommittedSet(key, DeferredWorkValue("late")));

        await leaf.Grain.OnCoverageLagTimerFireAsync(CancellationToken.None);

        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue("late")));
        Assert.That(shedding.Asks, Is.Empty);

        log.GrowTo(1, _ => BuildCommittedSet(key, DeferredWorkValue("later"), hlcPhysical: 900));
        await leaf.Grain.DispatchTimerDriveAsync(leaf.Wal.Length, BPlusLeafGrain.StalledDriveArm, cutFirst: true);

        Assert.That(shedding.Asks, Has.Count.EqualTo(1), "a leaf that owes no such read asks");
        Assert.That(leaf.Grain.GetCurrentCheckpointForPartition(0), Is.Zero, "and waits");
    }

    /// <summary>
    /// The append is stored after the leaf has opened, and is the only record the leaf owns in
    /// that partition. Its caller may still be told that it succeeded, so the timer reads it.
    /// </summary>
    [Test]
    public async Task Timer_reads_an_append_that_landed_after_the_leaf_opened_where_the_leaf_has_no_row_and_no_checkpoint()
    {
        var key = DeferredWorkKey(0);
        var leaf = new DeferredWorkLeaf();
        leaf.Wal[0].HoldOpen(0);
        leaf.Wal[0].GrowTo(0);
        await leaf.ActivateAsync();
        Assert.That(leaf.Grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(-1), "precondition");
        leaf.Wal[0].Coordinator.ClearReceivedCalls();

        await leaf.Grain.OnCoverageLagTimerFireAsync(CancellationToken.None);
        Assert.That(ReadsOfPartition0(), Is.Zero, "nothing is readable yet");

        leaf.Wal[0].Land(0, BuildCommittedSet(key, DeferredWorkValue("late")));
        await leaf.Grain.OnCoverageLagTimerFireAsync(CancellationToken.None);

        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue("late")));

        leaf.Wal[0].Coordinator.ClearReceivedCalls();
        await leaf.Grain.OnCoverageLagTimerFireAsync(CancellationToken.None);
        Assert.That(ReadsOfPartition0(), Is.Zero, "and it is read once");

        int ReadsOfPartition0() => leaf.Wal[0].Coordinator.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(ILeafReplayCoordinatorGrain.ReadSliceAsync));
    }

    /// <summary>
    /// Issue #7097. An append of the leaf's own, open when it opens, is stored afterwards, and its caller
    /// told so. A call that decides by what the leaf holds must then see it, also while an append below it
    /// stays open.
    /// </summary>
    [Test]
    public async Task Call_that_decides_by_what_the_leaf_holds_sees_an_append_that_landed_after_it_opened(
        [Values("delete", "range delete", "get or set", "absent keys only", "old version", "old value")] string call,
        [Values] bool gapStaysOpen)
    {
        var key = DeferredWorkKey(0);
        var isInLog = call.StartsWith("old", StringComparison.Ordinal);
        var leaf = LeafThatOwesARead(gapStaysOpen, isInLog ? key : DeferredWorkKey(0, 1));
        await leaf.ActivateAsync();
        var version = (await leaf.Grain.GetWithVersionAsync(key)).Version;
        leaf.Wal[0].Land(3, BuildCommittedSet(key, ScoredJson(1), hlcPhysical: 200));
        leaf.Wal[0].Coordinator.ClearReceivedCalls();

        var second = ScoredJson(10);
        switch (call)
        {
            case "delete": await leaf.Grain.DeleteAsync(key); break;
            case "range delete": await leaf.Grain.DeleteRangeAsync(DeferredWorkKey(0), "z"); break;
            case "get or set": await leaf.Grain.GetOrSetAsync(key, second); break;
            case "old value": await leaf.Grain.SetManyWherePredicateAsync([new(key, second)], ScoreAtLeast(OldScore)); break;
            default: await leaf.Grain.SetIfVersionAsync(key, second, version); break;
        }

        Assert.That(CutsTaken(leaf), Is.EqualTo(gapStaysOpen ? 1 : 0), "it reads above the gap once, and only if there still is one");
        await leaf.Grain.DriveStarvedCheckpointAsync();
        Assert.That(
            await leaf.Grain.GetAsync(key),
            call.EndsWith("delete", StringComparison.Ordinal) ? Is.Null : Is.EqualTo(ScoredJson(1)));
    }

    /// <summary>
    /// A delete of a key the leaf holds reads first as well. The late write can come from a silo with a
    /// faster clock, and would come back after a delete that has not seen its stamp.
    /// </summary>
    [Test]
    public async Task Delete_of_a_key_that_the_leaf_holds_also_removes_what_landed_after_it_opened(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode, [Values] bool range, [Values] bool clockIsAhead)
    {
        var it = new DeletedBatchLeaf(mode, range, rangeIn: 1, readLast: 1) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var late = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await late.OpenAsync();
        var stamp = clockIsAhead
            ? new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.AddMinutes(5).Ticks }
            : HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        using (LatticeHlcOverrideContext.With(stamp))
            await late.WriteAsync(late.Key, 16);
        var record = (await LogOfAsync(late, 1)).Single(record => record.Key == late.Key);
        var log = it.Leaf.Wal[1];
        var open = log.NewestOffset + 1;
        log.HoldOpen(open);
        log.GrowTo(open);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        log.Land(open, record);

        await it.DeleteAsync();

        await it.Leaf.Grain.DriveStarvedCheckpointAsync();
        Assert.That(await it.Leaf.Grain.GetAsync(it.Key), Is.Null);
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That(await it.Leaf.Grain.GetAsync(it.Key), Is.Null, "after it opened again");
    }

    /// <summary>A batch judges its condition by the rows it reads here, in a grain of its own.</summary>
    [Test]
    public async Task Rows_that_a_batch_judges_its_condition_by_include_what_landed_after_the_leaf_opened()
    {
        var key = DeferredWorkKey(0);
        var leaf = LeafThatOwesARead(gapStaysOpen: true, key);
        await leaf.ActivateAsync();
        leaf.Wal[0].Land(3, BuildCommittedSet(key, ScoredJson(1), hlcPhysical: 200));

        var rows = await leaf.Grain.GetRawEntriesAsync([key]);

        Assert.That(rows.Single()!.Value.Value, Is.EqualTo(ScoredJson(1)));
    }

    /// <summary>
    /// Some of these calls hold the leaf's turn. So one waits a limited time and is refused, and the next
    /// are refused at once until the read has ended. None goes ahead without it.
    /// </summary>
    [Test]
    public async Task Call_is_refused_when_what_the_leaf_owes_cannot_be_read_in_time()
    {
        var key = DeferredWorkKey(0);
        var leaf = LeafThatOwesARead(gapStaysOpen: true, DeferredWorkKey(0, 1));
        await leaf.ActivateAsync();
        leaf.Wal[0].Land(3, BuildCommittedSet(key, DeferredWorkValue("acknowledged"), hlcPhysical: 200));
        var held = new TaskCompletionSource<WalSplitCut>();
        leaf.Wal[0].Coordinator.GetReplayCutAsync(Arg.Any<WalAppendStamp>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>())
            .Returns(_ => held.Task);

        leaf.Grain.OwedReadWait = TimeSpan.FromMilliseconds(50);
        Assert.ThrowsAsync<LatticeSaturatedException>(() => leaf.Grain.DeleteAsync(key));
        leaf.Grain.OwedReadWait = Timeout.InfiniteTimeSpan;
        Assert.ThrowsAsync<LatticeSaturatedException>(
            () => leaf.Grain.GetOrSetAsync(key, DeferredWorkValue("second")).WaitAsync(TestPoll.DefaultTimeout), "the next one does not wait");

        held.SetResult(new WalSplitCut(2, ForeignHigh: 3, UnstampedWatermark: -1, HighestStored: 3));
        GetOrSetResult? answer = null;
        await TestPoll.UntilAsync(
            async () =>
            {
                try { answer = await leaf.Grain.GetOrSetAsync(key, DeferredWorkValue("second")); }
                catch (LatticeSaturatedException) { }
                return answer is not null;
            },
            "a call after the read has ended");
        Assert.That(answer!.ExistingValue, Is.EqualTo(DeferredWorkValue("acknowledged")));
    }

    /// <summary>
    /// A merge brings a key back that was deleted here before its slot moved away, and makes its last copy. The
    /// old delete lies above the gap. Applied before the copy arrives, it would keep the copy out.
    /// </summary>
    [Test]
    public async Task Call_is_refused_while_a_merge_into_the_shard_makes_its_last_copy(
        [Values(LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter)] LatticeMergeMode mode)
    {
        var it = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        it.Leaf.Map = RoutedToShard(it.Key, 0);
        it.Leaf.Wal[1].HoldOpen(1);
        it.Leaf.Wal[1].GrowTo(1);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        await it.DeleteAsync();
        it.Leaf.Crash();
        it.Leaf.Map = RoutedToShard(it.Key, 1);
        await it.Leaf.ActivateAsync();
        // A new map, as in production: the leaf keeps the one it judged by when it opened.
        var lastCopy = RoutedToShard(it.Key, 1);
        lastCopy.FoldNotes = [new ShardFoldNote(DonorShardIndex: 1, SurvivorShardIndex: 0)];
        it.Leaf.Map = lastCopy;
        var there = new DeletedBatchLeaf(mode, range: false, 0, 1) { Undeclared = true };
        await there.OpenAsync();
        await there.WriteAsync(it.Key, 3);

        Assert.ThrowsAsync<LatticeSaturatedException>(() => it.Leaf.Grain.DeleteAsync(DeferredWorkKey(1, 30)));

        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = there.Leaf.Grain.EntriesForTest[it.Key] }, isCrossShardMigration: true);
        it.Leaf.Map = RoutedToShard(it.Key, 0);
        Assert.That(await it.Leaf.Grain.GetAsync(it.Key), Is.EqualTo(await there.Leaf.Grain.GetAsync(it.Key)));
        await it.Leaf.Grain.DeleteAsync(DeferredWorkKey(1, 30));
        Assert.That(await it.Leaf.Grain.GetAsync(it.Key), Is.EqualTo(await there.Leaf.Grain.GetAsync(it.Key)), "once the map has changed");
    }

    /// <summary>
    /// Beside a silo of an older build a leaf that opens takes the slots it has given away for ones that may be coming back (issue #7131). That is a guess and no merge: once open, it makes the read it owes, and passes over its
    /// old delete of such a key, which would keep the copy out. So it does while a fold that has started has not begun its last copy: deletes and conditional writes go through meanwhile.
    /// </summary>
    [Test]
    public async Task Call_is_not_refused_because_a_slot_that_was_given_away_may_be_coming_back([Values] bool isNoted)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 0, 1) { Undeclared = true };
        it.Leaf.Map = RoutedToShard(it.Key, 0);
        it.Leaf.Wal[1].HoldOpen(1);
        it.Leaf.Wal[1].GrowTo(1);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        await it.DeleteAsync();
        var (slots, count) = SlotInMapOf(it);
        await it.Leaf.Grain.MarkSlotsMovedAwayAsync(slots, count);
        it.Leaf.Crash();
        it.Leaf.Map = RoutedToShard(it.Key, 1);
        await it.Leaf.ActivateAsync();
        it.Leaf.BesideOlderSilo = !isNoted;
        if (isNoted)
        {
            var started = RoutedToShard(it.Key, 1);
            started.FoldNotes = [new ShardFoldNote(DonorShardIndex: 1, SurvivorShardIndex: 0, BeforeLastCopy: true)];
            it.Leaf.Map = started;
        }

        var there = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 0, 1) { Undeclared = true };
        await there.OpenAsync();
        await there.WriteAsync(it.Key, 3);

        await it.Leaf.Grain.DeleteAsync(DeferredWorkKey(1, 30));
        Assert.That((await it.Leaf.Grain.GetOrSetAsync(DeferredWorkKey(1, 31), DeferredWorkValue("first"))).ExistingValue, Is.Null);
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = there.Leaf.Grain.EntriesForTest[it.Key] }, isCrossShardMigration: true);
        await it.Leaf.Grain.UnmarkSlotsMovedAwayAsync(slots, count);

        Assert.That(await it.Leaf.Grain.GetAsync(it.Key), Is.EqualTo(await there.Leaf.Grain.GetAsync(it.Key)));
    }

    [Test]
    public async Task Leaf_that_owes_no_read_asks_its_log_nothing_before_a_delete_or_a_conditional_write()
    {
        var leaf = LeafThatOwesARead(gapStaysOpen: false, DeferredWorkKey(0, 1));
        await leaf.ActivateAsync();
        leaf.Wal[0].Land(3, BuildCommittedSet(DeferredWorkKey(0), DeferredWorkValue("v"), hlcPhysical: 200));
        await leaf.Grain.DriveStarvedCheckpointAsync();
        leaf.Wal[0].Coordinator.ClearReceivedCalls();

        await leaf.Grain.DeleteAsync(DeferredWorkKey(0, 2));
        await leaf.Grain.DeleteRangeAsync("y", "z");
        await leaf.Grain.GetOrSetAsync(DeferredWorkKey(0, 3), DeferredWorkValue("v"));

        Assert.That(leaf.Wal[0].Coordinator.ReceivedCalls(), Is.Empty);
    }

    private const int OldScore = 9;

    /// <summary>Partition 0 holds a value of <paramref name="first"/> at 1. The append at 3 is open, and the one at 2 may be.</summary>
    private static DeferredWorkLeaf LeafThatOwesARead(bool gapStaysOpen, string first)
    {
        var leaf = new DeferredWorkLeaf();
        leaf.Wal[0].HoldOpen(3);
        if (gapStaysOpen)
            leaf.Wal[0].HoldOpen(2);
        leaf.Wal[0].GrowTo(3, o => BuildCommittedSet(o == 1 ? first : DeferredWorkKey(0, 9), ScoredJson(OldScore), hlcPhysical: 100));
        return leaf;
    }

    private static int CutsTaken(DeferredWorkLeaf leaf) => leaf.Wal[0].Coordinator.ReceivedCalls()
        .Count(call => call.GetMethodInfo().Name == nameof(ILeafReplayCoordinatorGrain.GetReplayCutAsync));

    /// <summary>A partition without a row or a checkpoint is released to the log's trim, but not while an open append may hold a record of the leaf.</summary>
    [Test]
    public async Task Leaf_holds_the_log_of_a_partition_whose_open_append_may_be_its_own([Values] bool open)
    {
        var leaf = new DeferredWorkLeaf();
        if (open)
        {
            leaf.Wal[0].HoldOpen(0);
            leaf.Wal[0].GrowTo(0);
        }

        leaf.Wal[1].GrowTo(1, _ => BuildCommittedSet(DeferredWorkKey(1), DeferredWorkValue("v")));
        IReadOnlyList<MaterialiserPinReport>? pins = null;
        leaf.Reporter.FlushDurableMaterialiserFrontierAsync(
            Arg.Any<string>(), Arg.Do<IReadOnlyList<MaterialiserPinReport>>(reports => pins = reports), Arg.Any<CancellationToken>()).Returns(true);
        await leaf.ActivateAsync();

        await leaf.Grain.FlushDurableMaterialiserFrontierAsync();

        Assert.That(pins![0].Frontier == HybridLogicalClock.Zero, Is.EqualTo(open));
    }

    /// <summary>During a rolling upgrade the coordinator may run on a silo without the new call, or the log shard on one without the new field.</summary>
    [Test]
    public async Task Opening_leaf_reads_to_the_head_when_an_older_silo_answers([Values] bool coordinatorIsOlder)
    {
        var leaf = new DeferredWorkLeaf();
        leaf.Wal[0].HoldOpen(2);
        leaf.Wal[0].GrowTo(3, o => BuildCommittedSet(DeferredWorkKey(0, (int)o), DeferredWorkValue("v")));
        leaf.Wal[0].Coordinator.GetReplayCutAsync(Arg.Any<WalAppendStamp>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>())
            .Returns(_ => coordinatorIsOlder
                ? Task.FromException<WalSplitCut>(new TypeLoadException(WalAppendFenceMethodProbe.UnresolvedAliasPrefix + " \"x\"."))
                : Task.FromResult(new WalSplitCut(2, ForeignHigh: 3, UnstampedWatermark: -1)));

        await leaf.ActivateAsync();

        Assert.That(await leaf.Grain.GetAsync(DeferredWorkKey(0, 1)), Is.EqualTo(DeferredWorkValue("v")));
        Assert.That(leaf.Wal[0].Shard.ReceivedCalls().Select(c => c.GetMethodInfo().Name), Has.None.EqualTo(nameof(IWalShardGrain.ReadSettledAsync)));
    }

    /// <summary>The log shard names its highest stored offset, and then moves to a silo that does not know the read above the gap.</summary>
    [Test]
    public async Task Leaf_opens_and_still_owes_the_read_when_the_log_shard_moves_to_an_older_silo()
    {
        var (readable, acknowledged) = (DeferredWorkKey(0, 1), DeferredWorkKey(0));
        var leaf = LeafThatOwesARead(gapStaysOpen: true, readable);
        leaf.Wal[0].Land(3, BuildCommittedSet(acknowledged, ScoredJson(1), hlcPhysical: 200));
        var isOlder = true;
        leaf.Wal[0].Shard.When(shard => shard.ReadSettledAsync(
                Arg.Any<long>(), Arg.Any<long>(), Arg.Any<int>(), Arg.Any<WalKeyFilter>(), Arg.Any<CancellationToken>()))
            .Do(_ =>
            {
                if (isOlder)
                    throw new TypeLoadException(WalAppendFenceMethodProbe.UnresolvedAliasPrefix + " \"x\".");
            });

        await leaf.ActivateAsync();

        Assert.That(await leaf.Grain.GetAsync(readable), Is.EqualTo(ScoredJson(OldScore)));
        Assert.That(leaf.Grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(1), "it stays below the open append");
        Assert.ThrowsAsync<LatticeSaturatedException>(
            () => leaf.Grain.GetOrSetAsync(acknowledged, ScoredJson(10)), "it must not decide without the value it has not read");

        isOlder = false;
        Assert.That((await leaf.Grain.GetOrSetAsync(acknowledged, ScoredJson(10))).ExistingValue, Is.EqualTo(ScoredJson(1)));
    }
}
