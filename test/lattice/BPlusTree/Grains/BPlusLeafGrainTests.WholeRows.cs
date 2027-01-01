using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Serialization;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7080: a leaf born by a division that opens again before its first snapshot. It starts to read the
/// log where the old leaf had stopped, reads the last changes of a counter there, and then the whole counter
/// as the division handed it over, with the stamp of the last change.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const string WholeRowKey = "m06";

    /// <summary>
    /// An increase whose caller was answered by an earlier activation of the old leaf. The present one opened
    /// while it was being logged, so it holds the increase only if it reads the log after this.
    /// </summary>
    private const string LandsLate = "an older increase lands";

    /// <summary>The same, by a silo whose clock is ahead: it is newer than all the present activation stamps.</summary>
    private const string LandsNewer = "a newer increase lands";
    private static readonly string[] WholeRowSteps = ["a adds", "m adds", "z adds", "deleted", "deleted with a range", LandsLate, LandsNewer, "a batch stores", "stored whole"];
    private static readonly string[] WholeRowDeclaredSteps = ["a adds", "m adds", "z adds", "a batch adds", LandsLate, LandsNewer, "stored whole"];

    /// <summary>
    /// An increase stamped above a plain value that is stored later hides it, with a division or without. A delete that is
    /// made later removes what it has to all the same (issue #7082).
    /// </summary>
    private static bool IsStampedAboveALaterWrite(string[] story) => story.Contains(LandsNewer) && (story.Contains("a batch stores") || story.Contains("stored whole"));

    /// <summary>Every order of three steps, with the old leaf's read position after each of them.</summary>
    [Test]
    public async Task Counter_a_division_hands_over_keeps_its_amounts_when_the_new_leaf_reads_the_log(
        [Values] bool declared, [Range(0, 3)] int stepsReadBefore, [Values] bool increasedAfter, [Values] bool readsOn)
    {
        var steps = declared ? WholeRowDeclaredSteps : WholeRowSteps;
        var (wrong, read, startedBetween) = (new List<string>(), 0, 0);
        for (var order = 0; order < steps.Length * steps.Length * steps.Length; order++)
        {
            string[] story = [steps[order % steps.Length], steps[order / steps.Length % steps.Length], steps[order / steps.Length / steps.Length]];
            if (IsStampedAboveALaterWrite(story))
                continue;
            var pair = new DividingPair(mode: declared ? LatticeMergeMode.GCounter : null);
            var committed = new HashSet<Guid>();
            foreach (var registry in new[] { pair.Donor.Registry, pair.Born.Registry })
            {
                registry.GetStatusAsync(Arg.Any<Guid>()).Returns(c => Task.FromResult(committed.Contains(c.ArgAt<Guid>(0)) ? TxStatus.Committed : TxStatus.InFlight));
                registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(c => Task.FromResult(committed.Contains(c.ArgAt<Guid>(0)) ? TxStatus.Committed : TxStatus.InFlight));
            }

            pair.Donor.EditRow(row => row.ShardIndex = 0);
            await pair.Donor.ActivateAsync();
            await pair.Born.ActivateAsync();
            for (var i = 0; i < 6; i++)
                await pair.Donor.Grain.SetAsync($"m{i:D2}", DeferredWorkValue("neighbour"));
            var amounts = new Dictionary<string, long>();
            long landedAfterDelete = 0;
            long? storedWithBatch = null;
            var older = await pair.Donor.Grain.GetClockAsync();
            for (var step = 0; step < 3; step++)
            {
                if (step == stepsReadBefore)
                    await pair.Donor.RestartAsync(cleanly: true);
                await TakeAsync(pair.Donor, story[step], 1L << step);
            }

            if (stepsReadBefore == 3)
                await pair.Donor.RestartAsync(cleanly: true);
            await pair.DivideAsync();
            Assert.That(string.CompareOrdinal(WholeRowKey, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: the counter has moved");
            if (increasedAfter)
                await TakeAsync(pair.Born, "z adds", 8);

            // One that overlaps a delete, or that a batch did not know when it stored the whole counter as a plain value, may count or not.
            var want = new[] { 0, landedAfterDelete, storedWithBatch is { } known ? amounts.GetValueOrDefault("x") - known : 0 }.Distinct()
                .Select(late => amounts.Values.Sum() - late).Select(sum => sum == 0 ? "none" : sum.ToString()).ToArray();
            var partition = WalPartitionHash.Compute(WholeRowKey, DeferredWorkPartitions);
            if (pair.Born.Row.BirthReadPositions?[partition] is { } born and >= 0 && stepsReadBefore is 1 or 2)
                startedBetween++;
            if (!story.Contains(LandsLate) && !story.Contains(LandsNewer))
                await NoteAsync("as it was handed over");
            if (readsOn)
            {
                await pair.Born.Grain.DriveStarvedCheckpointAsync();
                await NoteAsync("after the open leaf has read on");
            }

            for (var opening = 1; opening <= 2; opening++)
            {
                await pair.ReopenBornAsync();
                await NoteAsync($"after opening {opening}");
            }

            var folder = await FoldFromBirthAsync(pair);
            Note("folded from the log", folder.Entries.TryGetValue(WholeRowKey, out var row) && !row.IsTombstone ? row.Value : null);

            async Task NoteAsync(string when) => Note(when, await pair.Born.Grain.GetAsync(WholeRowKey));

            void Note(string when, byte[]? value)
            {
                read++;
                var shown = value is null ? "none" : ((GCounter)CrdtShape.ForGCounter().DeserializeState(value)).Value.ToString();
                if (!want.Contains(shown))
                    wrong.Add($"{string.Join(", ", story)}: {when} {shown}, not {string.Join(" or ", want)}");
            }

            // An increase that was being logged beside the delete, or is stamped above it, can outlive it.
            void ClearDeleted()
            {
                var kept = amounts.GetValueOrDefault("x");
                amounts.Clear();
                if (kept > 0)
                    amounts["x"] = kept;
                landedAfterDelete = kept;
            }

            async Task TakeAsync(DeferredWorkLeaf leaf, string step, long amount)
            {
                switch (step)
                {
                    case LandsLate or LandsNewer:
                        amounts["x"] = amounts.GetValueOrDefault("x") + amount;
                        if (story.Any(s => s.StartsWith("deleted", StringComparison.Ordinal) || s == "stored whole"))
                            landedAfterDelete = amounts["x"];
                        var total = amounts["x"];
                        var log = leaf.Wal[WalPartitionHash.Compute(WholeRowKey, DeferredWorkPartitions)];
                        log.GrowTo(Math.Max(1, log.NewestOffset + 1), _ => new()
                        {
                            TreeId = MaterialiserTreeId, Kind = MutationKind.Set, Key = WholeRowKey, Mode = LatticeMergeMode.GCounter,
                            Delta = GCounterDeltaBytes("x", total), KnowsDeletes = true,
                            Timestamp = step == LandsLate ? older with { Counter = older.Counter + (int)amount }
                                : older with { WallClockTicks = older.WallClockTicks + TimeSpan.TicksPerMinute + amount },
                        });
                        break;
                    case "deleted":
                        await leaf.Grain.DeleteAsync(WholeRowKey);
                        ClearDeleted();
                        break;
                    case "deleted with a range":
                        await leaf.Grain.DeleteRangeAsync(OtherPartitionStart(), WholeRowKey + "\0");
                        ClearDeleted();
                        break;
                    case "stored whole":
                        await leaf.Grain.SetAsync(WholeRowKey, GCounterState(("w", amount)));
                        ClearDeleted();
                        amounts["w"] = amount;
                        break;
                    case "a batch adds" or "a batch stores":
                        // In a tree that declares no kind of value a batch stores the whole counter as a plain value.
                        var batch = Guid.NewGuid();
                        amounts["b"] = amounts.GetValueOrDefault("b") + amount;
                        var plain = step == "a batch stores";
                        storedWithBatch = plain ? amounts.GetValueOrDefault("x") : storedWithBatch;
                        var stored = plain ? GCounterState([.. amounts.Select(a => (a.Key, a.Value))]) : "staged"u8.ToArray();
                        using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
                        {
                            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
                            using (plain ? null : LatticeDeltaContext.With(GCounterDeltaBytes("b", amounts["b"])))
                                await PrepareAsync(leaf.Grain, batch, stored, WholeRowKey);
                        }

                        committed.Add(batch);
                        leaf.Wal[0].GrowTo(Math.Max(1, leaf.Wal[0].NewestOffset + 1), _ => BuildTerminal(batch, committed: true));
                        await leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
                        break;
                    default:
                        amounts[step[..1]] = amounts.GetValueOrDefault(step[..1]) + amount;
                        await leaf.Grain.ApplyCrdtDeltaAsync(WholeRowKey, LatticeMergeMode.GCounter, GCounterDeltaBytes(step[..1], amounts[step[..1]]));
                        break;
                }
            }
        }

        TestContext.Out.WriteLine($"{read} readings, {startedBetween} new leaves started between two steps, {wrong.Count} wrong");
        Assert.That(wrong, Is.Empty, string.Join('\n', wrong.Take(40)));
        if (stepsReadBefore is 1 or 2)
            Assert.That(startedBetween, Is.GreaterThan(0), "no new leaf started to read between two steps, so nothing was tested");
    }

    /// <summary>
    /// The counter was copied from another shard, which had deleted it before, and is then handed over in a division.
    /// Only the other shard knows the delete.
    /// </summary>
    [Test]
    public async Task Counter_copied_from_another_shard_keeps_its_amounts_when_its_leaf_divides([Range(0, 3)] int stepsReadBefore, [Values] bool increasedHere)
    {
        string[] steps = ["a adds", "m adds", "deleted", "deleted with a range"];
        var (wrong, read) = (new List<string>(), 0);
        for (var order = 0; order < steps.Length * steps.Length * steps.Length; order++)
        {
            string[] story = [.. new[] { 1, steps.Length, steps.Length * steps.Length }.Select(d => steps[order / d % steps.Length])];
            var pair = new DividingPair { Donor = { Map = ShardMap.CreateDefault(1, 1) }, Born = { Map = new() { Slots = [1] } } };
            var other = new DeferredWorkLeaf { WritesLog = true, Wal = pair.Donor.Wal };
            other.EditRow(row => row.ShardIndex = 0);
            pair.Donor.EditRow(row => row.ShardIndex = 1);
            await other.ActivateAsync();
            await pair.Donor.ActivateAsync();
            await pair.Born.ActivateAsync();
            for (var i = 0; i < 6; i++)
                await pair.Donor.Grain.SetAsync($"m{i:D2}", DeferredWorkValue("neighbour"));
            var amounts = new Dictionary<string, long>();
            for (var step = 0; step < 3; step++)
            {
                if (step == stepsReadBefore)
                    await pair.Donor.RestartAsync(cleanly: true);
                if (story[step].EndsWith("adds", StringComparison.Ordinal))
                    await AddAsync(other, story[step][..1], 1L << step);
                else
                {
                    if (story[step] == "deleted")
                        await other.Grain.DeleteAsync(WholeRowKey);
                    else
                        await other.Grain.DeleteRangeAsync(OtherPartitionStart(), WholeRowKey + "\0");
                    amounts.Clear();
                }
            }

            if (!other.Grain.EntriesForTest.TryGetValue(WholeRowKey, out var row) || row.IsTombstone)
                continue;
            await pair.Donor.Grain.MergeManyAsync(new() { [WholeRowKey] = row }, isCrossShardMigration: true);
            pair.Donor.Map = new() { Slots = [1] };
            if (stepsReadBefore == 3)
                await pair.Donor.RestartAsync(cleanly: true);
            if (increasedHere)
                await AddAsync(pair.Donor, "z", 8);
            await pair.DivideAsync();
            Assert.That(string.CompareOrdinal(WholeRowKey, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: the counter has moved");

            await NoteAsync("as it was handed over");
            await pair.Born.Grain.DriveStarvedCheckpointAsync();
            await NoteAsync("after the open leaf has read on");
            for (var opening = 1; opening <= 2; opening++)
            {
                await pair.ReopenBornAsync();
                await NoteAsync($"after opening {opening}");
            }

            async Task AddAsync(DeferredWorkLeaf leaf, string writer, long amount)
            {
                amounts[writer] = amounts.GetValueOrDefault(writer) + amount;
                await leaf.Grain.ApplyCrdtDeltaAsync(WholeRowKey, LatticeMergeMode.GCounter, GCounterDeltaBytes(writer, amounts[writer]));
            }

            async Task NoteAsync(string when)
            {
                read++;
                var value = await pair.Born.Grain.GetAsync(WholeRowKey);
                var shown = value is null ? 0 : ((GCounter)CrdtShape.ForGCounter().DeserializeState(value)).Value;
                if (shown != amounts.Values.Sum())
                    wrong.Add($"{string.Join(", ", story)}: {when} {shown}, not {amounts.Values.Sum()}");
            }
        }

        TestContext.Out.WriteLine($"{read} readings of copied counters, {wrong.Count} wrong");
        Assert.That(read, Is.GreaterThan(0));
        Assert.That(wrong, Is.Empty, string.Join('\n', wrong.Take(40)));
    }

    /// <summary>
    /// The leaf has read some of the row's changes when the whole row comes: live while the division still runs, from the
    /// log, or given back. The increases of m and b overlapped, and b was logged after m although its stamp is older.
    /// </summary>
    [Test]
    public async Task Counter_that_comes_whole_is_joined_with_what_the_leaf_read_before(
        [Values("a", "z")] string earlierWriter, [Values("log", "division", "given back")] string arrives,
        [Values] bool overlappedInReverse, [Values] bool olderIncreaseLanded, [Values] bool lastChangeRead, [Values] bool arrivesTwice, [Values] bool lastChangeFromAPeer)
    {
        LatticeMutation Change(string writer, long amount, long at) => new()
        {
            TreeId = "test-tree", Kind = MutationKind.Set, Key = "k", Mode = LatticeMergeMode.GCounter, Delta = GCounterDeltaBytes(writer, amount),
            Timestamp = new() { WallClockTicks = at }, OriginClusterId = lastChangeFromAPeer && at == 24 ? "peer" : null,
        };
        var oldLeaf = CreateCrdtGrain();
        foreach (var change in new[] { Change(earlierWriter, 5, 8), Change("b", 20, 16), Change("m", 9, 24) })
            ((ILeafProjection)oldLeaf).Apply(change);
        var row = oldLeaf.EntriesForTest["k"];
        Assert.That((row.Timestamp.WallClockTicks, row.Timestamp.Counter, row.OriginClusterId), Is.EqualTo((24L, 0, lastChangeFromAPeer ? "peer" : null)), "precondition");
        var newLog = new FakeCommitLogWriter();
        Task HandOverAsync(BPlusLeafGrain leaf) =>
            SplitTransferScope.RunAsync(() => leaf.MergeEntriesAsync(new() { ["k"] = row }), new(null, default(HybridLogicalClock), new() { ["k"] = LatticeMergeMode.GCounter }));
        await HandOverAsync(CreateCrdtGrain(commitLog: newLog));

        var opened = CreateCrdtGrain();
        if (olderIncreaseLanded)
            ((ILeafProjection)opened).Apply(Change("x", 100, 9));
        if (lastChangeRead)
            ((ILeafProjection)opened).Apply(Change("m", 9, 24));
        if (overlappedInReverse)
            ((ILeafProjection)opened).Apply(Change("b", 20, 16));
        for (var i = 0; i < (arrivesTwice ? 2 : 1); i++)
        {
            using var given = arrives == "given back" ? LatticeCrdtJoinMergeContext.BeginScope() : null;
            if (arrives == "division")
                await HandOverAsync(opened);
            else if (arrives == "given back")
                await opened.MergeManyAsync(new() { ["k"] = row with { IsMigrated = true } }, isCrossShardMigration: false);
            else
                ((ILeafProjection)opened).Apply(WalRecordConverter.FromWalRecord(newLog.Appended[0]));
        }

        var held = opened.EntriesForTest["k"];
        Assert.That(((GCounter)CrdtShape.ForGCounter().DeserializeState(held.Value!)).Value, Is.EqualTo(olderIncreaseLanded ? 134 : 34));
    }

    /// <summary>What a donor says about its rows does not travel on with the calls the new leaf makes, and an older donor says nothing.</summary>
    [Test]
    public async Task Notes_of_a_division_end_at_the_new_leaf([Values] bool olderDonor)
    {
        SplitTransferScope.Notes taken = default, left = default;
        var stillATransfer = false;
        SplitTransferScope.Notes sent = olderDonor ? default : new(new() { ["k"] = new() { WallClockTicks = 5 } }, new HybridLogicalClock { WallClockTicks = 3 }, new() { ["k"] = LatticeMergeMode.GCounter });
        await SplitTransferScope.RunAsync(
            () =>
            {
                taken = SplitTransferScope.TakeNotes();
                left = SplitTransferScope.TakeNotes();
                stillATransfer = SplitTransferScope.IsTransfer;
                return Task.CompletedTask;
            }, sent);

        Assert.Multiple(() =>
        {
            Assert.That(taken, Is.EqualTo(sent));
            Assert.That(left, Is.EqualTo(default(SplitTransferScope.Notes)));
            Assert.That(stillATransfer, Is.True, "the log append still needs it");
            Assert.That(SplitTransferScope.IsTransfer, Is.False);
        });
    }

    /// <summary>
    /// An increase of a was being logged when the delete came. It stands behind the first change after the delete, and
    /// the delete had removed it. A new leaf that starts between the two reads it, then a change that must name the
    /// delete again, and then the row the division handed over.
    /// </summary>
    [Test]
    public async Task Change_that_a_delete_removed_stays_gone_when_only_later_changes_are_read([Values] bool arrivesLive, [Values] bool range)
    {
        var (oldLog, newLog) = (new FakeCommitLogWriter(), new FakeCommitLogWriter());
        var oldLeaf = CreateCrdtGrain(commitLog: oldLog);
        await oldLeaf.ApplyCrdtDeltaAsync("k", LatticeMergeMode.GCounter, GCounterDeltaBytes("o", 1));
        var before = oldLeaf.EntriesForTest["k"].Timestamp;
        if (range) await oldLeaf.DeleteRangeAsync("a", "z"); else await oldLeaf.DeleteAsync("k");
        var delete = oldLeaf.EntriesForTest["k"].Timestamp;
        await oldLeaf.ApplyCrdtDeltaAsync("k", LatticeMergeMode.GCounter, GCounterDeltaBytes("c", 10));
        await oldLeaf.ApplyCrdtDeltaAsync("k", LatticeMergeMode.GCounter, GCounterDeltaBytes("x", 100));
        var row = oldLeaf.EntriesForTest["k"];
        var last = WalRecordConverter.FromWalRecord(oldLog.Appended[^1]);
        Task HandOverAsync(BPlusLeafGrain leaf) => SplitTransferScope.RunAsync(
            () => leaf.MergeEntriesAsync(new() { ["k"] = row }),
            new(new() { ["k"] = delete }, default(HybridLogicalClock), new() { ["k"] = LatticeMergeMode.GCounter }));
        await HandOverAsync(CreateCrdtGrain(commitLog: newLog));

        var opened = CreateCrdtGrain();
        ((ILeafProjection)opened).Apply(last with { Delta = GCounterDeltaBytes("a", 1000), Timestamp = before with { Counter = before.Counter + 1 }, BuildsOnDelete = null });
        ((ILeafProjection)opened).Apply(last);
        if (arrivesLive)
            await HandOverAsync(opened);
        else
            ((ILeafProjection)opened).Apply(WalRecordConverter.FromWalRecord(newLog.Appended[0]));

        Assert.Multiple(() =>
        {
            Assert.That(last.BuildsOnDelete, Is.EqualTo(delete), "every change names the delete");
            Assert.That(((GCounter)CrdtShape.ForGCounter().DeserializeState(opened.EntriesForTest["k"].Value!)).Value, Is.EqualTo(110));
        });
    }

    /// <summary>
    /// The last sweep of a division sends a key once more that changed after its slice had gone. The new leaf holds the
    /// first row then, and may have read an older change of the key before it or since. The change can also come between
    /// the reading of the first row and its sending, which then names a delete newer than the row.
    /// </summary>
    [Test]
    public async Task Row_that_changed_while_the_division_ran_ends_as_the_old_leaf_had_it(
        [Values("increased", "deleted", "deleted and increased", "deleted with a range and increased")] string change,
        [Values("never", "before", "between")] string olderIncreaseRead, [Values] bool changedBeforeSending, [Values] bool fromTheLog, [Values] bool declared)
    {
        var newLog = new FakeCommitLogWriter();
        var oldLeaf = CreateLeaf(new FakeCommitLogWriter());
        await oldLeaf.ApplyCrdtDeltaAsync("k", LatticeMergeMode.GCounter, GCounterDeltaBytes("a", 5));
        var older = oldLeaf.EntriesForTest["k"].Timestamp;
        await oldLeaf.ApplyCrdtDeltaAsync("k", LatticeMergeMode.GCounter, GCounterDeltaBytes("b", 20));
        var newLeaf = CreateLeaf(newLog);
        var opened = CreateLeaf(new FakeCommitLogWriter());
        var first = oldLeaf.EntriesForTest["k"];
        ReadOlder("before");
        if (!changedBeforeSending)
            await HandOverAsync(first);
        if (change.StartsWith("deleted with a range", StringComparison.Ordinal)) await oldLeaf.DeleteRangeAsync("a", "z");
        else if (change.StartsWith("deleted", StringComparison.Ordinal)) await oldLeaf.DeleteAsync("k");
        if (change.EndsWith("increased", StringComparison.Ordinal))
            await oldLeaf.ApplyCrdtDeltaAsync("k", LatticeMergeMode.GCounter, GCounterDeltaBytes("m", 9));
        if (changedBeforeSending)
            await HandOverAsync(first);
        ReadOlder("between");
        await HandOverAsync(oldLeaf.EntriesForTest["k"]);

        var held = (fromTheLog ? opened : newLeaf).EntriesForTest["k"];
        var expected = change switch { "increased" => olderIncreaseRead == "never" ? 34 : 134, "deleted" => 0, _ => 9 };
        Assert.That(held.IsTombstone ? 0 : ((GCounter)CrdtShape.ForGCounter().DeserializeState(held.Value!)).Value, Is.EqualTo(expected));

        async Task HandOverAsync(LwwValue<byte[]> row)
        {
            await oldLeaf.HandOverAsync(newLeaf, new() { ["k"] = row }, budgetBytes: 0);
            ((ILeafProjection)opened).Apply(WalRecordConverter.FromWalRecord(newLog.Appended[^1]));
        }

        void ReadOlder(string when)
        {
            if (when != olderIncreaseRead)
                return;
            foreach (var leaf in new[] { newLeaf, opened })
                ((ILeafProjection)leaf).Apply(new LatticeMutation
                {
                    TreeId = "test-tree", Kind = MutationKind.Set, Key = "k", Mode = LatticeMergeMode.GCounter,
                    Delta = GCounterDeltaBytes("x", 100), Timestamp = older with { Counter = older.Counter + 1 },
                });
        }

        BPlusLeafGrain CreateLeaf(ICommitLogWriter log) => declared
            ? CreateGrain(new FakePersistentState<LeafNodeState> { State = { TreeId = "test-tree" } }, commitLog: log, mergeModeResolver: new FixedMergeModeResolver(LatticeMergeMode.GCounter))
            : CreateCrdtGrain(commitLog: log);
    }

    /// <summary>
    /// What a division says about its rows repeats their keys, so it counts against the bytes of a slice: with long keys,
    /// small counters and a delete or a shard move's copy under each, it is larger than the rows. Rows it says nothing about
    /// go as they were cut.
    /// </summary>
    [Test]
    public async Task Notes_of_a_division_count_against_the_slice([Values("plain", "deleted before", "copied")] string rowsAre, [Values] bool declared)
    {
        const long Budget = 16 * 1024;
        var oldLeaf = CreateGrain(new FakePersistentState<LeafNodeState> { State = { TreeId = "test-tree" } },
            mergeModeResolver: new FixedMergeModeResolver(declared ? LatticeMergeMode.GCounter : LatticeMergeMode.LwwRegister));
        var otherShard = CreateGrain(new FakePersistentState<LeafNodeState> { State = { TreeId = "test-tree" } },
            mergeModeResolver: new FixedMergeModeResolver(declared ? LatticeMergeMode.GCounter : LatticeMergeMode.LwwRegister));
        for (var i = 0; i < 40; i++)
        {
            var key = $"{i:D2}{new string('k', 500)}";
            if (rowsAre == "plain")
            {
                await oldLeaf.SetAsync(key, [1]);
                continue;
            }

            await oldLeaf.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("a", 5));
            if (rowsAre == "copied")
            {
                await otherShard.MergeManyAsync(new() { [key] = oldLeaf.EntriesForTest[key] }, isCrossShardMigration: true);
                continue;
            }

            await oldLeaf.DeleteAsync(key);
            await oldLeaf.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("a", 7));
        }

        if (rowsAre == "copied")
        {
            foreach (var key in oldLeaf.EntriesForTest.Keys.ToArray())
                await otherShard.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("b", 7));
            oldLeaf = otherShard;
        }

        using var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        var serializer = services.GetRequiredService<Serializer<Dictionary<string, object>>>();
        var calls = new List<(Dictionary<string, LwwValue<byte[]>> Rows, SplitTransferScope.Notes Notes)>();
        var newLeaf = Substitute.For<IBPlusLeafGrain>();
        newLeaf.MergeEntriesAsync(Arg.Do<Dictionary<string, LwwValue<byte[]>>>(rows => calls.Add((rows, SplitTransferScope.TakeNotes())))).Returns(Task.CompletedTask);
        var sent = oldLeaf.EntriesForTest.ToDictionary(e => e.Key, e => e.Value);
        await oldLeaf.HandOverAsync(newLeaf, sent, Budget);

        Assert.That(calls.SelectMany(c => c.Rows.Keys), Is.EquivalentTo(sent.Keys), "every row once");
        if (rowsAre == "plain" || (rowsAre == "copied" && declared))
        {
            // In a declared tree a plain value is the exception, and says so.
            Assert.That(calls, declared && rowsAre != "deleted before" ? Has.Count.GreaterThan(1) : Has.Count.EqualTo(1));
            Assert.That(calls.SelectMany(c => c.Rows.Keys.Select(c.Notes.KindOf)), Is.All.EqualTo(rowsAre == "plain" ? null : (LatticeMergeMode?)LatticeMergeMode.GCounter));
            return;
        }

        Assert.That(calls, Has.Count.GreaterThan(1));
        foreach (var (rows, notes) in calls)
        {
            var stamps = rowsAre == "copied" ? notes.CopiesUnderRows : notes.DeletesUnderRows;
            Assert.That(stamps?.Keys, Is.EquivalentTo(rows.Keys));
            Assert.That(rows.Keys.Select(notes.KindOf), Is.All.EqualTo(LatticeMergeMode.GCounter));
            Assert.That(notes.Kinds, declared ? Is.Null : Is.Not.Null, "a declared tree says it once");
            var context = new Dictionary<string, object> { ["stamps"] = stamps! };
            if (notes.Kinds is not null) context["kinds"] = notes.Kinds;
            var bytes = rows.Sum(r => LeafEntryCache.EntryBytes(r.Key, r.Value.Value)) + serializer.SerializeToArray(context).Length;
            Assert.That(bytes, Is.LessThanOrEqualTo(Budget));
        }
    }

    /// <summary>
    /// A tree can be declared for counters when it already holds plain values. The old leaf hands such a row over as one, and a
    /// leaf that meets it in its log beside a counter keeps the newer of the two. It opens, and does not fail over the bytes.
    /// </summary>
    [Test]
    public async Task Plain_value_in_a_tree_declared_later_is_handed_over_and_read([Values] bool saysCounter, [Values] bool fromTheLog, [Values] bool plainIsNewer)
    {
        BPlusLeafGrain CreateLeaf(ICommitLogWriter log) => CreateGrain(new FakePersistentState<LeafNodeState> { State = { TreeId = "test-tree" } },
            commitLog: log, mergeModeResolver: new FixedMergeModeResolver(LatticeMergeMode.GCounter));
        var newLog = new FakeCommitLogWriter();
        var (oldLeaf, newLeaf, opened) = (CreateLeaf(new FakeCommitLogWriter()), CreateLeaf(newLog), CreateLeaf(new FakeCommitLogWriter()));
        await oldLeaf.SetAsync("k", "plain"u8.ToArray());
        var row = oldLeaf.EntriesForTest["k"];
        var counter = GCounterDeltaBytes("a", 5);
        foreach (var leaf in new[] { newLeaf, opened })
            ((ILeafProjection)leaf).Apply(new LatticeMutation
            {
                TreeId = "test-tree", Kind = MutationKind.Set, Key = "k", Mode = LatticeMergeMode.GCounter, Delta = counter,
                Timestamp = row.Timestamp with { WallClockTicks = row.Timestamp.WallClockTicks + (plainIsNewer ? -1 : 1) },
            });

        if (saysCounter)
            await SplitTransferScope.RunAsync(() => newLeaf.MergeEntriesAsync(new() { ["k"] = row }), new(null, default(HybridLogicalClock), null, LatticeMergeMode.GCounter));
        else
            await oldLeaf.HandOverAsync(newLeaf, new() { ["k"] = row }, budgetBytes: 0);
        Assert.That(newLog.Appended[0].JoinedAs, Is.EqualTo(saysCounter ? LatticeMergeMode.GCounter : (LatticeMergeMode?)null));
        ((ILeafProjection)opened).Apply(WalRecordConverter.FromWalRecord(newLog.Appended[0]));

        var held = (fromTheLog ? opened : newLeaf).EntriesForTest["k"].Value!;
        if (plainIsNewer)
            Assert.That(held, Is.EqualTo("plain"u8.ToArray()));
        else
            Assert.That(((GCounter)CrdtShape.ForGCounter().DeserializeState(held)).Value, Is.EqualTo(5));
    }

    /// <summary>
    /// The notes travel in the message's header, whose limit does not follow the slice's. Without a limit for the slice they
    /// keep one of their own.
    /// </summary>
    [Test]
    public async Task Notes_of_a_division_keep_their_own_limit_when_the_slice_has_none()
    {
        var oldLeaf = CreateCrdtGrain();
        for (var i = 0; i < 6; i++)
            await oldLeaf.ApplyCrdtDeltaAsync($"{i}{new string('k', 1_000_000)}", LatticeMergeMode.GCounter, GCounterDeltaBytes("a", 5));
        var calls = new List<int>();
        var newLeaf = Substitute.For<IBPlusLeafGrain>();
        newLeaf.MergeEntriesAsync(Arg.Do<Dictionary<string, LwwValue<byte[]>>>(rows =>
        {
            Assert.That(SplitTransferScope.TakeNotes().Kinds!.Keys, Is.EquivalentTo(rows.Keys));
            calls.Add(rows.Count);
        })).Returns(Task.CompletedTask);

        await oldLeaf.HandOverAsync(newLeaf, oldLeaf.EntriesForTest.ToDictionary(e => e.Key, e => e.Value), budgetBytes: 0);

        Assert.That(calls, Is.EqualTo(new[] { 4, 2 }));
    }

    /// <summary>
    /// The old leaf opened again before the division and has only the plain value that a batch stored over the deleted
    /// counter. The new leaf reads the counter's old change where it has to start below it: at the log's start, when the
    /// old leaf stopped in the division, and resumes it without knowing a position.
    /// </summary>
    [Test]
    public async Task Plain_value_over_a_deleted_counter_stays_when_the_old_leaf_opened_again_before_it_divides(
        [Values] bool fromSnapshot, [Values] bool startsAtTheLogsStart, [Values] bool trimmed, [Values] bool range, [Values] bool increasedAfter, [Values] bool deleted)
    {
        var pair = new DividingPair();
        pair.Donor.EditRow(row => row.ShardIndex = 0);
        await pair.Donor.ActivateAsync();
        await pair.Born.ActivateAsync();
        for (var i = 0; i < 6; i++)
            await pair.Donor.Grain.SetAsync($"m{i:D2}", DeferredWorkValue("neighbour"));
        await pair.Donor.Grain.ApplyCrdtDeltaAsync(WholeRowKey, LatticeMergeMode.GCounter, GCounterDeltaBytes("a", 1));
        if (deleted && range) await pair.Donor.Grain.DeleteRangeAsync(OtherPartitionStart(), WholeRowKey + "\0");
        else if (deleted) await pair.Donor.Grain.DeleteAsync(WholeRowKey);
        await pair.Donor.Grain.SetAsync(WholeRowKey, GCounterState(("b", 4)));
        if (fromSnapshot)
        {
            // The first stop stores one, and the second opening no longer reads the counter's change.
            await pair.Donor.RestartAsync(cleanly: true);
            await pair.Donor.RestartAsync(cleanly: true);
            Assert.That(pair.Donor.Stored?.SnapshotOffsetsByPartition?[WalPartitionHash.Compute(WholeRowKey, DeferredWorkPartitions)], Is.GreaterThan(0), "precondition: a snapshot was stored");
        }
        else
            await pair.Donor.RestartAsync(cleanly: false);

        if (startsAtTheLogsStart)
        {
            pair.FailedBirths = 1;
            await Assert.ThatAsync(pair.DivideAsync, Throws.InstanceOf<IOException>());
            await pair.Donor.RestartAsync(cleanly: false);
            await pair.Donor.Grain.SetAsync("a9", DeferredWorkValue("again"));
        }
        else
            await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(WholeRowKey, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: the counter has moved");
        Assert.That(pair.Born.Row.BirthReadPositions is null, Is.EqualTo(startsAtTheLogsStart), "precondition: where the new leaf starts");
        if (trimmed && !startsAtTheLogsStart) // no pin lets the log be trimmed otherwise
            pair.TrimTo(pair.BirthPins);
        if (increasedAfter)
            await pair.Born.Grain.ApplyCrdtDeltaAsync(WholeRowKey, LatticeMergeMode.GCounter, GCounterDeltaBytes("z", 8));

        await AssertHoldsAsync("as handed over");
        await pair.Born.Grain.DriveStarvedCheckpointAsync();
        await AssertHoldsAsync("after reading on");
        for (var opening = 1; opening <= 2; opening++)
        {
            await pair.ReopenBornAsync();
            await AssertHoldsAsync($"after opening {opening}");
        }

        async Task AssertHoldsAsync(string when) =>
            Assert.That(((GCounter)CrdtShape.ForGCounter().DeserializeState((await pair.Born.Grain.GetAsync(WholeRowKey))!)).Value, Is.EqualTo(increasedAfter ? 12 : 4), when);
    }

    /// <summary>
    /// A leaf that a division bore divides itself. It knows a counter it was handed, and never changed, as one; a plain value
    /// that has replaced it since names its own stamp.
    /// </summary>
    [Test]
    public async Task Counter_that_was_handed_over_is_known_as_one_in_the_next_division([Values] bool fromTheLog, [Values] bool replaced)
    {
        var (firstLog, secondLog) = (new FakeCommitLogWriter(), new FakeCommitLogWriter());
        var (oldLeaf, live) = (CreateCrdtGrain(commitLog: new FakeCommitLogWriter()), CreateCrdtGrain(commitLog: firstLog));
        await oldLeaf.ApplyCrdtDeltaAsync("k", LatticeMergeMode.GCounter, GCounterDeltaBytes("a", 1));
        await oldLeaf.HandOverAsync(live, new() { ["k"] = oldLeaf.EntriesForTest["k"] }, budgetBytes: 0);
        var middle = live;
        if (fromTheLog)
        {
            middle = CreateCrdtGrain(commitLog: new FakeCommitLogWriter());
            ((ILeafProjection)middle).Apply(WalRecordConverter.FromWalRecord(firstLog.Appended[0]));
        }

        if (replaced)
        {
            await middle.DeleteAsync("k");
            await middle.SetAsync("k", GCounterState(("b", 4)));
        }

        await middle.HandOverAsync(CreateCrdtGrain(commitLog: secondLog), new() { ["k"] = middle.EntriesForTest["k"] }, budgetBytes: 0);

        var record = secondLog.Appended[0];
        Assert.That((record.JoinedAs, record.BuildsOnDelete), Is.EqualTo(replaced
            ? ((LatticeMergeMode?)null, (HybridLogicalClock?)record.Timestamp)
            : (LatticeMergeMode.GCounter, null)));
    }

    /// <summary>In a tree declared for counters a row can still be known as a plain value. It is not joined.</summary>
    [Test]
    public void Plain_value_in_a_declared_tree_has_no_kind()
    {
        SplitTransferScope.Notes notes = new(null, null, new() { ["plain"] = LatticeMergeMode.LwwRegister, ["set"] = LatticeMergeMode.OrSet }, LatticeMergeMode.GCounter);

        Assert.That(new[] { "plain", "set", "other" }.Select(notes.KindOf), Is.EqualTo(new LatticeMergeMode?[] { null, LatticeMergeMode.OrSet, LatticeMergeMode.GCounter }));
        Assert.That(default(SplitTransferScope.Notes).KindOf("other"), Is.Null);
    }

    /// <summary>
    /// A batch stored a plain value over a deleted counter. The old leaf does not know its kind, but the new leaf may still
    /// read the counter's old change, also after an increase has made the value a counter again.
    /// </summary>
    [Test]
    public async Task Plain_value_over_a_deleted_counter_names_its_own_stamp([Values] bool deleted, [Values] bool increasedAfter)
    {
        var newLog = new FakeCommitLogWriter();
        var (oldLeaf, newLeaf) = (CreateCrdtGrain(commitLog: new FakeCommitLogWriter()), CreateCrdtGrain(commitLog: newLog));
        await oldLeaf.ApplyCrdtDeltaAsync("k", LatticeMergeMode.GCounter, GCounterDeltaBytes("a", 1));
        var first = oldLeaf.EntriesForTest["k"].Timestamp;
        if (deleted)
            await oldLeaf.DeleteAsync("k");
        await oldLeaf.SetAsync("k", GCounterState(("b", 4)));
        await oldLeaf.HandOverAsync(newLeaf, new() { ["k"] = oldLeaf.EntriesForTest["k"] }, budgetBytes: 0);
        if (increasedAfter)
            await newLeaf.ApplyCrdtDeltaAsync("k", LatticeMergeMode.GCounter, GCounterDeltaBytes("z", 8));

        ((ILeafProjection)newLeaf).Apply(new LatticeMutation
        {
            TreeId = "test-tree", Kind = MutationKind.Set, Key = "k", Mode = LatticeMergeMode.GCounter, Delta = GCounterDeltaBytes("a", 1), Timestamp = first,
        });

        Assert.That(((GCounter)CrdtShape.ForGCounter().DeserializeState(newLeaf.EntriesForTest["k"].Value!)).Value, Is.EqualTo(increasedAfter ? 12 : 4));
        Assert.That(newLog.Appended[0].BuildsOnDelete, Is.EqualTo(newLog.Appended[0].Timestamp));
    }

    /// <summary>A plain value that replaced no counter says nothing, also beside counters, so its record stays as it was.</summary>
    [Test]
    public async Task Plain_value_that_replaced_no_counter_names_nothing()
    {
        var newLog = new FakeCommitLogWriter();
        var (oldLeaf, newLeaf) = (CreateCrdtGrain(commitLog: new FakeCommitLogWriter()), CreateCrdtGrain(commitLog: newLog));
        await oldLeaf.ApplyCrdtDeltaAsync("counter", LatticeMergeMode.GCounter, GCounterDeltaBytes("a", 1));
        await oldLeaf.SetAsync("k", [1]);
        await oldLeaf.DeleteAsync("k");
        await oldLeaf.SetAsync("k", [2]);
        await oldLeaf.HandOverAsync(newLeaf, new() { ["k"] = oldLeaf.EntriesForTest["k"] }, budgetBytes: 0);

        Assert.That((newLog.Appended[0].BuildsOnDelete, newLog.Appended[0].JoinedAs), Is.EqualTo(((HybridLogicalClock?)null, (LatticeMergeMode?)null)));
    }

    /// <summary>A counter that was never deleted names nothing, so its records stay as they were.</summary>
    [Test]
    public async Task Change_of_a_counter_that_was_never_deleted_names_no_delete()
    {
        var log = new FakeCommitLogWriter();
        var leaf = CreateCrdtGrain(commitLog: log);
        for (var i = 1; i <= 3; i++)
            await leaf.ApplyCrdtDeltaAsync("k", LatticeMergeMode.GCounter, GCounterDeltaBytes("a", i));

        Assert.That(log.Appended.Select(r => r.BuildsOnDelete), Is.All.Null);
    }

    /// <summary>What was deleted on the leaf since stays deleted when the division's row comes once more.</summary>
    [Test]
    public async Task Row_a_division_sends_again_brings_back_no_deleted_amount([Values] bool fromTheLog, [Values] bool range, [Values] bool increasedAfter)
    {
        var log = new FakeCommitLogWriter();
        var leaf = CreateCrdtGrain(commitLog: log);
        var row = LwwValue<byte[]>.Create(GCounterState(("a", 5)), HybridLogicalClock.Tick(default));
        Task SendAsync() => SplitTransferScope.RunAsync(() => leaf.MergeEntriesAsync(new() { ["k"] = row }), new(null, default(HybridLogicalClock), new() { ["k"] = LatticeMergeMode.GCounter }));
        await SendAsync();
        await leaf.ApplyCrdtDeltaAsync("k", LatticeMergeMode.GCounter, GCounterDeltaBytes("b", 7));
        if (range) await leaf.DeleteRangeAsync("a", "z"); else await leaf.DeleteAsync("k");
        if (increasedAfter)
            await leaf.ApplyCrdtDeltaAsync("k", LatticeMergeMode.GCounter, GCounterDeltaBytes("c", 9));

        if (fromTheLog)
            ((ILeafProjection)leaf).Apply(WalRecordConverter.FromWalRecord(log.Appended[0]));
        else
            await SendAsync();
        AssertHolds(leaf, "after the row came again");

        // The log ends the same, with the range delete applied last, as an opening does.
        var opened = CreateCrdtGrain();
        foreach (var record in log.Appended.Select(r => WalRecordConverter.FromWalRecord(r)).OrderBy(r => r.Kind == MutationKind.DeleteRange))
            ((ILeafProjection)opened).Apply(record);
        AssertHolds(opened, "after an opening");

        void AssertHolds(BPlusLeafGrain grain, string when)
        {
            var held = grain.EntriesForTest["k"];
            Assert.That(held.IsTombstone ? 0 : ((GCounter)CrdtShape.ForGCounter().DeserializeState(held.Value!)).Value, Is.EqualTo(increasedAfter ? 9 : 0), when);
        }
    }

    /// <summary>
    /// Two regions whose counters differ at one stamp send each other their rows whole. They end with the same bytes
    /// at the same stamp, which their digests compare, and sending the rows again changes nothing.
    /// </summary>
    [Test]
    public async Task Rows_two_regions_send_each_other_at_one_stamp_end_equal([Values] bool fromTheLog, [Values("a", "z")] string firstWriter)
    {
        var stamp = new HybridLogicalClock { WallClockTicks = DateTimeOffset.UtcNow.Ticks };
        var (one, other) = (await RegionAsync(firstWriter, 5), await RegionAsync("m", 9));
        var (ofOne, ofOther) = (one.EntriesForTest["k"], other.EntriesForTest["k"]);
        Assert.That((ofOne.Timestamp, ofOther.Timestamp), Is.EqualTo((stamp, stamp)), "precondition: one stamp");
        for (var round = 1; round <= 3; round++)
        {
            await SendAsync(other, one.EntriesForTest["k"], "one");
            await SendAsync(one, round == 1 ? ofOther : other.EntriesForTest["k"], "other");
            var (left, right) = (one.EntriesForTest["k"], other.EntriesForTest["k"]);
            Assert.Multiple(() =>
            {
                Assert.That(left.Value, Is.EqualTo(right.Value), $"value in round {round}");
                Assert.That((left.Timestamp, right.Timestamp), Is.EqualTo((stamp, stamp)), $"stamp in round {round}");
            });
        }

        async Task<BPlusLeafGrain> RegionAsync(string writer, long amount)
        {
            var leaf = CreateCrdtGrain();
            using (LatticeHlcOverrideContext.With(stamp))
                await leaf.ApplyCrdtDeltaAsync("k", LatticeMergeMode.GCounter, GCounterDeltaBytes(writer, amount));
            return leaf;
        }

        async Task SendAsync(BPlusLeafGrain to, LwwValue<byte[]> row, string origin)
        {
            var sent = row with { OriginClusterId = origin, IsMigrated = false };
            if (!fromTheLog)
            {
                await to.MergeManyAsync(new() { ["k"] = sent }, isCrossShardMigration: false);
                return;
            }

            var log = new FakeCommitLogWriter();
            await CreateCrdtGrain(commitLog: log).MergeManyAsync(new() { ["k"] = sent }, isCrossShardMigration: false);
            ((ILeafProjection)to).Apply(WalRecordConverter.FromWalRecord(log.Appended[0]));
        }
    }

    /// <summary>A range that begins just below the counter, and whose record lies in the other partition of the log.</summary>
    private static string OtherPartitionStart() => Enumerable.Range(0, 100).Select(i => $"m05z{i}")
        .First(k => WalPartitionHash.Compute(k, DeferredWorkPartitions) != WalPartitionHash.Compute(WholeRowKey, DeferredWorkPartitions));

    /// <summary>What a snapshot built from the log holds, if it starts where the new leaf does.</summary>
    private static async Task<SnapshotProjectionFolder> FoldFromBirthAsync(DividingPair pair)
    {
        var shapes = new CrdtShapeRegistry();
        shapes.Register(MaterialiserTreeId, CrdtShape.ForGCounter());
        var folder = new SnapshotProjectionFolder(MaterialiserTreeId, shapes, localOriginClusterId: pair.Born.ClusterId) { Shard = 0 };
        var deferred = new List<(LatticeMutation Record, int Partition, long Offset)>();
        for (var p = 0; p < DeferredWorkPartitions; p++)
        {
            var wal = pair.Born.Wal[p];
            wal.MaxRecordsPerSlice = int.MaxValue;
            foreach (var entry in await wal.Coordinator.ReadSliceAsync(pair.Born.Row.BirthReadPositions?[p] ?? -1, wal.Head, 1000, CancellationToken.None))
            {
                if (SnapshotProjectionFolder.IsDeferredKind(entry.Mutation.Kind))
                    deferred.Add((entry.Mutation, p, entry.Offset));
                else
                    folder.Apply(entry.Mutation, p, entry.Offset);
            }
        }

        foreach (var (record, partition, offset) in deferred.OrderBy(d => d.Record.Timestamp))
            folder.Apply(record, partition, offset);
        return folder;
    }
}
