using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7009: a leaf whose log was trimmed past what it holds must not open with rows missing. It
/// may open when all that is gone was written before it was born.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>A leaf with rows in both partitions, and a snapshot that covers them.</summary>
    private static async Task<DeferredWorkLeaf> CoveredLeafAsync(TimeSpan persistInterval = default)
    {
        var leaf = new DeferredWorkLeaf
        {
            WritesLog = true,
            DetectsTrim = true,
            PersistInterval = persistInterval,
        };
        await leaf.ActivateAsync();
        for (var n = 0; n < 4; n++)
        {
            await leaf.Grain.SetAsync(DeferredWorkKey(0, n), DeferredWorkValue("old"));
            await leaf.Grain.SetAsync(DeferredWorkKey(1, n), DeferredWorkValue("old"));
        }

        await leaf.RestartAsync(cleanly: true);
        await leaf.RestartAsync(cleanly: true);
        Assert.That(leaf.Row.SnapshotCoveredPartitions, Is.EqualTo(new[] { true, true }), "precondition: a snapshot covered both");
        Assert.That(leaf.Stored!.SnapshotOffsetsByPartition, Has.All.GreaterThan(1L), "precondition");
        return leaf;
    }

    private static Task AssertRefusesToOpenAsync(DeferredWorkLeaf leaf, string because) =>
        Assert.ThatAsync(
            async () =>
            {
                leaf.Crash();
                await leaf.ActivateAsync();
                await leaf.Grain.GetAsync(DeferredWorkKey(0));
            },
            Throws.InstanceOf<LeafProjectionStaleException>(), because);

    private static async Task AssertServesAsync(DeferredWorkLeaf leaf, int partition, int count, string value)
    {
        leaf.Crash();
        await leaf.ActivateAsync();
        for (var n = 0; n < count; n++)
            Assert.That(await leaf.Grain.GetAsync(DeferredWorkKey(partition, n)), Is.EqualTo(DeferredWorkValue(value)), $"row {n} of partition {partition}");
    }

    /// <summary>Rows the leaf wrote after its last snapshot, so only the log holds them.</summary>
    private static void AppendUnsaved(DeferredWorkLeaf leaf, int partition, int count)
    {
        var first = leaf.Wal[partition].NewestOffset + 1;
        leaf.Wal[partition].GrowTo(first + count - 1, o => BuildCommittedSet(
            DeferredWorkKey(partition, (int)(o - first)), DeferredWorkValue("new"), hlcPhysical: DateTimeOffset.UtcNow.AddMinutes(1).Ticks + o));
    }

    [TestCase(1)]
    [TestCase(2)]
    [TestCase(4)]
    public async Task Leaf_refuses_when_its_log_is_trimmed_past_it_while_it_opens(int reads)
    {
        var leaf = await CoveredLeafAsync();
        AppendUnsaved(leaf, 0, 12);
        var wal = leaf.Wal[0];
        wal.MaxRecordsPerSlice = 1;
        var trimmed = wal.NewestOffset - 1;
        wal.OnRead = () =>
        {
            if (--reads == 0)
                wal.TrimThrough(trimmed);
            return Task.CompletedTask;
        };

        for (var attempt = 0; attempt < 3; attempt++)
        {
            await AssertRefusesToOpenAsync(leaf, $"attempt {attempt}");
            Assert.That(leaf.Stored!.SnapshotOffsetsByPartition![0], Is.LessThan(trimmed), "no snapshot claims what was not read");
            Assert.That(leaf.Row.ProjectionCheckpointOffsetsByPartition![0], Is.LessThan(trimmed), "nor does the row");
        }
    }

    [Test]
    public async Task Leaf_refuses_when_a_snapshot_once_covered_what_the_stored_one_does_not_claim([Values] bool heldNothingBefore)
    {
        var leaf = await CoveredLeafAsync();
        if (heldNothingBefore)
            leaf.EditRow(row => row.HeldNothingAtPosition = [true, true]);
        leaf.Wal[0].TrimThrough(leaf.Stored!.SnapshotOffsetsByPartition![0]);
        ForgetPartition(leaf, 0);

        await AssertRefusesToOpenAsync(leaf, "a snapshot once held the rows, and nothing does now");
    }

    /// <summary>
    /// The row still names a position P, and the log is trimmed to exactly P + 1. Compared with P
    /// nothing is missing, but the snapshot, which covers the other partition, does not hold what lies
    /// below it. Loading it sets the row's position down to its claim, so the check compares with that.
    /// </summary>
    [Test]
    public async Task Leaf_refuses_when_its_row_names_a_position_that_no_snapshot_claims([Values] bool recordsAbove)
    {
        var leaf = await CoveredLeafAsync();
        var position = leaf.Row.ProjectionCheckpointOffsetsByPartition![0];
        Assert.That(position, Is.EqualTo(leaf.Wal[0].NewestOffset), "precondition: the row is at the end of the log");
        if (recordsAbove)
            AppendUnsaved(leaf, 0, 4);
        leaf.Wal[0].TrimThrough(position);
        leaf.Stored!.SnapshotOffsetsByPartition![0] = -1;

        for (var attempt = 0; attempt < 2; attempt++)
            await AssertRefusesToOpenAsync(leaf, $"attempt {attempt}: the rows below the position are nowhere");
    }

    [Test]
    public async Task Leaf_whose_snapshot_claims_nothing_opens_while_the_log_holds_everything()
    {
        var leaf = await CoveredLeafAsync();
        ForgetPartition(leaf, 0);

        await AssertServesAsync(leaf, partition: 0, count: 4, "old");
    }

    /// <summary>What #6999 left on v10.6.0: the pin and the row say a snapshot covers the partition, the stored one does not.</summary>
    private static void ForgetPartition(DeferredWorkLeaf leaf, int partition)
    {
        leaf.Stored!.SnapshotOffsetsByPartition![partition] = -1;
        leaf.EditRow(row =>
        {
            row.ProjectionCheckpointOffsetsByPartition![partition] = -1;
            row.ProjectionCheckpointOffset = -1;
            row.ProjectionCheckpointOffsetAssigned = false;
        });
    }

    [Test]
    public async Task Rebuilt_leaf_that_had_a_snapshot_refuses_once_more_of_its_log_is_trimmed()
    {
        var leaf = await CoveredLeafAsync();
        AppendUnsaved(leaf, 0, 4);
        leaf.Wal[0].TrimThrough(leaf.Wal[0].NewestOffset - 4);
        leaf.Stored = null;

        await leaf.Grain.RebuildProjectionFromWalAsync();
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        await AssertServesAsync(leaf, partition: 0, count: 4, "new");

        leaf.Wal[0].TrimThrough(leaf.Wal[0].NewestOffset);
        await AssertRefusesToOpenAsync(leaf, "the rebuild accepted the first trim, not this one");
    }

    /// <summary>
    /// Issue #7013: a leaf that v10.6.0 left closed. Its snapshot ends below the oldest record of the
    /// log, its row says nothing of where it was born, and the records between are not its own.
    /// </summary>
    [Test]
    public async Task Rebuild_opens_a_leaf_that_an_older_build_left_closed_with_every_row()
    {
        var leaf = await CoveredLeafAsync();
        var claim = leaf.Stored!.SnapshotOffsetsByPartition![0];
        var wal = leaf.Wal[0];
        wal.GrowTo(claim + 3, o => BuildCommittedSet(DeferredWorkKey(0, 90 + (int)(o - claim)), DeferredWorkValue("another leaf's")));
        AppendUnsaved(leaf, 0, 2);
        wal.TrimThrough(claim + 3);
        leaf.EditRow(row => (row.LogEndsAtBirth, row.BirthReadPositions, row.BirthReadPositionsRebuilt) = (null, null, false));
        await AssertRefusesToOpenAsync(leaf, "nothing says that the missing records were not its own");

        await leaf.Grain.RebuildProjectionFromWalAsync();
        leaf.Crash();
        await leaf.ActivateAsync();

        for (var n = 0; n < 4; n++)
        {
            Assert.That(await leaf.Grain.GetAsync(DeferredWorkKey(0, n)), Is.EqualTo(DeferredWorkValue(n < 2 ? "new" : "old")), $"row {n} of partition 0");
            Assert.That(await leaf.Grain.GetAsync(DeferredWorkKey(1, n)), Is.EqualTo(DeferredWorkValue("old")), $"row {n} of partition 1");
        }
    }

    /// <summary>
    /// A rebuilt leaf stored a snapshot half way that claims nothing here yet, and more of the log
    /// was trimmed. It refuses, and a second rebuild has to open it.
    /// </summary>
    [Test]
    public async Task Second_rebuild_opens_a_leaf_whose_snapshot_claims_nothing_yet([Values] bool trimmedBeforeTheFirst)
    {
        var leaf = await CoveredLeafAsync();
        AppendUnsaved(leaf, 0, 4);
        if (trimmedBeforeTheFirst)
            leaf.Wal[0].TrimThrough(leaf.Wal[0].NewestOffset - 4);
        var halfWay = leaf.Stored!;
        halfWay.SnapshotOffsetsByPartition![0] = -1;
        leaf.Stored = null;
        await leaf.Grain.RebuildProjectionFromWalAsync();

        leaf.Stored = halfWay;
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        leaf.Wal[0].TrimThrough(leaf.Wal[0].NewestOffset - 2);
        await AssertRefusesToOpenAsync(leaf, "the first rebuild did not accept this trim");

        await leaf.Grain.RebuildProjectionFromWalAsync();
        leaf.Crash();
        await leaf.ActivateAsync();
        Assert.That(await leaf.Grain.GetAsync(DeferredWorkKey(0, 3)), Is.EqualTo(DeferredWorkValue("new")));
        Assert.That(await leaf.Grain.GetAsync(DeferredWorkKey(1, 0)), Is.EqualTo(DeferredWorkValue("old")), "the snapshot still serves the other partition");
    }

    [Test]
    public async Task Leaf_rebuilt_from_an_untrimmed_log_refuses_once_it_is_trimmed()
    {
        var leaf = await CoveredLeafAsync();
        leaf.Stored = null;
        await leaf.Grain.RebuildProjectionFromWalAsync();
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        await AssertServesAsync(leaf, partition: 0, count: 4, "old");

        leaf.Wal[0].TrimThrough(leaf.Wal[0].NewestOffset - 1);
        await AssertRefusesToOpenAsync(leaf, "the rebuilt leaf needs the whole log");
    }

    /// <summary>
    /// The first opening after the rebuild stored a position, but no snapshot. The next one has an
    /// empty cache, so that position proves nothing about the records it has yet to read.
    /// </summary>
    [Test]
    public async Task Rebuilt_leaf_with_a_position_but_no_snapshot_refuses_when_the_log_is_trimmed_while_it_reads()
    {
        var leaf = await CoveredLeafAsync();
        leaf.Stored = null;
        await leaf.Grain.RebuildProjectionFromWalAsync();
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        await AssertServesAsync(leaf, partition: 0, count: 4, "old");
        var position = leaf.Row.ProjectionCheckpointOffsetsByPartition![0];
        Assert.That(position, Is.EqualTo(leaf.Wal[0].NewestOffset), "precondition: the opening stored a position");

        var wal = leaf.Wal[0];
        wal.MaxRecordsPerSlice = 1;
        var reads = 2;
        wal.OnRead = () =>
        {
            if (--reads == 0)
                wal.TrimThrough(position - 1);
            return Task.CompletedTask;
        };

        await AssertRefusesToOpenAsync(leaf, "records it had not read yet are gone");
    }

    [TestCase(1)]
    [TestCase(3)]
    public async Task Leaf_whose_opening_was_interrupted_before_the_trim_was_noticed_still_refuses(int reads)
    {
        var leaf = await CoveredLeafAsync();
        AppendUnsaved(leaf, 0, 12);
        var wal = leaf.Wal[0];
        wal.MaxRecordsPerSlice = 1;
        var trimmed = wal.NewestOffset - 1;
        wal.OnRead = () =>
        {
            if (--reads > 0)
                return Task.CompletedTask;
            wal.OnRead = null;
            wal.TrimThrough(trimmed);
            throw new IOException("the storage account is gone");
        };
        leaf.Crash();
        try
        {
            await leaf.ActivateAsync();
            await leaf.Grain.GetAsync(DeferredWorkKey(0));
        }
        catch (Exception)
        {
            // Whatever the opening reports: it must not have stored anything it did not read.
        }

        await AssertRefusesToOpenAsync(leaf, "the interrupted opening claimed nothing");
        Assert.That(leaf.Stored!.SnapshotOffsetsByPartition![0], Is.LessThan(trimmed));
    }

    [Test]
    public async Task Long_opening_asks_for_the_oldest_record_only_when_it_stores_something([Values] bool storesOnTheWay)
    {
        var leaf = await CoveredLeafAsync(storesOnTheWay ? TimeSpan.Zero : TimeSpan.FromHours(1));
        AppendUnsaved(leaf, 0, 1);
        leaf.Wal[0].GrowTo(leaf.Wal[0].NewestOffset + 9_999, _ => BuildCommittedSet(DeferredWorkKey(1), DeferredWorkValue("other"), hlcPhysical: 100));
        leaf.Wal[0].Coordinator.ClearReceivedCalls();

        await AssertServesAsync(leaf, partition: 0, count: 1, "new");

        var calls = leaf.Wal[0].Coordinator.ReceivedCalls().ToLookup(c => c.GetMethodInfo().Name);
        var pages = calls[nameof(ILeafReplayCoordinatorGrain.ReadSliceAsync)].Count();
        var questions = calls[nameof(ILeafReplayCoordinatorGrain.GetTailOffsetAsync)].Count();
        TestContext.Out.WriteLine($"COUNT stores on the way {storesOnTheWay}: {pages} pages, {questions} questions");
        Assert.That(pages, Is.GreaterThan(30), "precondition: a long opening");
        if (!storesOnTheWay)
            Assert.That(questions, Is.EqualTo(2), "the detector's before the read, and one after it");
    }
    /// <summary>
    /// #7008: a trim that had read the pins before the leaf was born ends above the position the leaf
    /// stored. Its own rows were appended later, so they lie above the trim.
    /// </summary>
    private static DeferredWorkLeaf LeafBornInsideATrimStep()
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, DetectsTrim = true };
        leaf.Wal[0].GrowTo(20, o => BuildCommittedSet($"other{o}", DeferredWorkValue("another leaf's"), hlcPhysical: 100));
        leaf.EditRow(row =>
        {
            row.ProjectionCheckpointOffset = 10;
            row.ProjectionCheckpointOffsetAssigned = true;
            row.ProjectionCheckpointOffsetsByPartition = [10, -1];
            row.LogEndsAtBirth = [20, -1];
        });
        AppendUnsaved(leaf, 0, 4);
        leaf.Wal[0].TrimThrough(15);
        return leaf;
    }

    [Test]
    public async Task Leaf_born_inside_a_trim_step_opens_and_says_so()
    {
        var leaf = LeafBornInsideATrimStep();

        for (var restart = 0; restart < 3; restart++)
            await AssertServesAsync(leaf, partition: 0, count: 4, "new");

        Assert.That(
            leaf.Logs.Warnings,
            Has.Some.Matches<string>(m => m.Contains("partition 0") && m.Contains("10") && m.Contains("16") && m.Contains("20")));
    }

    /// <summary>
    /// The same leaf stays open: its position stands before the gap, and it stores its first snapshot
    /// when it closes. That snapshot must not claim less than the log can give back.
    /// </summary>
    [Test]
    public async Task Leaf_that_a_trim_passed_before_its_first_snapshot_opens_again()
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, DetectsTrim = true };
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        LatticeMutation Other(long o) => BuildCommittedSet($"other{o}", DeferredWorkValue("another leaf's"), hlcPhysical: 100);
        leaf.Wal[0].GrowTo(3, Other);
        await leaf.ActivateAsync();
        await leaf.Grain.GetAsync(DeferredWorkKey(0));
        leaf.EditRow(row => row.LogEndsAtBirth = [22, -1]);
        leaf.State.State.LogEndsAtBirth = [22, -1];
        leaf.Wal[0].GrowTo(22, Other);
        leaf.Wal[0].TrimThrough(20);
        for (var n = 0; n < 4; n++)
            await leaf.Grain.SetAsync(DeferredWorkKey(0, n), DeferredWorkValue("new"));

        leaf.OnSave = null;
        await leaf.RestartAsync(cleanly: true);
        Assert.That(leaf.Stored, Is.Not.Null, "precondition: it stored its first snapshot when it closed");

        for (var restart = 0; restart < 3; restart++)
            await AssertServesAsync(leaf, partition: 0, count: 4, "new");
    }

    [TestCase("the trim reached its own records")]
    [TestCase("nobody knows where they begin")]
    public async Task Leaf_whose_log_is_trimmed_past_its_position_still_refuses_when(string why)
    {
        var leaf = LeafBornInsideATrimStep();
        leaf.EditRow(row => row.LogEndsAtBirth = why == "nobody knows where they begin" ? null : [14, -1]);

        await AssertRefusesToOpenAsync(leaf, why);
    }

    [Test]
    public async Task First_leaf_of_a_shard_stores_where_the_log_ended_at_its_birth_without_a_write_of_its_own()
    {
        var leaf = new DeferredWorkLeaf { Unborn = true, HasNoRow = true, WritesLog = true };
        leaf.Wal[0].GrowTo(20, o => BuildCommittedSet($"other{o}", DeferredWorkValue("another leaf's"), hlcPhysical: 100));
        await leaf.ActivateAsync();
        var writes = 0;
        leaf.OnRowWrite = () => writes++;

        await leaf.CreateAsync();
        await leaf.Grain.SetAsync(DeferredWorkKey(0), DeferredWorkValue("own"));

        Assert.That(leaf.Row.LogEndsAtBirth, Is.EqualTo(new long[] { 20, -1 }));
        Assert.That(writes, Is.EqualTo(2), "the tree id and the shard index, as before");
    }

    /// <summary>
    /// The first leaf of a shard is given rows in every way there is, and stops before its first
    /// snapshot. The log is trimmed up to the leaf's birth. All of it must be there again.
    /// </summary>
    [TestCase(LatticeMergeMode.LwwRegister)]
    [TestCase(LatticeMergeMode.GCounter)]
    public async Task First_leaf_of_a_shard_holds_every_row_after_a_trim_up_to_its_birth(LatticeMergeMode mode)
    {
        var counters = mode == LatticeMergeMode.GCounter;
        var leaf = new DeferredWorkLeaf { Unborn = true, HasNoRow = true, WritesLog = true, DetectsTrim = true, MergeMode = counters ? mode : null };
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        for (var p = 0; p < DeferredWorkPartitions; p++)
            leaf.Wal[p].GrowTo(20, o => BuildCommittedSet($"other{o}", DeferredWorkValue("another leaf's"), hlcPhysical: 100));
        await leaf.ActivateAsync();
        await leaf.CreateAsync();
        var (grain, saga) = (leaf.Grain, Guid.NewGuid());
        static Dictionary<string, Orleans.Lattice.Primitives.LwwValue<byte[]>> Rows(string name, byte[] value) => Enumerable.Range(0, 4)
            .ToDictionary(n => $"{name}{n}", _ => Orleans.Lattice.Primitives.LwwValue<byte[]>.Create(value, new HybridLogicalClock { WallClockTicks = 50 }));

        if (counters)
        {
            await grain.MergeManyAsync(Rows("copied", JsonLatticeSerializer<GCounter>.Default.Serialize(new GCounter())), isCrossShardMigration: true);
            for (var n = 0; n < 4; n++)
            {
                await grain.ApplyCrdtDeltaAsync($"copied{n}", mode, OlderStampDelta("a", 5));
                await grain.ApplyCrdtDeltaAsync($"own{n}", mode, OlderStampDelta("a", 3));
            }
        }
        else
        {
            await grain.MergeManyAsync(Rows("copied", DeferredWorkValue("copied")), isCrossShardMigration: true);
            await grain.MergeEntriesAsync(Rows("moved", DeferredWorkValue("moved")));
            for (var n = 0; n < 4; n++)
            {
                await grain.SetAsync($"own{n}", DeferredWorkValue("own"));
                await PrepareAsync(grain, saga, $"batch{n}");
            }

            await grain.DeleteAsync("copied0");
            await grain.DeleteRangeAsync("moved0", "moved2");
            // The shard logs the commit before it tells the leaf.
            leaf.Wal[0].GrowTo(leaf.Wal[0].NewestOffset + 1, _ => BuildTerminal(saga, committed: true));
            await grain.ApplyTxTerminalAsync(saga, committed: true);
        }

        string[] names = ["copied", "moved", "own", "batch"];
        var keys = names.SelectMany(name => Enumerable.Range(0, 4).Select(n => $"{name}{n}")).ToList();
        var before = new Dictionary<string, byte[]?>();
        foreach (var key in keys)
            before[key] = await grain.GetAsync(key);
        Assert.That(before.Values.Count(v => v is not null), Is.EqualTo(counters ? 8 : 13), "precondition");

        // The worst position a leaf can have stored: it had read three records when the trim came.
        void StoreLowPosition() => leaf.EditRow(row =>
        {
            row.ProjectionCheckpointOffset = 3;
            row.ProjectionCheckpointOffsetAssigned = true;
            row.ProjectionCheckpointOffsetsByPartition = [3, 3];
        });
        StoreLowPosition();
        for (var p = 0; p < DeferredWorkPartitions; p++)
            leaf.Wal[p].TrimThrough(20);

        for (var restart = 0; restart < 2; restart++)
        {
            leaf.Crash();
            await leaf.ActivateAsync();
            foreach (var key in keys)
                Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(before[key]), key);
        }

        StoreLowPosition();
        leaf.Wal[0].TrimThrough(21);
        await AssertRefusesToOpenAsync(leaf, "one of its own records is gone");
    }

    [Test]
    public async Task Leaf_that_only_lost_its_tree_id_is_not_taken_for_a_new_one()
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true };
        leaf.Wal[0].GrowTo(20, o => BuildCommittedSet($"other{o}", DeferredWorkValue("another leaf's"), hlcPhysical: 100));
        leaf.EditRow(row => row.TreeId = null);
        await leaf.ActivateAsync();

        await leaf.Grain.SetBindingAsync(MaterialiserTreeId, 0);

        Assert.That((leaf.Row.TreeId, leaf.Row.LogEndsAtBirth), Is.EqualTo((MaterialiserTreeId, (long[]?)null)));
    }

    /// <summary>
    /// The donor stood below a gap when it divided, so the born leaf's birth position lies below it
    /// too. Neither needs what is gone. The end of the log at the division itself would claim too much.
    /// </summary>
    [TestCase(true)]
    [TestCase(false)]
    public async Task Leaf_born_by_a_division_takes_over_what_its_donor_knows(bool donorKnows)
    {
        var pair = new DividingPair();
        long[]? ends = donorKnows ? [1, 1] : null;
        await pair.WriteAsync();
        pair.Donor.State.State.LogEndsAtBirth = ends;
        await pair.DivideAsync();
        Assert.That(pair.Born.Row.LogEndsAtBirth, Is.EqualTo(ends));
        Assert.That(pair.BirthPins, Has.All.GreaterThan(1L), "precondition: the log had grown since the donor's birth");

        // As it was found: a low position stored, the next record gone, no usable birth position.
        pair.Born.EditRow(row =>
        {
            row.BirthReadPositions = null;
            row.ProjectionCheckpointOffset = 0;
            row.ProjectionCheckpointOffsetAssigned = true;
            row.ProjectionCheckpointOffsetsByPartition = [0, 0];
        });
        pair.TrimTo([1, 1]);

        if (donorKnows)
        {
            await pair.ReopenBornAsync();
            await pair.AssertServesMovedRowsAsync();
            pair.Born.EditRow(row => row.ProjectionCheckpointOffsetsByPartition = [0, 0]);
            pair.TrimTo([2, 2]);
        }

        await pair.AssertRefusesAsync();
    }

    /// <summary>A row as v10.6.0 stores it: no birth position. The log is trimmed as far as its snapshot covers it.</summary>
    [Test]
    public async Task Healthy_leaf_of_an_older_build_opens_after_the_trim_its_snapshot_allows()
    {
        var leaf = await CoveredLeafAsync();
        Assert.That(leaf.Row.BirthReadPositions, Is.Null, "precondition: as v10.6.0 leaves it");
        AppendUnsaved(leaf, 0, 3);
        for (var p = 0; p < DeferredWorkPartitions; p++)
            leaf.Wal[p].TrimThrough(leaf.Stored!.SnapshotOffsetsByPartition![p]);

        for (var restart = 0; restart < 3; restart++)
        {
            await AssertServesAsync(leaf, partition: 0, count: 3, "new");
            await AssertServesAsync(leaf, partition: 1, count: 4, "old");
        }
    }

    [Test]
    public async Task New_leaf_on_a_trimmed_log_opens()
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, DetectsTrim = true };
        leaf.Wal[0].GrowTo(20, o => BuildCommittedSet($"other{o}", DeferredWorkValue("another leaf's"), hlcPhysical: 100));
        leaf.Wal[0].TrimThrough(18);
        AppendUnsaved(leaf, 0, 4);

        await AssertServesAsync(leaf, partition: 0, count: 4, "new");
    }

    /// <summary>
    /// The replay coordinator keeps pages in memory and does not know when the log is trimmed. A leaf
    /// that has stored nothing reads from the start, so it can be given records that are gone. When its
    /// read is interrupted there, it must not have stored a position below the oldest record: the
    /// records between would be missing at the next opening, although the leaf never needed them.
    /// </summary>
    [TestCase(true, false)]
    [TestCase(true, true)]
    [TestCase(false, true)]
    public async Task Leaf_that_was_given_trimmed_records_opens_after_an_interrupted_read(bool storesOnTheWay, bool closedCleanly)
    {
        var leaf = new DeferredWorkLeaf
        {
            WritesLog = true,
            DetectsTrim = true,
            PersistInterval = storesOnTheWay ? TimeSpan.Zero : TimeSpan.FromHours(1),
        };
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        var wal = leaf.Wal[0];
        wal.GrowTo(20, o => BuildCommittedSet($"other{o}", DeferredWorkValue("another leaf's"), hlcPhysical: 100));
        AppendUnsaved(leaf, 0, 4);
        wal.MaxRecordsPerSlice = 4;
        wal.TrimWatermark = 15; // The records stay readable, as pages in memory do.
        var reads = 0;
        wal.OnRead = () => ++reads == 3 ? throw new TimeoutException("the log did not answer") : Task.CompletedTask;

        await Assert.ThatAsync(leaf.ActivateAsync, Throws.InstanceOf<TimeoutException>(), "precondition: the read is interrupted");
        if (closedCleanly)
        {
            await ((IGrainBase)leaf.Grain).OnDeactivateAsync(
                new DeactivationReason(DeactivationReasonCode.ShuttingDown, "restart"), CancellationToken.None);
        }

        wal.OnRead = null;
        wal.TrimThrough(15);

        for (var restart = 0; restart < 2; restart++)
            await AssertServesAsync(leaf, partition: 0, count: 4, "new");
    }

    /// <summary>
    /// The row has a position, but no snapshot was ever stored, so the leaf reads from the start again. A
    /// snapshot taken on the way claims what was read so far, not the row's position.
    /// </summary>
    [Test]
    public async Task Leaf_with_a_position_stores_no_snapshot_that_claims_trimmed_records()
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, DetectsTrim = true };
        var wal = leaf.Wal[0];
        wal.GrowTo(20, o => BuildCommittedSet($"other{o}", DeferredWorkValue("another leaf's"), hlcPhysical: 100));
        AppendUnsaved(leaf, 0, 4);
        leaf.EditRow(row =>
        {
            row.ProjectionCheckpointOffset = 20;
            row.ProjectionCheckpointOffsetAssigned = true;
            row.ProjectionCheckpointOffsetsByPartition = [20, -1];
        });
        wal.MaxRecordsPerSlice = 4;
        wal.TrimWatermark = 15; // The records stay readable, as pages in memory do.
        var reads = 0;
        wal.OnRead = () => ++reads == 3 ? throw new TimeoutException("the log did not answer") : Task.CompletedTask;
        await Assert.ThatAsync(leaf.ActivateAsync, Throws.InstanceOf<TimeoutException>(), "precondition: the read is interrupted");
        await ((IGrainBase)leaf.Grain).OnDeactivateAsync(
            new DeactivationReason(DeactivationReasonCode.ShuttingDown, "restart"), CancellationToken.None);
        TestContext.Out.WriteLine($"COUNT stored claim {leaf.Stored?.SnapshotOffsetsByPartition?[0].ToString() ?? "none"}");
        wal.OnRead = null;
        wal.TrimThrough(15);

        for (var restart = 0; restart < 2; restart++)
            await AssertServesAsync(leaf, partition: 0, count: 4, "new");
    }

    /// <summary>
    /// The leaf is open and owns nothing in partition 0, so the log is trimmed there past its position,
    /// which it has not stored yet. What it owns in partition 1 must be stored all the same.
    /// </summary>
    [Test]
    public async Task Leaf_below_the_oldest_record_of_one_partition_still_stores_the_others([Values] bool snapshotKept)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, DetectsTrim = true, PersistInterval = TimeSpan.FromHours(1) };
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        LatticeMutation Other(long o) => BuildCommittedSet($"other{o}", DeferredWorkValue("another leaf's"), hlcPhysical: 100);
        leaf.Wal[0].GrowTo(10, Other);
        leaf.Wal[1].GrowTo(3, Other);
        await leaf.ActivateAsync();
        await leaf.Grain.GetAsync(DeferredWorkKey(1));
        Assert.That(leaf.Row.ProjectionCheckpointOffsetsByPartition ?? [-1, -1], Has.All.EqualTo(-1L), "precondition: no position is stored");
        if (snapshotKept)
            leaf.OnSave = null;
        leaf.Wal[0].GrowTo(60, Other);
        leaf.Wal[0].TrimThrough(50);
        for (var n = 0; n < 4; n++)
            await leaf.Grain.SetAsync(DeferredWorkKey(1, n), DeferredWorkValue("own"));

        await ((IGrainBase)leaf.Grain).OnDeactivateAsync(
            new DeactivationReason(DeactivationReasonCode.ShuttingDown, "restart"), CancellationToken.None);

        TestContext.Out.WriteLine($"COUNT row {string.Join(",", leaf.Row.ProjectionCheckpointOffsetsByPartition ?? [])} claims {string.Join(",", leaf.Stored?.SnapshotOffsetsByPartition ?? [])} covered {string.Join(",", leaf.Row.SnapshotCoveredPartitions ?? [])}");
        Assert.That(leaf.Row.ProjectionCheckpointOffsetsByPartition?[1], Is.GreaterThanOrEqualTo(0L), "the row has the other partition's position");
        Assert.That(leaf.Row.ProjectionCheckpointOffsetsByPartition![0], Is.EqualTo(-1L));
        if (snapshotKept)
            Assert.That(leaf.Stored?.SnapshotOffsetsByPartition, Is.Not.Null.And.ItemAt(0).EqualTo(-1L).And.ItemAt(1).GreaterThanOrEqualTo(0L));
        for (var restart = 0; restart < 2; restart++)
            await AssertServesAsync(leaf, partition: 1, count: 4, "own");
    }

    /// <summary>
    /// A leaf stores no first position below the oldest record, although its row could say with it that the leaf holds nothing
    /// there (#7029). A row above the position keeps it from saying so, and a silo of v10.6.0 that writes the row drops the word
    /// and keeps the position. Either way the leaf would refuse for a position it did not need. With neither, the word is enough.
    /// </summary>
    [Test]
    public async Task First_position_below_the_oldest_record_is_not_stored_where_the_word_would_not_last(
        [Values("a row above", "an older silo", "neither")] string what)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, DetectsTrim = true, PersistInterval = TimeSpan.FromHours(1) };
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        leaf.Map = new ShardMap { Slots = [.. Enumerable.Range(0, LatticeConstants.DefaultVirtualShardCount).Select(_ => 0)] };
        leaf.EditRow(row => (row.LowKeyInclusive, row.HighKeyExclusive) = ("key", "kez"));
        leaf.Wal[0].GrowTo(10, OtherLeafsRecord);
        await leaf.ActivateAsync();
        await leaf.Grain.GetAsync(DeferredWorkKey(0));
        leaf.Wal[0].GrowTo(60, OtherLeafsRecord);
        leaf.Wal[0].TrimThrough(50);
        var hasRowAbove = what == "a row above";
        if (hasRowAbove)
            await leaf.Grain.SetAsync(DeferredWorkKey(0), DeferredWorkValue("own"));
        await ((IGrainBase)leaf.Grain).OnDeactivateAsync(
            new DeactivationReason(DeactivationReasonCode.ShuttingDown, "restart"), CancellationToken.None);
        if (what == "an older silo")
            leaf.EditRow(row => row.HeldNothingAtPosition = null);

        await AssertServesAsync(leaf, partition: 0, count: hasRowAbove ? 1 : 0, "own");
        Assert.That(await leaf.Grain.GetAsync(DeferredWorkKey(0)), Is.EqualTo(hasRowAbove ? DeferredWorkValue("own") : null));
    }

    /// <summary>A trim between two reads of a leaf that has stored nothing takes nothing from it.</summary>
    [Test]
    public async Task Leaf_that_holds_nothing_opens_when_the_log_is_trimmed_while_it_reads()
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, DetectsTrim = true, PersistInterval = TimeSpan.FromHours(1) };
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        var wal = leaf.Wal[0];
        wal.GrowTo(20, o => BuildCommittedSet($"other{o}", DeferredWorkValue("another leaf's"), hlcPhysical: 100));
        AppendUnsaved(leaf, 0, 4);
        wal.MaxRecordsPerSlice = 4;
        var reads = 0;
        wal.OnRead = () =>
        {
            if (++reads == 2)
                wal.TrimThrough(15);
            return Task.CompletedTask;
        };

        await AssertServesAsync(leaf, partition: 0, count: 4, "new");
        wal.OnRead = null;
        await AssertServesAsync(leaf, partition: 0, count: 4, "new");
    }

    /// <summary>
    /// A leaf whose row names position 20 in partition 0, where it holds nothing, and that has rows in partition 1. No snapshot
    /// was ever stored. With <paramref name="ownRecord"/> the last record it read in partition 0 is its own.
    /// </summary>
    private static async Task<DeferredWorkLeaf> LeafWithAPositionAndNoSnapshotAsync(LatticeMutation? ownRecord = null, bool rowIsStored = true)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, DetectsTrim = true, FailRowWrites = !rowIsStored };
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        leaf.Map = new ShardMap { Slots = [.. Enumerable.Range(0, LatticeConstants.DefaultVirtualShardCount).Select(_ => 0)] };
        leaf.EditRow(row => (row.LowKeyInclusive, row.HighKeyExclusive) = ("key", "kez"));
        leaf.Wal[0].GrowTo(19, OtherLeafsRecord);
        leaf.Wal[0].GrowTo(20, o => ownRecord ?? OtherLeafsRecord(o));
        leaf.Wal[1].GrowTo(1, OtherLeafsRecord);
        AppendUnsaved(leaf, 1, 4);
        if (rowIsStored)
        {
            await leaf.ActivateAsync();
            Assert.That(leaf.Row.ProjectionCheckpointOffset, Is.EqualTo(20), "precondition: the row names a position");
        }
        else
        {
            await Assert.ThatAsync(leaf.ActivateAsync, Throws.InstanceOf<IOException>(), "precondition: the row write fails");
        }

        Assert.That(leaf.Stored, Is.Null, "precondition: no snapshot is stored");
        return leaf;
    }

    private static LatticeMutation OtherLeafsRecord(long o) =>
        BuildCommittedSet($"other{o}", DeferredWorkValue("another leaf's"), hlcPhysical: 100);

    /// <summary>
    /// Issue #7029: a leaf that holds nothing in a partition lets the log be trimmed there, and that stays so after it has stored
    /// a position and before it has stored its first snapshot. What is trimmed then was never its own.
    /// </summary>
    [Test]
    public async Task Leaf_that_holds_nothing_in_a_partition_opens_when_the_log_is_trimmed_past_its_position()
    {
        var leaf = await LeafWithAPositionAndNoSnapshotAsync();

        for (var end = 40; end <= 80; end += 40)
        {
            leaf.Wal[0].GrowTo(end, OtherLeafsRecord);
            leaf.Wal[0].TrimThrough(end - 5);
            await AssertServesAsync(leaf, partition: 1, count: 4, "new");
        }
    }

    /// <summary>A record the leaf holds below its position can be what is missing, whatever its form.</summary>
    [TestCase("row")]
    [TestCase("delete")]
    [TestCase("undecided batch")]
    public async Task Leaf_that_holds_something_below_its_position_still_refuses(string held)
    {
        var key = DeferredWorkKey(0);
        var stamp = DateTimeOffset.UtcNow.Ticks;
        var leaf = await LeafWithAPositionAndNoSnapshotAsync(held switch
        {
            "row" => BuildCommittedSet(key, DeferredWorkValue("own"), stamp),
            "delete" => new() { TreeId = MaterialiserTreeId, Kind = MutationKind.Delete, Key = key, IsTombstone = true, Timestamp = new() { WallClockTicks = stamp } },
            _ => BuildPreparedSet(Guid.NewGuid(), key, DeferredWorkValue("own"), stamp),
        });

        Assert.That(leaf.Row.HeldNothingAtPosition, Is.Null);
        leaf.Wal[0].GrowTo(40, OtherLeafsRecord);
        leaf.Wal[0].TrimThrough(35);
        await AssertRefusesToOpenAsync(leaf, "the leaf's own record may be among those that are gone");
    }

    /// <summary>
    /// The log has passed the position of an open leaf that holds nothing there. A snapshot stored for another partition would
    /// name that position, and would still do so when the row no longer says that the leaf held nothing.
    /// </summary>
    [Test]
    public async Task Snapshot_claims_no_position_below_the_oldest_record_where_the_leaf_holds_nothing()
    {
        var leaf = await LeafWithAPositionAndNoSnapshotAsync();
        leaf.Wal[0].GrowTo(40, OtherLeafsRecord);
        leaf.Wal[0].TrimThrough(35);
        leaf.OnSave = null;

        await leaf.Grain.SetAsync(DeferredWorkKey(1), DeferredWorkValue("new"));
        await ((IGrainBase)leaf.Grain).OnDeactivateAsync(
            new DeactivationReason(DeactivationReasonCode.ShuttingDown, "restart"), CancellationToken.None);

        Assert.That(leaf.Stored?.SnapshotOffsetsByPartition, Is.Not.Null.And.ItemAt(0).EqualTo(-1L).And.ItemAt(1).GreaterThanOrEqualTo(0L));
        for (var restart = 0; restart < 2; restart++)
            await AssertServesAsync(leaf, partition: 1, count: 4, "new");
    }

    /// <summary>
    /// The log does not answer when the leaf shuts down. The leaf must end all the same, or no other activation can open. Its
    /// snapshot claims nothing it could not check, and keeps what one before it has claimed.
    /// </summary>
    [Test]
    public async Task Leaf_shuts_down_and_stores_its_snapshot_when_the_log_does_not_name_its_oldest_record([Values] bool claimedBefore)
    {
        var leaf = claimedBefore ? await CoveredLeafAsync() : await LeafWithAPositionAndNoSnapshotAsync();
        var claimed = claimedBefore ? leaf.Stored!.SnapshotOffsetsByPartition![0] : -1;
        leaf.OnSave = null;
        if (claimedBefore)
            leaf.Wal[0].GrowTo(leaf.Wal[0].NewestOffset + 5, OtherLeafsRecord);
        await leaf.Grain.SetAsync(DeferredWorkKey(1), DeferredWorkValue(claimedBefore ? "old" : "new"));
        var held = new TaskCompletionSource<long>();
        var silent = true;
        leaf.Wal[0].Coordinator.GetTailOffsetAsync(Arg.Any<CancellationToken>()).Returns(
            _ => silent ? held.Task : Task.FromResult(leaf.Wal[0].TrimWatermark + 1 ?? 0));

        await ((IGrainBase)leaf.Grain).OnDeactivateAsync(
            new DeactivationReason(DeactivationReasonCode.ShuttingDown, "restart"), CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(30));

        silent = false;
        Assert.That(leaf.Stored?.SnapshotOffsetsByPartition, Is.Not.Null.And.ItemAt(1).GreaterThanOrEqualTo(0L), "the snapshot is stored");
        Assert.That(leaf.Stored!.SnapshotOffsetsByPartition![0], claimedBefore ? Is.GreaterThanOrEqualTo(claimed) : Is.EqualTo(-1L));
        leaf.Wal[0].GrowTo(80, OtherLeafsRecord);
        leaf.Wal[0].TrimThrough(claimedBefore ? leaf.Stored.SnapshotOffsetsByPartition[0] : 70);
        for (var restart = 0; restart < 2; restart++)
        {
            await AssertServesAsync(leaf, partition: 1, count: 4, claimedBefore ? "old" : "new");
            if (claimedBefore)
                await AssertServesAsync(leaf, partition: 0, count: 4, "old");
        }
    }

    /// <summary>
    /// A leaf that stops in the middle of its division may have handed over all its rows of a partition. They were its own, so
    /// it does not say that it held nothing there, and an opening refuses when the log is gone past its position. Where it never
    /// had a row it still says so, because the log is not held back for it there. Once the division is complete the new leaf
    /// answers for the rows that moved.
    /// </summary>
    [Test]
    public async Task Leaf_whose_division_was_interrupted_does_not_say_that_it_held_nothing([Values] bool interrupted)
    {
        const int moved = 0, kept = 1, never = 2;
        static string Key(int partition, int n) => DeferredWorkKey(partition, n, partitions: 3);
        var leaf = new DeferredWorkLeaf
        {
            Wal = [new(), new(), new()], WritesLog = true, DetectsTrim = true, PersistInterval = TimeSpan.FromHours(1),
            MaxLeafKeys = 8, AsyncSplits = false,
        };
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        leaf.Map = new ShardMap { Slots = [.. Enumerable.Range(0, LatticeConstants.DefaultVirtualShardCount).Select(_ => 0)] };
        leaf.EditRow(row => (row.LowKeyInclusive, row.HighKeyExclusive) = ("key", "kez"));
        var stamp = DateTimeOffset.UtcNow.Ticks;
        leaf.Wal[moved].GrowTo(4, o => BuildCommittedSet(Key(moved, 1000 + (int)o), DeferredWorkValue("own"), stamp + o));
        leaf.Wal[kept].GrowTo(4, o => BuildCommittedSet(Key(kept, (int)o), DeferredWorkValue("own"), stamp + o));
        leaf.Wal[never].GrowTo(4, OtherLeafsRecord);
        if (interrupted)
            leaf.Sibling.SetCheckpointOffsetHintsAsync(Arg.Any<long[]>()).ThrowsAsync(new IOException("the new leaf is gone"));
        await leaf.ActivateAsync();
        await leaf.Grain.GetAsync(Key(kept, 1));

        var write = async () => await leaf.Grain.SetAsync(Key(kept, 0), DeferredWorkValue("own"));
        if (interrupted)
            await Assert.ThatAsync(write, Throws.InstanceOf<IOException>(), "precondition: the division stops");
        else
            await write();
        Assert.That(leaf.Row.SplitInFlight, Is.EqualTo(interrupted), "precondition");
        var gone = Key(moved, 1001);
        await leaf.Sibling.Received().MergeEntriesAsync(Arg.Is<Dictionary<string, LwwValue<byte[]>>>(rows => rows.ContainsKey(gone)));
        await StopAsync();
        Assert.That(leaf.Row.ProjectionCheckpointOffsetsByPartition, Has.All.GreaterThanOrEqualTo(4L), "precondition: the positions are stored");
        Assert.That(leaf.Row.HeldNothingAtPosition, Is.EqualTo(new[] { !interrupted, false, true }));

        // The next opening reads the rows again, so it does not say so either.
        leaf.Wal[never].GrowTo(40, OtherLeafsRecord);
        leaf.Wal[never].TrimThrough(35);
        leaf.Wal[moved].GrowTo(10, OtherLeafsRecord);
        await leaf.ActivateAsync();
        Assert.That(await leaf.Grain.GetAsync(Key(kept, 2)), Is.EqualTo(DeferredWorkValue("own")));
        await StopAsync();
        Assert.That(leaf.Row.HeldNothingAtPosition, Is.EqualTo(new[] { !interrupted, false, true }));

        leaf.Wal[moved].GrowTo(40, OtherLeafsRecord);
        leaf.Wal[moved].TrimThrough(35);
        if (interrupted)
        {
            await AssertRefusesToOpenAsync(leaf, "the leaf may still have to hand over the rows that are gone");
            return;
        }

        await leaf.ActivateAsync();
        Assert.That(await leaf.Grain.GetAsync(Key(kept, 2)), Is.EqualTo(DeferredWorkValue("own")));

        Task StopAsync() => ((IGrainBase)leaf.Grain).OnDeactivateAsync(
            new DeactivationReason(DeactivationReasonCode.ShuttingDown, "restart"), CancellationToken.None);
    }

    /// <summary>
    /// A partition without a row and without a position is released to the log's trim, and that cannot be taken back. Not while
    /// the leaf may still have to hand over the rows it had there: it would refuse to open once its position is stored.
    /// </summary>
    [Test]
    public async Task Leaf_whose_division_was_interrupted_holds_the_log_of_the_rows_it_has_handed_over()
    {
        var rig = new LiveAdvanceRig(DeferredWorkPartitions);
        rig.FenceGate.IsPreArmOpen = true;
        await InitialiseOwnMarkerAsync(rig);
        var leaf = new DeferredWorkLeaf(rig) { WritesLog = true, PersistInterval = TimeSpan.FromHours(1), MaxLeafKeys = 8, AsyncSplits = false };
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        // The log says that only this leaf has written to it. That is enough to divide, although the leaf has no position yet.
        foreach (var wal in leaf.Wal)
        {
            wal.Shard.GetSplitCutAsync(Arg.Any<WalAppendStamp>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>())
                .Returns(_ => Task.FromResult(new WalSplitCut(wal.Head, ForeignHigh: -1, UnstampedWatermark: -1)));
        }

        IReadOnlyList<MaterialiserPinReport>? pins = null;
        leaf.Reporter.FlushDurableMaterialiserFrontierAsync(
            Arg.Any<string>(), Arg.Do<IReadOnlyList<MaterialiserPinReport>>(reports => pins = reports), Arg.Any<CancellationToken>()).Returns(true);
        leaf.Sibling.SetCheckpointOffsetHintsAsync(Arg.Any<long[]>()).ThrowsAsync(new IOException("the new leaf is gone"));
        await leaf.ActivateAsync();

        await Assert.ThatAsync(async () =>
        {
            for (var n = 0; n < 4; n++)
                await leaf.Grain.SetStampedAsync(DeferredWorkKey(0, 1000 + n), DeferredWorkValue("own"), 0, LiveAdvanceRig.Routing);
            for (var n = 0; n < 5; n++)
                await leaf.Grain.SetStampedAsync(DeferredWorkKey(1, n), DeferredWorkValue("own"), 0, LiveAdvanceRig.Routing);
        }, Throws.InstanceOf<IOException>(), "precondition: the division stops");
        Assert.That(leaf.Grain.EntriesForTest.Keys, Has.None.GreaterThanOrEqualTo(DeferredWorkKey(0, 1000)), "precondition: the rows have moved");
        Assert.That(leaf.Row.ProjectionCheckpointOffsetsByPartition ?? [-1, -1], Has.All.EqualTo(-1L), "precondition: no position is stored");

        await leaf.Grain.FlushDurableMaterialiserFrontierAsync();

        Assert.That(pins!.Select(static pin => pin.Frontier), Is.EqualTo(new[] { HybridLogicalClock.Zero, HybridLogicalClock.Zero }), "it holds both partitions");
    }

    [Test]
    public async Task Rebuild_and_a_failed_row_write_leave_no_word_that_the_leaf_held_nothing()
    {
        var leaf = await LeafWithAPositionAndNoSnapshotAsync();
        Assert.That(leaf.Row.HeldNothingAtPosition, Is.EqualTo(new[] { true }), "precondition");
        await leaf.Grain.RebuildProjectionFromWalAsync();
        Assert.That(leaf.Row.HeldNothingAtPosition, Is.Null);

        var unsaved = await LeafWithAPositionAndNoSnapshotAsync(rowIsStored: false);
        Assert.That(unsaved.State.State.HeldNothingAtPosition, Is.Null);
    }

    /// <summary>The question for the oldest record costs a read of the log's store, so a birth must not ask it.</summary>
    [Test]
    public async Task Only_a_leaf_that_read_from_the_start_asks_before_it_stores_its_first_position([Values] bool born)
    {
        var leaf = new DeferredWorkLeaf { Unborn = born, HasNoRow = born, WritesLog = true };
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        foreach (var wal in leaf.Wal)
            wal.GrowTo(20, o => BuildCommittedSet($"other{o}", DeferredWorkValue("another leaf's"), hlcPhysical: 100));
        await leaf.ActivateAsync();
        if (born)
            await leaf.CreateAsync();

        await leaf.Grain.SetAsync(DeferredWorkKey(0), DeferredWorkValue("own"));
        await leaf.Grain.GetAsync(DeferredWorkKey(0));

        var questions = leaf.Wal.Sum(w => w.Coordinator.ReceivedCalls()
            .Count(c => c.GetMethodInfo().Name == nameof(ILeafReplayCoordinatorGrain.GetTailOffsetAsync)));
        TestContext.Out.WriteLine($"COUNT born {born}: {questions} questions, row at {string.Join(",", leaf.Row.ProjectionCheckpointOffsetsByPartition ?? [])}");
        Assert.That(questions, born ? Is.Zero : Is.GreaterThan(0));
    }
}
