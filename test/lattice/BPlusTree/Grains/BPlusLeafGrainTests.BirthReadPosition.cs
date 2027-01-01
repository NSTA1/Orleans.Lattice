using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7003: a leaf born by a division whose first snapshots all failed. Its birth pin lets the
/// log be trimmed to the donor's read position, so the leaf must never store a claim below it, and
/// must still refuse to open when a record it needs is gone.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>A leaf that divides, and the leaf it bears, on one log. The born leaf keeps no snapshot yet.</summary>
    private sealed class DividingPair
    {
        internal DeferredWorkLeaf Donor { get; }
        internal DeferredWorkLeaf Born { get; }
        internal List<SiblingInitialization> Births { get; } = [];

        /// <summary>While above 0, a transfer of moved rows fails after it was applied.</summary>
        internal int FailedTransfers { get; set; }

        /// <summary>While above 0, the donor stops before the new leaf hears of its birth.</summary>
        internal int FailedBirths { get; set; }

        internal long[] BirthPins => Births[0].WalHeadsAtBirth!;

        internal DividingPair(DeferredWorkLeaf? born = null, LatticeMergeMode? mode = null, int cap = LatticeOptions.DefaultMaxDurableUnresolvedReplayWork, string? clusterId = null)
        {
            Donor = clusterId is null ? new() { WritesLog = true, MaxLeafBytes = 4096, MergeMode = mode, Cap = cap } : new() { WritesLog = true, MaxLeafBytes = 4096, MergeMode = mode, Cap = cap, ClusterId = clusterId };
            Born = born ?? (clusterId is null ? new() { Unborn = true, WritesLog = true, DetectsTrim = true, MergeMode = mode, Cap = cap } : new() { Unborn = true, WritesLog = true, DetectsTrim = true, MergeMode = mode, Cap = cap, ClusterId = clusterId });
            for (var p = 0; p < DeferredWorkPartitions; p++)
            {
                Born.Wal[p] = Donor.Wal[p];
                Donor.Wal[p].MaxRecordsPerSlice = 1;
            }

            Born.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
            Donor.Sibling.InitializeSiblingAsync(Arg.Any<SiblingInitialization>()).Returns(call =>
            {
                if (FailedBirths-- > 0)
                    throw new IOException("the birth never arrived");
                Births.Add(call.ArgAt<SiblingInitialization>(0));
                return Born.Grain.InitializeSiblingAsync(Births[^1]);
            });
            Donor.Sibling.MergeEntriesAsync(Arg.Any<Dictionary<string, Orleans.Lattice.Primitives.LwwValue<byte[]>>>()).Returns(async call =>
            {
                await Born.Grain.MergeEntriesAsync(call.ArgAt<Dictionary<string, Orleans.Lattice.Primitives.LwwValue<byte[]>>>(0));
                if (FailedTransfers-- > 0)
                    throw new IOException("the transfer's reply was lost");
            });
            Donor.Sibling.MarkSagaShadowAsync(Arg.Any<Guid>(), Arg.Any<IReadOnlyList<string>>())
                .Returns(call => Born.Grain.MarkSagaShadowAsync(call.ArgAt<Guid>(0), call.ArgAt<IReadOnlyList<string>>(1)));
            Donor.Sibling.SetCheckpointOffsetHintsAsync(Arg.Any<long[]>())
                .Returns(call => Born.Grain.SetCheckpointOffsetHintsAsync(call.ArgAt<long[]>(0)));
        }

        /// <summary>The donor writes m00 to m07 twice, deletes m07, and has read the log unless told not to.</summary>
        internal async Task WriteAsync(bool donorHasRead = true)
        {
            await Donor.ActivateAsync();
            await Born.ActivateAsync();
            for (var i = 0; i < 16; i++)
                await Donor.Grain.SetAsync($"m{i % 8:D2}", DeferredWorkValue($"v{i}"));
            await Donor.Grain.DeleteAsync("m07");
            if (donorHasRead)
                await Donor.RestartAsync(cleanly: true);
        }

        internal async Task DivideAsync()
        {
            for (var i = 0; i < 8 && Donor.Row.HighKeyExclusive is null; i++)
                await Donor.Grain.SetAsync($"a{i}", new byte[1024]);
            Assert.That((Donor.Row.HighKeyExclusive, Donor.Row.SplitInFlight), Is.Not.EqualTo(((string?)null, true)), "precondition: the leaf divided");
        }

        internal static async Task<DividingPair> DividedAsync(bool donorHasRead = true)
        {
            var pair = new DividingPair();
            await pair.WriteAsync(donorHasRead);
            await pair.DivideAsync();
            return pair;
        }

        /// <summary>The born leaf's process is gone; it opens again and keeps only the first <paramref name="saves"/> snapshots.</summary>
        internal async Task ReopenBornAsync(int saves = 0)
        {
            Born.Crash();
            Born.OnSave = _ => saves-- > 0 ? LeafSnapshotSaveOutcome.Kept : LeafSnapshotSaveOutcome.Declined;
            await Born.ActivateAsync();
        }

        internal void TrimTo(long[] pins)
        {
            for (var p = 0; p < pins.Length; p++)
                Born.Wal[p].TrimThrough(Math.Min(pins[p], Born.Wal[p].NewestOffset));
        }

        internal async Task AssertServesMovedRowsAsync(string? except = null)
        {
            var moved = MovedRows();
            Assert.That(moved, Has.Count.GreaterThan(2), "precondition: rows moved");
            foreach (var (key, value) in moved.Where(row => row.Key != except))
                Assert.That(await Born.Grain.GetAsync(key), Is.EqualTo(value is null ? null : DeferredWorkValue(value)), key);
        }

        internal Dictionary<string, string?> MovedRows() => Enumerable.Range(0, 8)
            .Where(i => string.CompareOrdinal($"m{i:D2}", Born.Row.LowKeyInclusive) >= 0)
            .ToDictionary(i => $"m{i:D2}", i => i == 7 ? null : $"v{8 + i}");

        internal async Task AssertRefusesAsync() =>
            await Assert.ThatAsync(
                async () =>
                {
                    await ReopenBornAsync();
                    await Born.Grain.GetAsync("m06");
                },
                Throws.InstanceOf<LeafProjectionStaleException>());
    }

    [Test]
    public async Task Leaf_whose_first_saves_failed_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows()
    {
        var pair = await DividingPair.DividedAsync();
        Assert.That(pair.BirthPins, Has.Some.GreaterThan(1L), "precondition: the birth pins let the log be trimmed");

        await pair.ReopenBornAsync(saves: 1);
        Assert.That(pair.Born.Stored, Is.Not.Null, "precondition: one save succeeded on the way");
        pair.TrimTo(pair.BirthPins);

        for (var restart = 0; restart < 3; restart++)
        {
            await pair.ReopenBornAsync();
            await pair.AssertServesMovedRowsAsync();
        }
    }

    [Test]
    public async Task Every_row_a_division_moves_is_logged_again_above_the_stored_birth_position()
    {
        var pair = await DividingPair.DividedAsync();
        var positions = pair.Born.Row.BirthReadPositions!;
        Assert.That(positions, Is.EqualTo(pair.BirthPins));

        var above = new List<LatticeMutation>();
        for (var p = 0; p < positions.Length; p++)
        {
            var wal = pair.Born.Wal[p];
            wal.MaxRecordsPerSlice = int.MaxValue;
            above.AddRange((await wal.Coordinator.ReadSliceAsync(positions[p], wal.Head, 1000, CancellationToken.None)).Select(e => e.Mutation));
        }

        Assert.That(above.Where(m => m.IsMerge && m.Kind == MutationKind.Delete).Select(m => m.Key), Is.EqualTo(new[] { "m07" }), "tombstones too");
        foreach (var key in new[] { "m05", "m06" })
            Assert.That(above.Where(m => m.IsMerge && m.Key == key), Is.Not.Empty, key);
    }

    [TestCase("m06", true)]
    [TestCase("a0", false)]
    public async Task Division_stores_no_birth_position_while_a_moved_key_has_an_undecided_batch(string prepared, bool moved)
    {
        var pair = new DividingPair();
        await pair.WriteAsync();
        await PrepareAsync(pair.Donor.Grain, Guid.NewGuid(), prepared);
        await pair.DivideAsync();

        Assert.That(pair.Births[0].ReadPositionsAtBirth, moved ? Is.Null : Is.Not.Null);
        Assert.That(pair.Born.Row.BirthReadPositions, moved ? Is.Null : Is.Not.Null);
        Assert.That(pair.Born.Row.LogEndsAtBirth, moved ? Is.EqualTo(pair.BirthPins) : Is.Null, "it says instead that nothing below is its own (#7091)");
    }

    [Test]
    public async Task Record_of_another_author_that_the_donor_never_read_is_still_found_by_the_born_leaf()
    {
        // The donor opened on an empty log and has read none of it, so its head proves nothing. It reads the log
        // when a division is due, and divides with the write after that.
        var pair = new DividingPair();
        await pair.WriteAsync(donorHasRead: false);
        var partition = WalPartitionHash.Compute("m055", DeferredWorkPartitions);
        pair.Donor.Wal[partition].GrowTo(
            pair.Donor.Wal[partition].NewestOffset + 1, _ => BuildCommittedSet("m055", DeferredWorkValue("foreign"), hlcPhysical: 100));
        await pair.DivideAsync();
        Assert.That(pair.BirthPins, Has.All.GreaterThanOrEqualTo(0L), "the born leaf need not read the log from its start (#3094)");

        await pair.ReopenBornAsync();

        Assert.That(await pair.Born.Grain.GetAsync("m055"), Is.EqualTo(DeferredWorkValue("foreign")));
        await pair.AssertServesMovedRowsAsync();
    }

    /// <summary>
    /// Issue #7042. The donor divides with records left to read in the last partition. The born leaf is over its own
    /// limit, hears of its positions one partition at a time and stores a snapshot after each, and the first of these
    /// divides it: it must not take the head of the log for the partition it has no position in yet.
    /// </summary>
    [Test]
    public async Task Leaf_that_divides_while_it_hears_its_birth_positions_skips_no_record([Values] bool undecidedBatch)
    {
        var born = new DeferredWorkLeaf { Unborn = true, WritesLog = true, DetectsTrim = true, MaxLeafBytes = 1024, Timers = [] };
        var pair = new DividingPair(born);
        born.OnSave = _ => LeafSnapshotSaveOutcome.Kept;
        await pair.Donor.ActivateAsync();
        await born.ActivateAsync();
        for (var i = 0; i < 16; i++)
            await pair.Donor.Grain.SetAsync($"m{i % 8:D2}", new byte[400]);
        await pair.Donor.RestartAsync(cleanly: true);
        if (undecidedBatch)
            await PrepareAsync(pair.Donor.Grain, Guid.NewGuid(), "m07");
        const int last = DeferredWorkPartitions - 1;
        var wal = pair.Donor.Wal[last];
        var unread = Enumerable.Range(0, 200).Select(i => $"m{4 + (i / 50):D2}-{i:D3}")
            .Where(k => WalPartitionHash.Compute(k, DeferredWorkPartitions) == last).ToList();
        var from = wal.NewestOffset;
        wal.GrowTo(from + unread.Count, offset => BuildCommittedSet(unread[(int)(offset - from - 1)], DeferredWorkValue("unread"), hlcPhysical: 100));
        var second = new List<SiblingInitialization>();
        born.Sibling.InitializeSiblingAsync(Arg.Do<SiblingInitialization>(second.Add)).Returns(Task.CompletedTask);

        // It is told that the donor has ended and that the tree leads to it, or it would wait for that (issues #7084, #7095).
        born.Sibling.GetKeyRangeAndPrevSiblingAsync().Returns(new LeafPrevChainLink { DividedInto = born.Id });
        born.ShardRoot.GetDescentVerdictAsync(born.Id, Arg.Any<string?>()).Returns(DescentVerdict.Reachable);

        await pair.DivideAsync();

        Assert.That(pair.BirthPins[last], Is.LessThanOrEqualTo(from), "precondition: the donor has not read them");
        Assert.That(second, Is.Not.Empty, "precondition: the born leaf divided too");
        Assert.That(second[0].WalHeadsAtBirth![last], Is.LessThanOrEqualTo(from), "where its new half starts to read");
        born.Crash();
        await born.ActivateAsync();
        var own = unread.Where(k => string.CompareOrdinal(k, born.Row.LowKeyInclusive) >= 0 && string.CompareOrdinal(k, born.Row.HighKeyExclusive) < 0).ToList();
        Assert.That(own, Is.Not.Empty, "precondition: it keeps keys of these records");
        foreach (var key in own)
            Assert.That(await born.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue("unread")), key);
    }

    /// <summary>
    /// Issue #7042. A leaf many times over its limit opens with records left to read in every partition, and stores
    /// snapshots on the way. None of them may divide it before everything is read, or both halves skip records. Then
    /// it divides until it is within its limit, with nobody writing.
    /// </summary>
    [Test]
    public async Task Leaf_far_over_its_limit_reads_everything_before_it_divides_and_neither_half_skips_a_record([Values] bool openingCutOff)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, DetectsTrim = true };
        await leaf.ActivateAsync();
        var keys = Enumerable.Range(0, 60).Select(i => $"m{i:D2}").ToList();
        foreach (var key in keys.Take(10))
            await leaf.Grain.SetAsync(key, new byte[400]);
        await leaf.Grain.CaptureSnapshotAsync();
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        foreach (var key in keys.Skip(10))
            await leaf.Grain.SetAsync(key, new byte[400]);

        var births = new List<SiblingInitialization>();
        var handedOver = new HashSet<string>();
        leaf.Sibling.InitializeSiblingAsync(Arg.Do<SiblingInitialization>(births.Add)).Returns(Task.CompletedTask);
        leaf.Sibling.MergeEntriesAsync(Arg.Do<Dictionary<string, Orleans.Lattice.Primitives.LwwValue<byte[]>>>(rows => handedOver.UnionWith(rows.Keys))).Returns(Task.CompletedTask);
        var undivided = 0;
        leaf.OnSave = _ =>
        {
            undivided += births.Count == 0 ? 1 : 0;
            return LeafSnapshotSaveOutcome.Kept;
        };
        leaf.Crash();
        leaf.MaxLeafBytes = 2048;
        foreach (var wal in leaf.Wal)
            wal.MaxRecordsPerSlice = 1;
        if (openingCutOff)
        {
            var reads = 0;
            leaf.Wal[1].OnRead = () => ++reads == 3 ? throw new IOException("the log did not answer") : Task.CompletedTask;
            await Assert.ThatAsync(
                async () =>
                {
                    await leaf.ActivateAsync();
                    await leaf.Grain.GetAsync("m00");
                },
                Throws.Exception);
            Assert.That(births, Is.Empty, "it does not divide on the way");
            leaf.Wal[1].OnRead = null;
            leaf.Crash();
        }

        await leaf.ActivateAsync();
        await leaf.Grain.GetAsync("m00");

        Assert.That(undivided, Is.GreaterThan(1), "precondition: it stored snapshots on the way");
        Assert.That(births, Has.Count.GreaterThanOrEqualTo(3), "it goes on dividing");
        Assert.That(leaf.Grain.CacheForTest.StateBytes, Is.LessThanOrEqualTo(2048));
        for (var opening = 0; opening < 2; opening++)
        {
            var own = keys.Where(k => string.CompareOrdinal(k, leaf.Row.HighKeyExclusive) < 0).ToList();
            Assert.That(handedOver.Union(own), Is.EquivalentTo(keys), "each key is on one of the halves");
            foreach (var key in own)
                Assert.That(await leaf.Grain.GetAsync(key), Is.Not.Null, key);
            leaf.Crash();
            await leaf.ActivateAsync();
        }
    }

    /// <summary>
    /// Issue #7042. An open leaf reads on in the log, has read another author's range delete, and holds it back until it
    /// has read every partition. A write takes it over its limit then. The new leaf would start above the delete.
    /// </summary>
    [Test]
    public async Task Leaf_that_holds_a_range_delete_back_divides_only_after_it_has_applied_it()
    {
        var pair = new DividingPair();
        await pair.WriteAsync();
        pair.Donor.Wal[0].GrowTo(pair.Donor.Wal[0].NewestOffset + 1, _ => BuildDeleteRange("m05", "m06", hlcPhysical: long.MaxValue / 2, treeId: MaterialiserTreeId));
        pair.Donor.Wal[1].GrowTo(pair.Donor.Wal[1].NewestOffset + 1, _ => BuildCommittedSet(DeferredWorkKey(1), DeferredWorkValue("other"), hlcPhysical: 100));
        var (reached, go) = (new TaskCompletionSource(), new TaskCompletionSource());
        pair.Donor.Wal[1].OnRead = () =>
        {
            reached.TrySetResult();
            return go.Task;
        };
        var drive = pair.Donor.Grain.DriveStarvedCheckpointAsync();
        await reached.Task.WaitAsync(TimeSpan.FromSeconds(20));
        Assert.That(pair.Donor.State.State.UnresolvedReplayWork?.Any(e => e.Mutation.Kind == MutationKind.DeleteRange), Is.True, "precondition: it holds the delete back");

        for (var i = 0; i < 6; i++)
            await pair.Donor.Grain.SetAsync($"b{i}", new byte[1024]);
        var dividedMeanwhile = pair.Births.Count;
        go.SetResult();
        await drive;
        await pair.DivideAsync();

        Assert.That(dividedMeanwhile, Is.Zero, "it waits");
        Assert.That(string.CompareOrdinal(pair.Born.Row.LowKeyInclusive, "m05"), Is.LessThanOrEqualTo(0), "precondition: the key moved");
        await pair.ReopenBornAsync();
        Assert.That(await pair.Born.Grain.GetAsync("m05"), Is.Null, "the key stays deleted");
        Assert.That(await pair.Born.Grain.GetAsync("m06"), Is.EqualTo(DeferredWorkValue("v14")));
    }

    [Test]
    public async Task Division_repeated_after_a_failed_transfer_keeps_the_position_of_the_first_birth()
    {
        var pair = new DividingPair { FailedTransfers = 1 };
        await pair.WriteAsync();
        await Assert.ThatAsync(pair.DivideAsync, Throws.InstanceOf<IOException>());
        var first = pair.Born.Row.BirthReadPositions!;

        await pair.Donor.RestartAsync(cleanly: false);
        await pair.Donor.Grain.SetAsync("a9", DeferredWorkValue("again"));

        Assert.That(pair.Births, Has.Count.GreaterThan(1), "precondition: the division was resumed");
        Assert.That(pair.Births[1].ReadPositionsAtBirth, Is.Null, "a resumed division knows no position");
        Assert.That(pair.Born.Row.BirthReadPositions, Is.EqualTo(first));
        pair.TrimTo(first);
        await pair.ReopenBornAsync();
        await pair.AssertServesMovedRowsAsync();
    }

    [Test]
    public async Task Birth_whose_row_write_failed_keeps_no_position()
    {
        var pair = new DividingPair();
        await pair.WriteAsync();
        pair.Born.FailRowWrites = true;

        await Assert.ThatAsync(pair.DivideAsync, Throws.InstanceOf<IOException>());

        Assert.That(pair.Born.State.State.BirthReadPositions, Is.Null);
    }

    [TestCase("dropped by an older build")]
    [TestCase("another partition count")]
    public async Task Leaf_without_a_usable_birth_position_reads_the_whole_log(string why)
    {
        var pair = await DividingPair.DividedAsync();
        pair.Born.EditRow(row => row.BirthReadPositions = why.StartsWith("dropped", StringComparison.Ordinal) ? null : [.. row.BirthReadPositions!, 5]);
        foreach (var wal in pair.Born.Wal)
            wal.Coordinator.ClearReceivedCalls();

        await pair.ReopenBornAsync();

        await pair.AssertServesMovedRowsAsync();
        Assert.That(FirstReads(pair), Has.All.EqualTo(-1L));
    }

    [Test]
    public async Task Leaf_with_a_checkpoint_but_no_snapshot_starts_at_its_birth_position()
    {
        // It opens cold, so it reads from the start whatever its checkpoint says; a half snapshot of
        // that read must not claim less than the birth pin either.
        var pair = await DividingPair.DividedAsync();
        long[] stored = [.. pair.Born.Wal.Select(w => w.NewestOffset)];
        pair.Born.EditRow(row =>
        {
            row.ProjectionCheckpointOffset = stored[0];
            row.ProjectionCheckpointOffsetAssigned = true;
            row.ProjectionCheckpointOffsetsByPartition = stored;
        });
        foreach (var wal in pair.Born.Wal)
            wal.Coordinator.ClearReceivedCalls();

        await pair.ReopenBornAsync(saves: 1);

        await pair.AssertServesMovedRowsAsync();
        Assert.That(FirstReads(pair), Is.EqualTo(pair.BirthPins));
        Assert.That(pair.Born.Stored!.SnapshotOffsetsByPartition, Has.All.Matches<long>(at => at < 0 || pair.BirthPins.Any(pin => at >= pin)));
    }

    private static long[] FirstReads(DividingPair pair) =>
    [
        .. pair.Born.Wal.Select(w => (long)w.Coordinator.ReceivedCalls()
            .First(c => c.GetMethodInfo().Name == nameof(ILeafReplayCoordinatorGrain.ReadSliceAsync)).GetArguments()[0]!),
    ];

    [TestCase(0)]
    [TestCase(1)]
    public async Task Rebuilt_leaf_serves_what_the_log_holds_and_refuses_once_more_of_it_is_trimmed(int saves)
    {
        // The leaf had a snapshot, so its pins rose; the snapshot is lost and the log is trimmed.
        var pair = await DividingPair.DividedAsync();
        for (var i = 0; i < 6; i++)
            await pair.Born.Grain.SetAsync($"n{i}", DeferredWorkValue("kept"));
        long[] trimmed = [.. pair.Born.Wal.Select(w => w.NewestOffset - 2)];
        pair.TrimTo(trimmed);

        await pair.Born.Grain.RebuildProjectionFromWalAsync();
        Assert.That(pair.Born.Row.BirthReadPositions, Is.EqualTo(trimmed));
        await pair.ReopenBornAsync(saves);
        Assert.That(await pair.Born.Grain.GetAsync("n5"), Is.EqualTo(DeferredWorkValue("kept")));

        pair.TrimTo([.. pair.Born.Wal.Select(w => w.NewestOffset)]);
        await pair.AssertRefusesAsync();
    }

    [Test]
    public async Task Rebuild_keeps_a_recorded_prepare_whose_log_record_is_trimmed()
    {
        var pair = await DividingPair.DividedAsync();
        var saga = Guid.NewGuid();
        await PrepareAsync(pair.Born.Grain, saga, "n0");
        await pair.Born.Grain.DriveStarvedCheckpointAsync();
        Assert.That(pair.Born.Row.UnresolvedReplayWork?.Select(e => e.Mutation.Key), Is.EqualTo(new[] { "n0" }), "precondition: the row holds it");
        pair.TrimTo([.. pair.Born.Wal.Select(w => w.NewestOffset)]);

        await pair.Born.Grain.RebuildProjectionFromWalAsync();
        await pair.ReopenBornAsync();
        await pair.Born.Grain.ApplyTxTerminalAsync(saga, committed: true);

        Assert.That(await pair.Born.Grain.GetAsync("n0"), Is.EqualTo(DeferredWorkValue("saga")));
    }

    /// <summary>The trim hides the records between two slices; every save on the way is kept, and none may claim past them.</summary>
    [TestCase(2)]
    [TestCase(4)]
    public async Task Rebuilt_leaf_refuses_when_the_log_is_trimmed_while_it_reads(int reads)
    {
        var pair = await DividingPair.DividedAsync();
        for (var i = 0; i < 12; i++)
            await pair.Born.Grain.SetAsync($"n{i:D2}", DeferredWorkValue("kept"));
        await pair.Born.Grain.RebuildProjectionFromWalAsync();
        var wal = pair.Born.Wal[0];
        Assert.That(wal.NewestOffset - pair.BirthPins[0], Is.GreaterThan(6), "precondition: records are left to read");
        wal.OnRead = () =>
        {
            if (--reads == 0)
                wal.TrimThrough(wal.NewestOffset - 1);
            return Task.CompletedTask;
        };

        for (var attempt = 0; attempt < 3; attempt++)
        {
            await Assert.ThatAsync(
                async () =>
                {
                    await pair.ReopenBornAsync(saves: int.MaxValue);
                    await pair.Born.Grain.GetAsync("n00");
                },
                Throws.InstanceOf<LeafProjectionStaleException>());
        }
    }

    [Test]
    public async Task Rebuild_never_lowers_a_birth_position()
    {
        var pair = await DividingPair.DividedAsync();
        await pair.Born.Grain.RebuildProjectionFromWalAsync();
        Assert.That(pair.Born.Row.BirthReadPositions, Is.EqualTo(pair.BirthPins), "the log is not trimmed, the birth pins are what they were");

        await pair.ReopenBornAsync(saves: 1);
        pair.TrimTo(pair.BirthPins);
        await pair.ReopenBornAsync();
        await pair.AssertServesMovedRowsAsync();
    }

    /// <summary>A trim that read the pins before the birth may pass a low birth pin; nothing the leaf needs is gone (#7008).</summary>
    [TestCase(-1)]
    [TestCase(1)]
    public async Task Birth_position_the_log_is_trimmed_past_is_ignored_and_never_claimed(long low)
    {
        var pair = await DividingPair.DividedAsync();
        pair.Born.EditRow(row => row.BirthReadPositions = [low, low]);
        pair.TrimTo(pair.BirthPins);

        for (var restart = 0; restart < 3; restart++)
        {
            await pair.ReopenBornAsync(saves: 1);
            await pair.AssertServesMovedRowsAsync();
        }
    }

    [Test]
    public async Task Rebuild_leaves_an_unknown_birth_position_unknown()
    {
        var pair = await DividingPair.DividedAsync();
        pair.Born.EditRow(row => row.BirthReadPositions = [-1, -1]);
        await pair.ReopenBornAsync();
        pair.Born.Wal[0].TrimThrough(1);
        pair.Born.Wal[1].TrimThrough(1);

        await pair.Born.Grain.RebuildProjectionFromWalAsync();
        pair.TrimTo(pair.BirthPins);
        await pair.ReopenBornAsync();

        await pair.AssertServesMovedRowsAsync();
    }
}
