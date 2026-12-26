using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7104: a delete lands on the old leaf of a division after the key's older, live row has gone
/// to the new leaf. The copy reads live rows only, so it has to ask the old leaf for the delete.
/// </summary>
public partial class TreeSnapshotGrainTests
{
    [Test]
    public async Task Copy_leaves_out_a_row_of_the_new_leaf_that_the_dividing_leaf_holds_as_deleted(
        [Values(SnapshotMode.Online, SnapshotMode.Offline)] SnapshotMode mode, [Values] bool hasExpired)
    {
        var h = CreateDividingCopy(mode, oldLeaf: DeletedRow("p", 200, hasExpired), newLeaf: [LiveRow("p", 100), LiveRow("t", 100)]);

        await h.Grain.ProcessNextPhaseAsync();

        Assert.That(h.Copied, Is.EquivalentTo(new[] { ("a", 100L), ("t", 100L) }));
    }

    [Test]
    public async Task Copy_keeps_a_row_of_the_new_leaf_that_is_newer_than_the_delete_on_the_dividing_leaf(
        [Values(SnapshotMode.Online, SnapshotMode.Offline)] SnapshotMode mode, [Values] bool hasExpired)
    {
        var h = CreateDividingCopy(mode, oldLeaf: DeletedRow("p", 200, hasExpired), newLeaf: [LiveRow("p", 300)]);

        await h.Grain.ProcessNextPhaseAsync();

        Assert.That(h.Copied, Is.EquivalentTo(new[] { ("a", 100L), ("p", 300L) }));
    }

    [Test]
    public async Task Copy_leaves_the_row_out_when_the_division_ends_while_it_is_read(
        [Values(SnapshotMode.Online, SnapshotMode.Offline)] SnapshotMode mode)
    {
        // The delete goes to the new leaf after that leaf was read, and before the old one is asked.
        var h = CreateDividingCopy(mode, oldLeaf: DeletedRow("p", 200, hasExpired: false), newLeaf: [LiveRow("p", 100), LiveRow("t", 100)], endsBeforeTheOldLeafIsAsked: true);

        await h.Grain.ProcessNextPhaseAsync();

        Assert.That(h.Copied, Is.EquivalentTo(new[] { ("a", 100L), ("t", 100L) }));
    }

    [Test]
    public async Task Copy_asks_no_leaf_for_its_deletes_when_none_is_dividing()
    {
        var h = CreateDividingCopy(SnapshotMode.Online, oldLeaf: DeletedRow("b", 200, hasExpired: false), newLeaf: [LiveRow("t", 100)], isDividing: false);

        await h.Grain.ProcessNextPhaseAsync();

        Assert.That(h.Copied, Is.EquivalentTo(new[] { ("a", 100L), ("t", 100L) }));
        await h.OldLeaf.DidNotReceiveWithAnyArgs().GetDeltaSinceForSlotsAndNextSiblingAsync(null!, null!, 0);
    }

    /// <summary>
    /// Issue #7108: a prepare of "p" at 200 stays on the old leaf, and the row it replaces is on the new
    /// one. The newer of the two counts, and only a committed batch counts at all.
    /// </summary>
    [TestCase(nameof(TxStatus.Committed), false, 100, ExpectedResult = "a100 p200")]
    [TestCase(nameof(TxStatus.Committed), false, 300, ExpectedResult = "a100 p300")]
    [TestCase(nameof(TxStatus.Committed), true, 100, ExpectedResult = "a100")]
    [TestCase(nameof(TxStatus.Committed), true, 300, ExpectedResult = "a100 p300")]
    [TestCase(nameof(TxStatus.InFlight), false, 100, ExpectedResult = "a100 p100")]
    [TestCase(nameof(TxStatus.InFlight), true, 100, ExpectedResult = "a100 p100")]
    [TestCase(nameof(TxStatus.Aborted), true, 100, ExpectedResult = "a100 p100")]
    [TestCase(nameof(TxStatus.Indeterminate), true, 100, ExpectedResult = "a100 p100")]
    [TestCase(nameof(TxStatus.Committed), true, 100, true, ExpectedResult = "a100 p100")]
    [TestCase(nameof(TxStatus.Committed), false, 100, true, ExpectedResult = "a100 p100")]
    [TestCase(nameof(TxStatus.Committed), false, 300, false, "deleted", ExpectedResult = "a100")]
    [TestCase(nameof(TxStatus.Committed), false, 300, false, "expired", ExpectedResult = "a100")]
    [TestCase(nameof(TxStatus.Committed), false, 300, false, "deleted", true, ExpectedResult = "a100")]
    [TestCase(nameof(TxStatus.Committed), false, 100, false, "deleted", ExpectedResult = "a100 p200")]
    [TestCase(nameof(TxStatus.Committed), false, 100, false, "expired", ExpectedResult = "a100 p200")]
    public async Task<string> Offline_copy_takes_a_committed_prepare_for_a_row_on_another_leaf(
        string decision, bool deletes, long rowOnNewLeaf, bool isSuperseded = false, string kind = "live", bool isDividing = false)
    {
        var row = kind == "live" ? LiveRow("p", rowOnNewLeaf) : DeletedRow("p", rowOnNewLeaf, hasExpired: kind == "expired");
        var h = CreateDividingCopy(SnapshotMode.Offline, oldLeaf: null, newLeaf: [row], isDividing: isDividing);
        StubDecisions(h.GrainFactory, SourceTreeId, Enum.Parse<TxStatus>(decision));
        h.OldLeaf.GetPendingMutationsForSlotsAsync(Arg.Any<int[]>(), Arg.Any<int>())
            .Returns([PreparedValue("p", 200) with { Value = deletes ? null : [2], IsTombstone = deletes, SupersededByRow = isSuperseded }]);
        List<LwwEntry> loaded = [];
        h.Destination.BulkLoadRawAsync(Arg.Any<string>(), Arg.Do<List<LwwEntry>>(loaded.AddRange)).Returns(Task.CompletedTask);

        await h.Grain.ProcessNextPhaseAsync();

        return string.Join(' ', loaded.Select(row => $"{row.Key}{row.Timestamp.WallClockTicks}"));
    }

    /// <summary>
    /// The old leaf holds a prepare of "p" and a later delete when it is asked for its prepares. The division
    /// then takes the delete to the new leaf, so the old one shows the prepare's value among its live rows.
    /// </summary>
    [Test]
    public async Task Offline_copy_finds_a_later_delete_that_moves_between_the_prepares_and_the_rows([Values] bool hasExpired)
    {
        var h = CreateDividingCopy(SnapshotMode.Offline, oldLeaf: LiveRow("p", 200), newLeaf: [DeletedRow("p", 300, hasExpired)]);
        StubDecisions(h.GrainFactory, SourceTreeId, TxStatus.Committed);
        h.OldLeaf.GetPendingMutationsForSlotsAsync(Arg.Any<int[]>(), Arg.Any<int>()).Returns([PreparedValue("p", 200) with { SupersededByRow = true }]);

        await h.Grain.ProcessNextPhaseAsync();

        Assert.That(h.Copied, Is.EquivalentTo(new[] { ("a", 100L) }));
    }

    /// <summary>
    /// A batch changes a counter that is deleted later. The source joins the change into the deleted row
    /// when it carries the batch out, so the key is there again: the delete does not undo the change.
    /// </summary>
    [Test]
    public async Task Offline_copy_keeps_a_committed_change_of_a_counter_that_was_deleted_after_the_prepare([Values] bool isDividing)
    {
        var h = CreateDividingCopy(SnapshotMode.Offline, oldLeaf: null, newLeaf: [DeletedRow("p", 300, hasExpired: false)], isDividing: isDividing);
        StubDecisions(h.GrainFactory, SourceTreeId, TxStatus.Committed);
        h.OldLeaf.GetPendingMutationsForSlotsAsync(Arg.Any<int[]>(), Arg.Any<int>())
            .Returns([PreparedValue("p", 200) with { Delta = [1], Mode = LatticeMergeMode.GCounter }]);
        // It has nothing to show, so the value that came with the change stands.
        h.OldLeaf.GetVisibleRawEntriesAsync(Arg.Any<List<string>>()).Returns([null]);

        await h.Grain.ProcessNextPhaseAsync();

        Assert.That(h.Copied, Is.EquivalentTo(new[] { ("a", 100L), ("p", 200L) }));
    }

    /// <summary>The change comes with the counter as it was when it was staged. The leaf knows what has happened since (issue #7140).</summary>
    [Test]
    public async Task Offline_copy_takes_a_changed_counter_as_its_leaf_shows_it([Values] bool isDividing)
    {
        var h = CreateDividingCopy(SnapshotMode.Offline, oldLeaf: null, newLeaf: [DeletedRow("p", 300, hasExpired: false)], isDividing: isDividing);
        StubDecisions(h.GrainFactory, SourceTreeId, TxStatus.Committed);
        h.OldLeaf.GetPendingMutationsForSlotsAsync(Arg.Any<int[]>(), Arg.Any<int>())
            .Returns([PreparedValue("p", 200) with { Delta = [1], Mode = LatticeMergeMode.GCounter }]);
        h.OldLeaf.GetVisibleRawEntriesAsync(Arg.Is<List<string>>(static keys => keys.Count == 1 && keys[0] == "p")).Returns([LiveRow("p", 301)]);

        await h.Grain.ProcessNextPhaseAsync();

        Assert.That(h.Copied, Is.EquivalentTo(new[] { ("a", 100L), ("p", 301L) }));
    }

    /// <summary>
    /// Issue #7111: the snapshot has asked for the decisions once, when it had locked the source. Later
    /// ones do not count, also not after a restart, and the leaves are told so.
    /// </summary>
    [Test]
    public async Task Offline_copy_goes_by_the_decisions_that_the_snapshot_has_stored([Values] bool wasCommitted)
    {
        var h = CreateDividingCopy(SnapshotMode.Offline, oldLeaf: null, newLeaf: [LiveRow("p", 100)], isDividing: false);
        StubDecisions(h.GrainFactory, SourceTreeId, wasCommitted ? TxStatus.InFlight : TxStatus.Committed);
        var prepare = PreparedValue("p", 200);
        h.State.State.CommittedBatches = wasCommitted ? [prepare.TransactionId] : [];
        List<Guid[]?> toldToLeaves = [], toldToCopy = [];
        h.OldLeaf.GetPendingMutationsForSlotsAsync(Arg.Any<int[]>(), Arg.Any<int>()).Returns([prepare]);
        h.OldLeaf.When(leaf => leaf.GetLiveRawEntriesAndNextSiblingAsync())
            .Do(_ => toldToLeaves.Add(LatticeRegistrySnapshotContext.Current?.Keys.ToArray()));
        h.Destination.When(shard => shard.BulkLoadRawAsync(Arg.Any<string>(), Arg.Any<List<LwwEntry>>()))
            .Do(_ => toldToCopy.Add(LatticeRegistrySnapshotContext.Current?.Keys.ToArray()));

        await h.Restart().ProcessNextPhaseAsync();

        Assert.Multiple(() =>
        {
            Assert.That(h.Copied, Is.EquivalentTo(wasCommitted ? [("a", 100L), ("p", 200L), ("p", 100L)] : new[] { ("a", 100L), ("p", 100L) }));
            Assert.That(toldToLeaves, Is.EqualTo(new[] { h.State.State.CommittedBatches.ToArray() }));
            Assert.That(toldToCopy, Is.EqualTo(new Guid[]?[] { null }));
        });
    }

    [Test]
    public async Task Offline_copy_finds_a_later_delete_that_moves_while_its_leaf_is_asked([Values] bool divisionHasEnded)
    {
        // The new leaf divides between its page and its answer about deletes, and hands the delete on.
        // It names the leaf that has it before the rows move, and narrows its own range at the end.
        var h = CreateDividingCopy(
            SnapshotMode.Offline, oldLeaf: null, newLeaf: [LiveRow("n", 100), DeletedRow("p", 300, hasExpired: false)], isDividing: false, newLeafDivision: divisionHasEnded ? "ended" : "open");
        StubDecisions(h.GrainFactory, SourceTreeId, TxStatus.Committed);
        h.OldLeaf.GetPendingMutationsForSlotsAsync(Arg.Any<int[]>(), Arg.Any<int>()).Returns([PreparedValue("p", 200)]);

        await h.Grain.ProcessNextPhaseAsync();

        Assert.That(h.Copied, Is.EquivalentTo(new[] { ("a", 100L), ("n", 100L) }));
    }

    [Test]
    public async Task Online_copy_reads_no_prepares_beside_the_rows()
    {
        var h = CreateDividingCopy(SnapshotMode.Online, oldLeaf: null, newLeaf: [LiveRow("t", 100)], isDividing: false);

        await h.Grain.ProcessNextPhaseAsync();

        await h.OldLeaf.DidNotReceiveWithAnyArgs().GetPendingMutationsForSlotsAsync(null!, 0);
    }

    /// <summary>
    /// The load ends after its caller has given up, or the merge behind it fails. The older row of a
    /// key that both halves hold must still arrive: a declared counter is joined from both.
    /// </summary>
    [Test]
    public async Task A_repeated_offline_copy_still_merges_the_second_rows([Values] bool mergeFails, [Values] bool afterARestart)
    {
        var h = CreateDividingCopy(SnapshotMode.Offline, oldLeaf: LiveRow("p", 200), newLeaf: [LiveRow("p", 100)]);
        var loads = 0;
        h.Destination.BulkLoadRawAsync(Arg.Any<string>(), Arg.Any<List<LwwEntry>>())
            .Returns(_ => ++loads == 1 && !mergeFails ? Task.FromException(new TimeoutException()) : Task.CompletedTask);
        List<(string, long)> merged = [];
        var merges = 0;
        h.Destination.MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>()).Returns(call =>
        {
            if (++merges == 1 && mergeFails) return Task.FromException(new TimeoutException());
            merged.AddRange(call.Arg<Dictionary<string, LwwValue<byte[]>>>().Select(row => (row.Key, row.Value.Timestamp.WallClockTicks)));
            return Task.CompletedTask;
        });
        await h.Grain.ProcessNextPhaseAsync();
        Assert.That(h.State.State.ShardRetries, Is.EqualTo(1), "precondition: the copy is repeated");

        h.Destination.GetBulkOperationStatusAsync(Arg.Any<string>()).Returns(BulkOperationStatus.Completed);
        await (afterARestart ? h.Restart() : h.Grain).ProcessNextPhaseAsync();

        Assert.Multiple(() =>
        {
            Assert.That(merged, Is.EqualTo(new[] { ("p", 100L) }));
            Assert.That(loads, Is.EqualTo(1), "the completed load is not issued again");
            Assert.That(h.State.State.Phase, Is.EqualTo(SnapshotPhase.Unmark));
        });
    }

    private static PendingMutationSnapshot PreparedValue(string key, long stamp) => new()
    {
        TransactionId = Guid.NewGuid(),
        Key = key,
        Value = [2],
        Timestamp = new HybridLogicalClock { WallClockTicks = stamp },
    };

    private static LwwEntry LiveRow(string key, long stamp) =>
        new(key, new LwwValue<byte[]> { Value = [1], Timestamp = new HybridLogicalClock { WallClockTicks = stamp } });

    private static LwwEntry DeletedRow(string key, long stamp, bool hasExpired) => new(key, new LwwValue<byte[]>
    {
        Value = hasExpired ? [1] : null,
        IsTombstone = !hasExpired,
        ExpiresAtTicks = hasExpired ? 1 : 0,
        Timestamp = new HybridLogicalClock { WallClockTicks = stamp },
    });

    private sealed record DividingCopy(
        TreeSnapshotGrain Grain,
        FakePersistentState<TreeSnapshotState> State,
        IBPlusLeafGrain OldLeaf,
        IShardRootGrain Destination,
        List<(string Key, long Stamp)> Copied,
        IGrainFactory GrainFactory,
        Func<TreeSnapshotGrain> Restart);

    /// <summary>One shard with a leaf that holds "a" and <paramref name="oldLeaf"/>, and the leaf it divides into at "m".</summary>
    private static DividingCopy CreateDividingCopy(
        SnapshotMode mode, LwwEntry? oldLeaf, LwwEntry[] newLeaf, bool isDividing = true, bool endsBeforeTheOldLeafIsAsked = false,
        string? newLeafDivision = null)
    {
        var (grain, state, reminderRegistry, grainFactory, options) = CreateGrain();
        SetupKeepalive(reminderRegistry);
        var (oldId, newId) = (GrainId.Create("leaf", Guid.NewGuid().ToString()), GrainId.Create("leaf", Guid.NewGuid().ToString()));
        SetupShardForSnapshot(grainFactory, SourceTreeId, 0, new Dictionary<string, byte[]> { ["a"] = [1] }, oldId);
        SetupShardMocks(grainFactory, DestTreeId);
        var lastRows = new List<LwwEntry>();
        var lastId = GrainId.Create("leaf", Guid.NewGuid().ToString());
        List<LwwEntry> oldRows = oldLeaf is { } oldRow ? [LiveRow("a", 100), oldRow] : [LiveRow("a", 100)];
        var newRows = newLeaf.ToList();
        var old = SetLeaf(oldId, new LeafKeyRange { HighKeyExclusive = isDividing ? null : "m" }, newId, oldRows);
        SetLeaf(newId, new LeafKeyRange { LowKeyInclusive = "m" }, null, newRows, divisionWhenAsked: newLeafDivision);
        SetLeaf(lastId, new LeafKeyRange { LowKeyInclusive = "p" }, null, lastRows);
        old.GetDeltaSinceForSlotsAndNextSiblingAsync(Arg.Any<VersionVector>(), Arg.Any<int[]>(), Arg.Any<int>()).Returns(call =>
        {
            if (endsBeforeTheOldLeafIsAsked && oldLeaf is { } handedOver)
            {
                oldRows.Remove(handedOver);
                newRows.RemoveAll(row => row.Key == handedOver.Key);
                newRows.Add(handedOver);
            }

            return DeltaOf(oldRows, call.Arg<int[]>(), call.Arg<int>());
        });

        state.State.InProgress = true;
        state.State.Phase = SnapshotPhase.Copy;
        state.State.ShardCount = ShardCount;
        state.State.DestinationTreeId = DestTreeId;
        state.State.Mode = mode;
        state.State.OperationId = "test-op";
        state.State.SourcePhysicalTreeId = SourceTreeId;

        List<(string, long)> copied = [];
        var destination = grainFactory.GetGrain<IShardRootGrain>($"{DestTreeId}/0");
        destination.BulkLoadRawAsync(Arg.Any<string>(), Arg.Do<List<LwwEntry>>(rows => copied.AddRange(rows.Select(row => (row.Key, row.ToLwwValue().Timestamp.WallClockTicks)))))
            .Returns(Task.CompletedTask);
        destination.MergeManyAsync(Arg.Do<Dictionary<string, LwwValue<byte[]>>>(rows => copied.AddRange(rows.Select(row => (row.Key, row.Value.Timestamp.WallClockTicks)))))
            .Returns(Task.CompletedTask);
        return new DividingCopy(grain, state, old, destination, copied, grainFactory, Restart);

        TreeSnapshotGrain Restart()
        {
            var context = Substitute.For<IGrainContext>();
            context.GrainId.Returns(GrainId.Create("snapshot", SourceTreeId));
            return new TreeSnapshotGrain(
                context, grainFactory, reminderRegistry, options, TestOptionsResolver.ForFactory(grainFactory, new LatticeOptions()),
                NullLogger<TreeSnapshotGrain>.Instance, state);
        }

        static LeafDeltaPage DeltaOf(List<LwwEntry> rows, int[] slots, int virtualShardCount) => new()
        {
            Delta = new StateDelta
            {
                Version = new VersionVector(),
                Entries = rows.Where(row => slots.Contains(ShardMap.GetVirtualSlot(row.Key, virtualShardCount)))
                    .ToDictionary(row => row.Key, row => row.ToLwwValue()),
            },
        };

        IBPlusLeafGrain SetLeaf(GrainId id, LeafKeyRange range, GrainId? next, List<LwwEntry> rows, string? divisionWhenAsked = null)
        {
            var leaf = Substitute.For<IBPlusLeafGrain>();
            leaf.GetPendingMutationsForSlotsAsync(Arg.Any<int[]>(), Arg.Any<int>()).Returns([]);
            leaf.GetDeltaSinceForSlotsAndNextSiblingAsync(Arg.Any<VersionVector>(), Arg.Any<int[]>(), Arg.Any<int>())
                .Returns(call =>
                {
                    if (divisionWhenAsked is not null && next is null)
                    {
                        lastRows.AddRange(rows.Where(row => string.CompareOrdinal(row.Key, "p") >= 0));
                        rows.RemoveAll(row => string.CompareOrdinal(row.Key, "p") >= 0);
                        next = lastId;
                        if (divisionWhenAsked == "ended") range = range with { HighKeyExclusive = "p" };
                    }

                    return DeltaOf(rows, call.Arg<int[]>(), call.Arg<int>()) with { KeyRange = range, NextSibling = next };
                });
            leaf.GetLiveRawEntriesAndNextSiblingAsync().Returns(_ => new LeafLiveRawEntriesPage
            {
                KeyRange = range,
                NextSibling = next,
                Entries = [.. rows.Where(row => !row.ToLwwValue().IsTombstone && !row.ToLwwValue().IsExpired(DateTime.UtcNow.Ticks))],
            });
            grainFactory.GetGrain<IBPlusLeafGrain>(id).Returns(leaf);
            return leaf;
        }
    }
}
