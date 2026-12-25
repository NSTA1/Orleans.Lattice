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
        Func<TreeSnapshotGrain> Restart);

    /// <summary>One shard with a leaf that holds "a" and <paramref name="oldLeaf"/>, and the leaf it divides into at "m".</summary>
    private static DividingCopy CreateDividingCopy(
        SnapshotMode mode, LwwEntry oldLeaf, LwwEntry[] newLeaf, bool isDividing = true, bool endsBeforeTheOldLeafIsAsked = false)
    {
        var (grain, state, reminderRegistry, grainFactory, options) = CreateGrain();
        SetupKeepalive(reminderRegistry);
        var (oldId, newId) = (GrainId.Create("leaf", Guid.NewGuid().ToString()), GrainId.Create("leaf", Guid.NewGuid().ToString()));
        SetupShardForSnapshot(grainFactory, SourceTreeId, 0, new Dictionary<string, byte[]> { ["a"] = [1] }, oldId);
        SetupShardMocks(grainFactory, DestTreeId);
        List<LwwEntry> oldRows = [LiveRow("a", 100), oldLeaf];
        var newRows = newLeaf.ToList();
        var old = SetLeaf(oldId, new LeafKeyRange { HighKeyExclusive = isDividing ? null : "m" }, newId, oldRows);
        SetLeaf(newId, new LeafKeyRange { LowKeyInclusive = "m" }, null, newRows);
        old.GetDeltaSinceForSlotsAndNextSiblingAsync(Arg.Any<VersionVector>(), Arg.Any<int[]>(), Arg.Any<int>()).Returns(call =>
        {
            if (endsBeforeTheOldLeafIsAsked)
            {
                oldRows.Remove(oldLeaf);
                newRows.RemoveAll(row => row.Key == oldLeaf.Key);
                newRows.Add(oldLeaf);
            }

            var slots = call.Arg<int[]>();
            return new LeafDeltaPage
            {
                Delta = new StateDelta
                {
                    Version = new VersionVector(),
                    Entries = oldRows.Where(row => slots.Contains(ShardMap.GetVirtualSlot(row.Key, call.Arg<int>())))
                        .ToDictionary(row => row.Key, row => row.ToLwwValue()),
                },
            };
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
        return new DividingCopy(grain, state, old, destination, copied, Restart);

        TreeSnapshotGrain Restart()
        {
            var context = Substitute.For<IGrainContext>();
            context.GrainId.Returns(GrainId.Create("snapshot", SourceTreeId));
            return new TreeSnapshotGrain(
                context, grainFactory, reminderRegistry, options, TestOptionsResolver.ForFactory(grainFactory, new LatticeOptions()),
                NullLogger<TreeSnapshotGrain>.Instance, state);
        }

        IBPlusLeafGrain SetLeaf(GrainId id, LeafKeyRange range, GrainId? next, List<LwwEntry> rows)
        {
            var leaf = Substitute.For<IBPlusLeafGrain>();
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
