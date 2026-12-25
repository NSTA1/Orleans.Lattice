using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class TreeSnapshotGrainTests
{
    /// <summary>
    /// Issue #7040: a leaf on an older silo answers with live rows above its upper bound. An
    /// earlier division moved them to its next leaf, where they may be deleted by now.
    /// </summary>
    [Test]
    public Task Copy_leaves_out_rows_above_a_leafs_range([Values] bool bulkAppendPending) =>
        AssertCopiesAsync(new LeafKeyRange { HighKeyExclusive = "m" }, SnapshotMode.Offline, bulkAppendPending, keeps: bulkAppendPending);

    /// <summary>
    /// A leaf v10.6.0 left with an empty range holds the only copy of its rows. An online copy joins them with what
    /// the next leaf holds; an offline one loads each row as it is and leaves them out.
    /// </summary>
    [TestCase(SnapshotMode.Online, true)]
    [TestCase(SnapshotMode.Offline, false)]
    public Task Online_copy_keeps_the_rows_of_a_leaf_whose_range_is_empty(SnapshotMode mode, bool keeps) =>
        AssertCopiesAsync(new LeafKeyRange { LowKeyInclusive = "m", HighKeyExclusive = "m" }, mode, bulkAppendPending: false, keeps);

    private async Task AssertCopiesAsync(LeafKeyRange range, SnapshotMode mode, bool bulkAppendPending, bool keeps)
    {
        var (grain, state, reminderRegistry, grainFactory, _) = CreateGrain();
        SetupKeepalive(reminderRegistry);
        var next = GrainId.Create("leaf", Guid.NewGuid().ToString());
        var leafId = GrainId.Create("leaf", Guid.NewGuid().ToString());
        SetupShardForSnapshot(grainFactory, SourceTreeId, 0, new Dictionary<string, byte[]> { ["a"] = [1] }, leafId);
        SetupShardMocks(grainFactory, DestTreeId);
        grainFactory.GetGrain<IShardRootGrain>($"{SourceTreeId}/0").GetSamplingStatusAsync()
            .Returns(new ShardSamplingStatus { HasPendingBulkOperation = bulkAppendPending });
        SetPage(leafId, range, next, "a", "p");
        SetPage(next, new LeafKeyRange { LowKeyInclusive = "m" }, null, "t");
        state.State.InProgress = true;
        state.State.Phase = SnapshotPhase.Copy;
        state.State.ShardCount = ShardCount;
        state.State.DestinationTreeId = DestTreeId;
        state.State.Mode = mode;
        state.State.OperationId = "test-op";
        state.State.SourcePhysicalTreeId = SourceTreeId;
        List<string> copied = [];
        grainFactory.GetGrain<IShardRootGrain>($"{DestTreeId}/0")
            .BulkLoadRawAsync(Arg.Any<string>(), Arg.Do<List<LwwEntry>>(rows => copied.AddRange(rows.Select(r => r.Key)))).Returns(Task.CompletedTask);

        grainFactory.GetGrain<IShardRootGrain>($"{DestTreeId}/0")
            .MergeManyAsync(Arg.Do<Dictionary<string, LwwValue<byte[]>>>(rows => copied.AddRange(rows.Keys))).Returns(Task.CompletedTask);

        await grain.ProcessNextPhaseAsync();

        Assert.That(copied, Is.EquivalentTo(keeps ? new[] { "a", "p", "t" } : ["a", "t"]));

        void SetPage(GrainId id, LeafKeyRange range, GrainId? nextId, params string[] keys)
        {
            var leaf = Substitute.For<IBPlusLeafGrain>();
            leaf.GetLiveRawEntriesAndNextSiblingAsync().Returns(new LeafLiveRawEntriesPage
            {
                KeyRange = range,
                NextSibling = nextId,
                Entries = [.. keys.Select(k => new LwwEntry(k, new LwwValue<byte[]> { Value = [1], Timestamp = new HybridLogicalClock { WallClockTicks = 100 } }))],
            });
            grainFactory.GetGrain<IBPlusLeafGrain>(id).Returns(leaf);
        }
    }
}