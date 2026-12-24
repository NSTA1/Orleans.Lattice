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
    public async Task Copy_leaves_out_rows_above_a_leafs_range([Values] bool bulkAppendPending)
    {
        var (grain, state, reminderRegistry, grainFactory, _) = CreateGrain();
        SetupKeepalive(reminderRegistry);
        var next = GrainId.Create("leaf", Guid.NewGuid().ToString());
        var leafId = GrainId.Create("leaf", Guid.NewGuid().ToString());
        SetupShardForSnapshot(grainFactory, SourceTreeId, 0, new Dictionary<string, byte[]> { ["a"] = [1] }, leafId);
        SetupShardMocks(grainFactory, DestTreeId);
        grainFactory.GetGrain<IShardRootGrain>($"{SourceTreeId}/0").GetSamplingStatusAsync()
            .Returns(new ShardSamplingStatus { HasPendingBulkOperation = bulkAppendPending });
        SetPage(leafId, new LeafKeyRange { HighKeyExclusive = "m" }, next, "a", "p");
        SetPage(next, new LeafKeyRange { LowKeyInclusive = "m" }, null, "t");
        state.State.InProgress = true;
        state.State.Phase = SnapshotPhase.Copy;
        state.State.ShardCount = ShardCount;
        state.State.DestinationTreeId = DestTreeId;
        state.State.Mode = SnapshotMode.Offline;
        state.State.OperationId = "test-op";
        state.State.SourcePhysicalTreeId = SourceTreeId;
        List<string> copied = [];
        grainFactory.GetGrain<IShardRootGrain>($"{DestTreeId}/0")
            .BulkLoadRawAsync(Arg.Any<string>(), Arg.Do<List<LwwEntry>>(rows => copied.AddRange(rows.Select(r => r.Key)))).Returns(Task.CompletedTask);

        await grain.ProcessNextPhaseAsync();

        Assert.That(copied, Is.EquivalentTo(bulkAppendPending ? new[] { "a", "p", "t" } : ["a", "t"]));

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