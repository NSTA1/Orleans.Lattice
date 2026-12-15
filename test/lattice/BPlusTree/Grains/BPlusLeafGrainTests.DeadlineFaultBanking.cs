using System.Text;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Regression coverage for issue #6767: a cold WAL replay interrupted by a
/// slice-read deadline banked nothing, so the barrier's re-armed retry
/// restarted from -1 every time. On a silo saturated by a failover every attempt
/// hit the deadline at roughly the same distance, the leaf never converged, and
/// writes routed to it were never acknowledged.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task Deadline_faulted_cold_replay_banks_the_re_read_frontier_as_durable_snapshot_coverage()
    {
        var store = new LeafSnapshotStorageGrain(
            Substitute.For<IGrainContext>(),
            new FakePersistentState<LeafSnapshotBlob>());

        var slice = new List<CommitLogSliceEntry>
        {
            new(10L, BuildCommittedSet("dl-a", Encoding.UTF8.GetBytes("v-a"), treeId: ColdBankTreeId)),
            new(20L, BuildCommittedSet("dl-b", Encoding.UTF8.GetBytes("v-b"), treeId: ColdBankTreeId)),
            new(ColdBankReReachedOffset, BuildCommittedSet("dl-c", Encoding.UTF8.GetBytes("v-c"), treeId: ColdBankTreeId)),
        };
        ReachableWalFixture.EnsureReachable(90L, slice);

        var reads = 0;
        var partition0 = Substitute.For<ILeafReplayCoordinatorGrain>();
        partition0.GetHeadOffsetAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult(90L));
        partition0.GetTailOffsetAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult(0L));
        partition0.ReadSliceAsync(Arg.Any<long>(), Arg.Any<long>(), Arg.Any<int>(), Arg.Any<CancellationToken>())
            .Returns(_ => Interlocked.Increment(ref reads) == 1
                ? Task.FromResult<IReadOnlyList<CommitLogSliceEntry>>(slice)
                : throw new ReplaySliceReadDeadlineExceededException(
                    ColdBankTreeId, 0, ColdBankReReachedOffset, TimeSpan.FromSeconds(20)));

        var partition1 = Substitute.For<ILeafReplayCoordinatorGrain>();
        partition1.GetHeadOffsetAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult(400L));
        partition1.GetTailOffsetAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult(0L));
        partition1.ReadSliceAsync(Arg.Any<long>(), Arg.Any<long>(), Arg.Any<int>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<IReadOnlyList<CommitLogSliceEntry>>(Array.Empty<CommitLogSliceEntry>()));

        var leaf = CreateColdBankLeaf(
            store,
            walPartitions: 2,
            partition0,
            partition1,
            new[] { ColdBankReachedCheckpoint, ColdBankUnreachedCheckpoint });

        Assert.ThrowsAsync<ReplaySliceReadDeadlineExceededException>(
            async () => await LeafActivationHarness.ActivateAsync(leaf, CancellationToken.None),
            "the deadline fault must still fail the activation; banking makes it survivable, not silent");

        var banked = await store.LoadAsync(default);

        Assert.That(banked, Is.Not.Null,
            "a cold replay faulted by a slice-read deadline MUST bank the prefix it already re-read, or the "
            + "re-armed retry restarts from -1 and a saturated silo never converges the leaf (issue #6767)");
        Assert.That(banked!.SnapshotOffsetsByPartition![0], Is.EqualTo(ColdBankReReachedOffset));
        Assert.That(banked.SnapshotOffsetsByPartition[1], Is.EqualTo(-1L),
            "a partition the faulted rebuild never re-read must stay uncovered");
    }
}
