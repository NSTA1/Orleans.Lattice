using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    private static int ClassifyCalls(ILatticeFallOffLogDetector detector) =>
        detector.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(ILatticeFallOffLogDetector.ClassifyAsync));

    [Test]
    public async Task DriveStarvedCheckpointAsync_skips_fall_off_classification_when_the_leaf_owes_nothing()
    {
        // Issue #6787: a drive whose checkpoint already sits at the partition head
        // cannot be found stale, yet it classified while holding a replay permit,
        // and that tail read saturated the surviving silo's permits after a silo loss.
        var wal = new GrowingWal();
        var detector = Substitute.For<ILatticeFallOffLogDetector>();
        detector.ClassifyAsync(Arg.Any<string>(), Arg.Any<int>(), Arg.Any<long>(),
                Arg.Any<TimeSpan>(), Arg.Any<ResolvedLatticeOptions>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(FallOffLogDecision.TailReplay));
        var (grain, state, _, _) = CreateCoalescingLeafWithPinCapture(wal.Coordinator, detector);
        wal.GrowTo(3);
        await ActivateAsync(grain);
        await grain.DriveStarvedCheckpointAsync();
        var drained = ClassifyCalls(detector);

        await grain.DriveStarvedCheckpointAsync();

        Assert.That(ClassifyCalls(detector), Is.EqualTo(drained),
            "a drive with nothing to replay must not read the partition tail");

        wal.GrowTo(5);
        await grain.DriveStarvedCheckpointAsync();

        Assert.Multiple(() =>
        {
            Assert.That(ClassifyCalls(detector), Is.GreaterThan(drained),
                "a drive that owes records must still classify");
            Assert.That(state.State.ProjectionCheckpointOffset, Is.EqualTo(5L));
        });
    }
}
