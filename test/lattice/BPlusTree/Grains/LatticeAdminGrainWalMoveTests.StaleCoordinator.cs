using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public sealed partial class LatticeAdminGrainWalMoveTests
{
    /// <summary>
    /// The silo of a move is taken for lost while it compares its last record. Another activation carries the move out, the target is live and takes writes, and the old
    /// source is reclaimed. Then the first one goes on. It must not take away what the live log has.
    /// </summary>
    [TestCase(false)]
    [TestCase(true)]
    public async Task A_move_that_another_activation_has_finished_leaves_the_live_log_alone(bool isFenced)
    {
        var harness = CheckedHarness(targetHolds: 500);
        harness.Wal.GetPublishedHeadAsync(Arg.Any<CancellationToken>()).Returns(new ValueTask<long>(isFenced ? 0 : CheckedLog));
        var reads = 0;
        harness.Source.OnRead = from =>
        {
            if (from != 498 || (harness.QuiesceCalls > 0) != isFenced || reads++ > 0)
                return;
            harness.Target.Seed(Range(500, 550));
            var live = WalPlacementPin.Create().WithPartition(0, SecondaryKey, 2);
            harness.Registry.GetWalPlacementAsync(TreeId).Returns(live);
            harness.Registry.FlipFencedWalPlacementAsync(default!, default, default!, default!).ReturnsForAnyArgs<WalPlacementPin>(_ => throw new InvalidOperationException("the placement has changed"));
            harness.Source.TrimAsync(TreeId, 0, CheckedLog - 1, CancellationToken.None);
        };

        try
        {
            await Admin(harness).ExecuteWalMoveAsync(TreeId, 0, SecondaryKey);
        }
        catch (InvalidOperationException)
        {
        }

        Assert.That(reads, Is.Not.Zero, "precondition: the other one came in between");
        Assert.That(harness.Target.Trims, Is.Empty);
        Assert.That(harness.Target.Offsets, Is.EqualTo(Enumerable.Range(0, 1_050)));
    }
}
