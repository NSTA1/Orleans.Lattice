using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class TreeResizeGrainTests
{
    [Test]
    public async Task The_swap_tick_releases_the_alias_reservation_once_the_swap_is_persisted()
    {
        // Issue #6515: the reservation was held through reject and cleanup, so a
        // slow old-tree retirement refused a schema re-migration's cutover.
        var (grain, state, _, factory, _) = CreateGrain();
        SeedInFlightResize(state, ResizePhase.Swap);
        var deletion = factory.GetGrain<ITreeDeletionGrain>(TreeId);

        await grain.ProcessNextPhaseAsync();

        Assert.That(state.State.Phase, Is.EqualTo(ResizePhase.Reject));
        await deletion.Received(1).BeginAliasChangeAsync(Arg.Any<string>());
        await deletion.Received(1).EndAliasChangeAsync(Arg.Any<string>());
        Assert.That(state.State.AliasReservationId, Is.Null);
    }

    [Test]
    public Task A_reject_tick_releases_a_retained_reservation_and_takes_none() =>
        AssertPostSwapTickReleasesAsync(ResizePhase.Reject);

    [Test]
    public Task A_cleanup_tick_releases_a_retained_reservation_and_takes_none() =>
        AssertPostSwapTickReleasesAsync(ResizePhase.Cleanup);

    private async Task AssertPostSwapTickReleasesAsync(ResizePhase phase)
    {
        var (grain, state, _, factory, _) = CreateGrain();
        SeedInFlightResize(state, phase);
        state.State.AliasReservationId = "resize:held";
        var deletion = factory.GetGrain<ITreeDeletionGrain>(TreeId);

        await grain.ProcessNextPhaseAsync();

        await deletion.DidNotReceive().BeginAliasChangeAsync(Arg.Any<string>());
        await deletion.Received(1).EndAliasChangeAsync("resize:held");
        Assert.That(state.State.AliasReservationId, Is.Null);
    }
}
