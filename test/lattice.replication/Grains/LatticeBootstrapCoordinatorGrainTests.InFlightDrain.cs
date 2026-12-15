using NSubstitute;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Replication.Grains;
using Orleans.Lattice.Replication.Tests.Fakes;

namespace Orleans.Lattice.Replication.Tests.Grains;

/// <summary>
/// Issue #6511: the phase tick awaited the whole snapshot drain inside one turn
/// of this non-reentrant grain. Under resize churn the per-entry applies were
/// slow, so the turn was held for many minutes and a source's re-seed request
/// (and every other non-interleaved call) timed out behind it. The tick now
/// starts the drain and observes it for a bounded window only.
/// </summary>
public partial class LatticeBootstrapCoordinatorGrainTests
{
    [Test]
    public async Task A_slow_drain_does_not_hold_the_phase_tick_and_is_observed_by_a_later_tick()
    {
        var fake = new FakePersistentState<BootstrapCoordinatorState>();
        Seed(fake, LatticeBootstrapState.RequestingSnapshot);
        var (grain, _, _, provider, _, _, _, _) = Create(fake);
        grain.DrainObservationWindow = TimeSpan.FromMilliseconds(50);

        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        provider.ExportAsync(Tree, SourceCluster, HybridLogicalClock.Zero, Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(MakeStream(Hlc(10), new VersionVector(), Blocking(release.Task))));

        var firstTick = grain.ProcessNextPhaseAsync();
        var finished = await Task.WhenAny(firstTick, Task.Delay(TimeSpan.FromSeconds(10)));
        Assert.That(finished, Is.SameAs(firstTick), "the tick must return while the drain is still blocked");
        await firstTick;
        Assert.That(fake.State.Phase, Is.Not.EqualTo(LatticeBootstrapState.IncrementalHandoff));

        // A tick while the drain is still running must not start a second export.
        await grain.ProcessNextPhaseAsync();
        await provider.Received(1).ExportAsync(Tree, SourceCluster, HybridLogicalClock.Zero, Arg.Any<CancellationToken>());

        release.TrySetResult();
        grain.DrainObservationWindow = TimeSpan.FromSeconds(10);
        await grain.ProcessNextPhaseAsync();

        Assert.That(fake.State.Phase, Is.EqualTo(LatticeBootstrapState.IncrementalHandoff));
        Assert.That(fake.State.LastAppliedHlc, Is.EqualTo(Hlc(5)));
    }

    private static async IAsyncEnumerable<SnapshotEntry> Blocking(Task gate)
    {
        await gate;
        yield return new SnapshotEntry { Key = "k", Value = new byte[] { 1 }, Timestamp = Hlc(5) };
    }
}
