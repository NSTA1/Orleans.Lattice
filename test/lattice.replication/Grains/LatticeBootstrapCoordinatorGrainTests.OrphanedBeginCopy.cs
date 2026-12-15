using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Replication.Grains;
using Orleans.Lattice.Replication.Tests.Fakes;

namespace Orleans.Lattice.Replication.Tests.Grains;

/// <summary>
/// Issue #6467: a begin call that times out after the resize grain recorded the
/// copy left the coordinator with no copy recorded, so the failed bootstrap never
/// aborted it, and every later kickoff, under a fresh operation id, was refused
/// as "already in progress" for as long as the orphan was held. The failure must
/// discard the copy the operation may have started.
/// </summary>
public partial class LatticeBootstrapCoordinatorGrainTests
{
    private static (
        LatticeBootstrapCoordinatorGrain Grain,
        FakePersistentState<BootstrapCoordinatorState> State,
        ITreeResizeGrain Resize,
        IReplicationHighWaterMarkGrain Hwm) CreateUnrecordedShadowBootstrap()
    {
        var fake = new FakePersistentState<BootstrapCoordinatorState>();
        Seed(fake, LatticeBootstrapState.RequestingSnapshot);
        fake.State.UseShadowCopy = true;
        fake.State.ShadowCopyTreeId = null;
        var (grain, _, factory, _, _, _, hwm, _) = Create(fake);
        var resize = factory.GetGrain<ITreeResizeGrain>(Tree);
        return (grain, fake, resize, hwm);
    }

    [Test]
    public async Task A_timed_out_begin_discards_the_copy_its_operation_may_have_started()
    {
        var (grain, fake, resize, hwm) = CreateUnrecordedShadowBootstrap();
        resize.BeginBootstrapCopyAsync(Arg.Any<string>()).ThrowsAsync(new TimeoutException("begin timed out"));
        resize.RequestBootstrapCopyAbortAsync(Arg.Any<string>()).Returns(false);

        Assert.CatchAsync<TimeoutException>(() => grain.ProcessNextPhaseAsync());

        Assert.Multiple(async () =>
        {
            Assert.That(fake.State.Phase, Is.EqualTo(LatticeBootstrapState.Failed));
            Assert.That(fake.State.InProgress, Is.True, "held in progress until the orphaned copy is discarded");
            Assert.That(fake.State.ShadowCopyTreeId, Is.EqualTo($"{Tree}/resized/test-op"));
            await resize.Received(1).RequestBootstrapCopyAbortAsync("test-op");
        });

        resize.RequestBootstrapCopyAbortAsync(Arg.Any<string>()).Returns(true);
        fake.State.NextRedriveAtUtcTicks = 0;

        await grain.ProcessNextPhaseAsync();

        Assert.Multiple(async () =>
        {
            Assert.That(fake.State.InProgress, Is.False);
            Assert.That(fake.State.ShadowCopyTreeId, Is.Null);
            await hwm.Received(1).ClearBootstrapFloorAsync(Arg.Any<CancellationToken>());
            Assert.That(await grain.TryInitiateBootstrapAsync(SourceCluster), Is.True, "a re-seed can start again");
        });
    }

    [Test]
    public async Task A_begin_refused_for_another_operation_abandons_the_discard_and_releases_the_bootstrap()
    {
        var (grain, fake, resize, _) = CreateUnrecordedShadowBootstrap();
        resize.BeginBootstrapCopyAsync(Arg.Any<string>())
            .ThrowsAsync(new InvalidOperationException("A resize or bootstrap copy is already in progress"));
        resize.RequestBootstrapCopyAbortAsync(Arg.Any<string>())
            .ThrowsAsync(new InvalidOperationException("does not match the current resize operation"));

        Assert.CatchAsync<InvalidOperationException>(() => grain.ProcessNextPhaseAsync());

        Assert.Multiple(async () =>
        {
            Assert.That(fake.State.Phase, Is.EqualTo(LatticeBootstrapState.Failed));
            Assert.That(fake.State.InProgress, Is.False);
            Assert.That(fake.State.ShadowCopyTreeId, Is.Null);
            await resize.Received(1).RequestBootstrapCopyAbortAsync("test-op");
        });
    }
}
