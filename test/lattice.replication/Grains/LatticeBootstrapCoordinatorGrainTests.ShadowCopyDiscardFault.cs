using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Replication.Grains;
using Orleans.Lattice.Replication.Tests.Fakes;

namespace Orleans.Lattice.Replication.Tests.Grains;

/// <summary>
/// Issue #6340: a failed shadow-copy bootstrap discards its copy before it
/// persists the Failed pivot. A fault in that discard used to escape the catch
/// first, stranding the bootstrap mid-phase with InProgress=true so every
/// re-seed was suppressed. The pivot must persist regardless, and the discard
/// is retried until the copy is gone and a re-seed can start again.
/// </summary>
public partial class LatticeBootstrapCoordinatorGrainTests
{
    private static (
        LatticeBootstrapCoordinatorGrain Grain,
        FakePersistentState<BootstrapCoordinatorState> State,
        ITreeResizeGrain Resize,
        IReplicationHighWaterMarkGrain Hwm,
        ILatticeRegistry Registry) CreateSupersededShadowBootstrap()
    {
        var fake = new FakePersistentState<BootstrapCoordinatorState>();
        Seed(fake, LatticeBootstrapState.RequestingSnapshot);
        fake.State.UseShadowCopy = true;
        fake.State.ShadowCopyTreeId = $"{Tree}/shadow";
        var (grain, _, factory, _, _, _, hwm, _) = Create(fake);
        var resize = factory.GetGrain<ITreeResizeGrain>(Tree);
        resize.IsBootstrapCopyReadyAsync(Arg.Any<string>())
            .ThrowsAsync(new InvalidOperationException("superseded by another alias change"));
        var registry = factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        return (grain, fake, resize, hwm, registry);
    }

    [Test]
    public async Task A_timed_out_shadow_copy_discard_still_fails_the_bootstrap_and_retries_the_discard()
    {
        var (grain, fake, resize, hwm, _) = CreateSupersededShadowBootstrap();
        resize.RequestBootstrapCopyAbortAsync(Arg.Any<string>()).ThrowsAsync(new TimeoutException("abort timed out"));

        Assert.ThrowsAsync<InvalidOperationException>(() => grain.ProcessNextPhaseAsync());

        Assert.Multiple(() =>
        {
            Assert.That(fake.State.Phase, Is.EqualTo(LatticeBootstrapState.Failed));
            Assert.That(fake.State.InProgress, Is.True, "held in progress only to retry the discard");
            Assert.That(fake.State.ShadowCopyTreeId, Is.EqualTo($"{Tree}/shadow"));
            Assert.That(fake.State.ShadowCopyCutoverComplete, Is.False);
        });

        resize.RequestBootstrapCopyAbortAsync(Arg.Any<string>()).Returns(true);
        fake.State.NextRedriveAtUtcTicks = 0;

        await grain.ProcessNextPhaseAsync();

        Assert.Multiple(async () =>
        {
            Assert.That(fake.State.Phase, Is.EqualTo(LatticeBootstrapState.Failed));
            Assert.That(fake.State.InProgress, Is.False);
            Assert.That(fake.State.ShadowCopyTreeId, Is.Null);
            await hwm.Received(1).ClearBootstrapFloorAsync(Arg.Any<CancellationToken>());
            Assert.That(await grain.TryInitiateBootstrapAsync(SourceCluster), Is.True, "a re-seed can start again");
        });
    }

    [Test]
    public async Task A_faulted_bootstrap_floor_clear_keeps_the_copy_recorded_until_the_retry_clears_it()
    {
        var (grain, fake, resize, hwm, _) = CreateSupersededShadowBootstrap();
        hwm.ClearBootstrapFloorAsync(Arg.Any<CancellationToken>()).ThrowsAsync(new TimeoutException("clear timed out"));

        Assert.ThrowsAsync<InvalidOperationException>(() => grain.ProcessNextPhaseAsync());

        Assert.Multiple(() =>
        {
            Assert.That(fake.State.Phase, Is.EqualTo(LatticeBootstrapState.Failed));
            Assert.That(fake.State.InProgress, Is.True);
            Assert.That(fake.State.ShadowCopyTreeId, Is.Not.Null);
        });

        hwm.ClearBootstrapFloorAsync(Arg.Any<CancellationToken>()).Returns(Task.CompletedTask);
        fake.State.NextRedriveAtUtcTicks = 0;

        await grain.ProcessNextPhaseAsync();

        Assert.That(fake.State.InProgress, Is.False);
        await resize.Received(2).RequestBootstrapCopyAbortAsync("test-op");
    }

    [Test]
    public async Task A_pending_shadow_copy_abort_keeps_the_copy_recorded_until_the_resize_grain_reports_it_discarded()
    {
        var (grain, fake, resize, hwm, _) = CreateSupersededShadowBootstrap();
        resize.RequestBootstrapCopyAbortAsync(Arg.Any<string>()).Returns(false);

        Assert.ThrowsAsync<InvalidOperationException>(() => grain.ProcessNextPhaseAsync());

        Assert.Multiple(async () =>
        {
            Assert.That(fake.State.Phase, Is.EqualTo(LatticeBootstrapState.Failed));
            Assert.That(fake.State.InProgress, Is.True, "held in progress until the unwind finishes");
            Assert.That(fake.State.ShadowCopyTreeId, Is.EqualTo($"{Tree}/shadow"));
            await hwm.DidNotReceive().ClearBootstrapFloorAsync(Arg.Any<CancellationToken>());
        });

        resize.RequestBootstrapCopyAbortAsync(Arg.Any<string>()).Returns(true);
        fake.State.NextRedriveAtUtcTicks = 0;

        await grain.ProcessNextPhaseAsync();

        Assert.Multiple(async () =>
        {
            Assert.That(fake.State.InProgress, Is.False);
            Assert.That(fake.State.ShadowCopyTreeId, Is.Null);
            await hwm.Received(1).ClearBootstrapFloorAsync(Arg.Any<CancellationToken>());
        });
    }

    [Test]
    public async Task A_shadow_copy_abort_confirmed_within_the_window_releases_the_failed_bootstrap_inline()
    {
        var (grain, fake, resize, hwm, _) = CreateSupersededShadowBootstrap();
        grain.ShadowCopyDiscardConfirmWindow = TimeSpan.FromSeconds(30);
        resize.RequestBootstrapCopyAbortAsync(Arg.Any<string>()).Returns(false, true);

        Assert.ThrowsAsync<InvalidOperationException>(() => grain.ProcessNextPhaseAsync());

        Assert.Multiple(async () =>
        {
            Assert.That(fake.State.Phase, Is.EqualTo(LatticeBootstrapState.Failed));
            Assert.That(fake.State.InProgress, Is.False, "released once the resize grain confirmed the unwind");
            Assert.That(fake.State.ShadowCopyTreeId, Is.Null);
            await resize.Received(2).RequestBootstrapCopyAbortAsync("test-op");
            await hwm.Received(1).ClearBootstrapFloorAsync(Arg.Any<CancellationToken>());
        });
    }

    [Test]
    public async Task A_faulted_authority_check_does_not_strand_the_bootstrap_and_defers_the_discard()
    {
        var (grain, fake, resize, _, registry) = CreateSupersededShadowBootstrap();
        registry.ResolveAsync(Tree).ThrowsAsync(new TimeoutException("registry timed out"));

        Assert.CatchAsync<Exception>(() => grain.ProcessNextPhaseAsync());

        Assert.Multiple(async () =>
        {
            Assert.That(fake.State.Phase, Is.EqualTo(LatticeBootstrapState.Failed));
            Assert.That(fake.State.InProgress, Is.True);
            Assert.That(fake.State.ShadowCopyTreeId, Is.Not.Null);
            await resize.DidNotReceive().RequestBootstrapCopyAbortAsync(Arg.Any<string>());
        });
    }

    [Test]
    public async Task A_pending_discard_is_not_due_before_its_backoff_and_refuses_another_source()
    {
        var (grain, fake, resize, _, _) = CreateSupersededShadowBootstrap();
        resize.RequestBootstrapCopyAbortAsync(Arg.Any<string>()).ThrowsAsync(new TimeoutException("abort timed out"));
        Assert.ThrowsAsync<InvalidOperationException>(() => grain.ProcessNextPhaseAsync());
        resize.ClearReceivedCalls();

        fake.State.NextRedriveAtUtcTicks = DateTime.UtcNow.AddHours(1).Ticks;
        await grain.ProcessNextPhaseAsync();

        await resize.DidNotReceive().RequestBootstrapCopyAbortAsync(Arg.Any<string>());
        Assert.Multiple(async () =>
        {
            Assert.That(await grain.TryInitiateBootstrapAsync(SourceCluster), Is.False);
            Assert.ThrowsAsync<InvalidOperationException>(() => grain.TryInitiateBootstrapAsync(OtherSource));
        });
    }
}
