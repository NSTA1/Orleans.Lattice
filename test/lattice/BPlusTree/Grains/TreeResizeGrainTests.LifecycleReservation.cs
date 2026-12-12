using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class TreeResizeGrainTests
{
    [Test]
    public async Task Timer_pass_reserves_legacy_in_flight_work_before_driving_the_snapshot()
    {
        var (grain, state, _, factory, _) = CreateGrain();
        state.State.InProgress = true;
        state.State.Phase = ResizePhase.Snapshot;
        state.State.OldPhysicalTreeId = TreeId;
        var deletion = factory.GetGrain<ITreeDeletionGrain>(TreeId);
        deletion.BeginAliasChangeAsync(Arg.Any<string>())
            .ThrowsAsync(new IOException("reservation unavailable"));
        var snapshot = factory.GetGrain<ITreeSnapshotGrain>(TreeId);
        snapshot.RunSnapshotSliceAsync().Returns(true);

        await grain.ProcessNextPhaseAsync();

        var reservationId = state.State.AliasReservationId;
        Assert.That(reservationId, Is.Not.Null);
        Assert.That(state.State.Phase, Is.EqualTo(ResizePhase.Snapshot));
        await snapshot.DidNotReceive().RunSnapshotSliceAsync();
        deletion.BeginAliasChangeAsync(Arg.Any<string>()).Returns(Task.CompletedTask);

        await grain.ProcessNextPhaseAsync();

        await deletion.Received(2).BeginAliasChangeAsync(reservationId!);
        await snapshot.Received(1).RunSnapshotSliceAsync();
        Assert.That(state.State.Phase, Is.EqualTo(ResizePhase.Swap));
    }

    [Test]
    public async Task Phase_ticks_reserve_the_lifecycle_once_per_activation_rather_than_once_per_tick()
    {
        var (grain, state, reminderRegistry, factory, _) = CreateGrain();
        SetupKeepalive(reminderRegistry);
        state.State.InProgress = true;
        state.State.Phase = ResizePhase.Snapshot;
        state.State.NewMaxLeafKeys = 256;
        state.State.NewMaxInternalChildren = 64;
        state.State.OperationId = "elide";
        state.State.ShardCount = ShardCount;
        state.State.SnapshotTreeId = $"{TreeId}/resized/elide";
        state.State.OldPhysicalTreeId = TreeId;
        var snapshot = factory.GetGrain<ITreeSnapshotGrain>(TreeId);
        snapshot.RunSnapshotSliceAsync().Returns(false, false, true);

        for (var tick = 0; tick < 3; tick++) await grain.ProcessNextPhaseAsync();

        Assert.That(state.State.Phase, Is.EqualTo(ResizePhase.Swap));
        var deletion = factory.GetGrain<ITreeDeletionGrain>(TreeId);
        var reservationId = state.State.AliasReservationId!;
        await deletion.Received(1).BeginAliasChangeAsync(reservationId);

        // A fresh activation over the same persisted reservation must confirm it again once.
        var (reactivated, _, reactivatedReminders, reactivatedFactory, _) = CreateGrain(existingState: state);
        SetupKeepalive(reactivatedReminders);
        await reactivated.ProcessNextPhaseAsync();
        await reactivatedFactory.GetGrain<ITreeDeletionGrain>(TreeId).Received(1)
            .BeginAliasChangeAsync(reservationId);
    }

    [Test]
    public void External_idle_pass_cannot_release_a_control_plane_reservation()
    {
        var services = Substitute.For<IServiceProvider>();
        services.GetService(typeof(LatticeInternalOriginEnforcementMarker))
            .Returns(new LatticeInternalOriginEnforcementMarker());
        var (grain, state, _, _, _) = CreateGrain(activationServices: services);
        state.State.AliasReservationId = "resize:orphan";
        Assert.ThrowsAsync<LatticeAuthorizationDeniedException>(() => grain.RunResizePassAsync());
        Assert.That(state.State.AliasReservationId, Is.EqualTo("resize:orphan"));
        Assert.That(state.WriteCount, Is.Zero);
    }

    [Test]
    public async Task Idle_pass_releases_a_persisted_orphan_reservation_after_reactivation()
    {
        var (grain, state, _, factory, _) = CreateGrain();
        state.State.AliasReservationId = "resize:orphan";
        await grain.RunResizePassAsync();
        await factory.GetGrain<ITreeDeletionGrain>(TreeId).Received(1)
            .EndAliasChangeAsync("resize:orphan");
        Assert.That(state.State.AliasReservationId, Is.Null);
    }

    [Test]
    public async Task Failed_release_retains_the_id_for_the_next_idle_pass()
    {
        var (grain, state, _, factory, _) = CreateGrain();
        state.State.AliasReservationId = "resize:orphan";
        var deletion = factory.GetGrain<ITreeDeletionGrain>(TreeId);
        deletion.EndAliasChangeAsync("resize:orphan").ThrowsAsync(new IOException("unavailable"));
        Assert.ThrowsAsync<IOException>(() => grain.RunResizePassAsync());
        Assert.That(state.State.AliasReservationId, Is.EqualTo("resize:orphan"));
        deletion.EndAliasChangeAsync("resize:orphan").Returns(Task.CompletedTask);
        await grain.RunResizePassAsync();
        Assert.That(state.State.AliasReservationId, Is.Null);
    }

    [Test]
    public async Task A_phase_tick_releases_the_reservation_an_interrupted_completion_left_and_then_reports_idle()
    {
        // Issue #4527: a completion persisted but interrupted before its release
        // keeps the keepalive loop armed, and the next tick releases.
        var (grain, state, _, factory, _) = CreateGrain();
        state.State.InProgress = false;
        state.State.Complete = true;
        state.State.AliasReservationId = "resize:stranded";
        await state.WriteStateAsync();

        Assert.That(await grain.IsIdleAsync(), Is.False, "the stranded reservation is still held");

        await grain.ProcessNextPhaseAsync();

        await factory.GetGrain<ITreeDeletionGrain>(TreeId).Received(1).EndAliasChangeAsync("resize:stranded");
        Assert.That(state.State.AliasReservationId, Is.Null);
        Assert.That(await grain.IsIdleAsync(), Is.True);
    }

    [Test]
    public async Task Completion_releases_the_reservation_before_it_reports_idle()
    {
        var (grain, state, _, factory, _) = CreateGrain();
        state.State.InProgress = true;
        state.State.AliasReservationId = "resize:running";
        await state.WriteStateAsync();
        var deletion = factory.GetGrain<ITreeDeletionGrain>(TreeId);
        var idleWhenReleased = true;
        deletion.EndAliasChangeAsync("resize:running").Returns(async _ =>
        {
            idleWhenReleased = await grain.IsIdleAsync();
        });

        await grain.CompleteResizeAsync();

        Assert.That(idleWhenReleased, Is.False, "a completion must not read as idle while it still holds the reservation");
        Assert.That(state.State.AliasReservationId, Is.Null);
        Assert.That(await grain.IsIdleAsync(), Is.True);
    }

    [Test]
    public void Resize_and_undo_refuse_when_lifecycle_cannot_be_reserved()
    {
        var (grain, _, _, factory, _) = CreateGrain();
        factory.GetGrain<ITreeDeletionGrain>(TreeId).BeginAliasChangeAsync(Arg.Any<string>())
            .ThrowsAsync(new InvalidOperationException("logically deleted"));
        Assert.ThrowsAsync<InvalidOperationException>(() => grain.ResizeAsync(64, 64));
        Assert.ThrowsAsync<InvalidOperationException>(() => grain.UndoResizeAsync());
    }
}
