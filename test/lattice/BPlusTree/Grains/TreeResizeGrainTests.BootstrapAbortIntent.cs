using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class TreeResizeGrainTests
{
    // The abort request arms the phase timer, which resolves ITimerRegistry off the activation.
    private static IServiceProvider TimerServices()
    {
        var services = Substitute.For<IServiceProvider>();
        services.GetService(typeof(Orleans.Timers.ITimerRegistry)).Returns(Substitute.For<Orleans.Timers.ITimerRegistry>());
        return services;
    }

    // Issue #6444: the bootstrap-copy abort ran the whole unwind on the caller's
    // turn, so a slow snapshot abort outlasted the response timeout and starved
    // every Begin and Complete queued behind it.

    [Test]
    public async Task A_slow_snapshot_abort_is_deferred_to_the_phase_loop_and_does_not_starve_begin_or_complete()
    {
        var (grain, state, _, factory, _) = CreateGrain(activationServices: TimerServices());
        SeedHeldBootstrapCopy(state, ResizePhase.Snapshot);
        var snapshot = factory.GetGrain<ITreeSnapshotGrain>(TreeId);
        var abort = new TaskCompletionSource();
        snapshot.AbortAsync(Arg.Any<string>()).Returns(abort.Task);

        var discarded = await grain.RequestBootstrapCopyAbortAsync(BootstrapOperationId)
            .WaitAsync(TimeSpan.FromSeconds(10));

        Assert.That(discarded, Is.False);
        await snapshot.DidNotReceive().AbortAsync(Arg.Any<string>());
        Assert.ThrowsAsync<InvalidOperationException>(
            () => grain.BeginBootstrapCopyAsync(BootstrapOperationId));
        Assert.ThrowsAsync<InvalidOperationException>(
            () => grain.CompleteBootstrapCopyAsync(BootstrapOperationId));

        abort.SetResult();
        await grain.ProcessNextPhaseAsync().WaitAsync(TimeSpan.FromSeconds(10));

        await snapshot.Received(1).AbortAsync(BootstrapOperationId);
        Assert.That(state.State.InProgress, Is.False);
        Assert.That(state.State.SnapshotTreeId, Is.Null);
        Assert.That(await grain.RequestBootstrapCopyAbortAsync(BootstrapOperationId), Is.True);
    }

    [Test]
    public async Task Re_requesting_a_pending_bootstrap_copy_abort_writes_no_new_intent()
    {
        var undoState = new FakePersistentState<TreeResizeUndoState>();
        var (grain, state, _, _, _) = CreateGrain(undoState: undoState, activationServices: TimerServices());
        SeedHeldBootstrapCopy(state, ResizePhase.BootstrapHold);

        Assert.That(await grain.RequestBootstrapCopyAbortAsync(BootstrapOperationId), Is.False);
        var requestedAt = undoState.State.RequestedAtUtc;
        var writes = undoState.WriteCount;

        Assert.That(await grain.RequestBootstrapCopyAbortAsync(BootstrapOperationId), Is.False);

        Assert.That(undoState.State.RequestedOperationId, Is.EqualTo(BootstrapOperationId));
        Assert.That(undoState.State.RequestedAtUtc, Is.EqualTo(requestedAt));
        Assert.That(undoState.WriteCount, Is.EqualTo(writes));
        Assert.That(state.State.InProgress, Is.True);
    }

    [Test]
    public async Task A_bootstrap_copy_abort_for_another_operation_is_refused()
    {
        var undoState = new FakePersistentState<TreeResizeUndoState>();
        var (grain, state, _, _, _) = CreateGrain(undoState: undoState);
        SeedHeldBootstrapCopy(state, ResizePhase.BootstrapHold);

        Assert.ThrowsAsync<InvalidOperationException>(
            () => grain.RequestBootstrapCopyAbortAsync("another-op"));

        Assert.That(undoState.State.RequestedOperationId, Is.Null);
        Assert.That(state.State.InProgress, Is.True);
        Assert.That(state.State.HoldForBootstrap, Is.True);
    }

    [Test]
    public async Task A_snapshot_abort_that_never_finishes_completes_the_undo_at_its_ceiling()
    {
        var undoState = new FakePersistentState<TreeResizeUndoState>();
        var (grain, state, _, factory, _) = CreateGrain(undoState: undoState, activationServices: TimerServices());
        SeedHeldBootstrapCopy(state, ResizePhase.Snapshot);
        grain.SnapshotAbortWait = TimeSpan.FromMilliseconds(20);
        grain.SnapshotAbortMaxAttempts = 2;
        factory.GetGrain<ITreeSnapshotGrain>(TreeId).AbortAsync(Arg.Any<string>())
            .Returns(new TaskCompletionSource().Task);

        Assert.That(await grain.RequestBootstrapCopyAbortAsync(BootstrapOperationId), Is.False);

        // First timeout leaves the undo pending for a retry.
        await grain.ProcessNextPhaseAsync();
        Assert.That(undoState.State.RequestedOperationId, Is.EqualTo(BootstrapOperationId));
        Assert.That(undoState.State.FailedOperationId, Is.Null);

        // Issue #6485: withdrawing at the ceiling leaked InProgress and the hold,
        // refusing every later bootstrap copy. The ceiling now completes the unwind
        // without the abort, so the tree is free for a new copy.
        await grain.ProcessNextPhaseAsync();
        Assert.That(undoState.State.FailedOperationId, Is.Null);
        Assert.That(state.State.InProgress, Is.False);
        Assert.That(state.State.HoldForBootstrap, Is.False);
        Assert.That(state.State.SnapshotTreeId, Is.Null);
        Assert.That(await grain.RequestBootstrapCopyAbortAsync(BootstrapOperationId), Is.True);
    }
}
