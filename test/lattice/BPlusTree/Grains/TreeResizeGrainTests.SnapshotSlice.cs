using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Regression coverage for issue 3904 on the resize side: the phase timer must
/// drive its snapshot one wall-clock-bounded slice at a time and never through
/// the run-to-completion pass, whose unbounded hold timed out every tick on a
/// large tree and starved the snapshot's keepalive reminder.
/// </summary>
public partial class TreeResizeGrainTests
{
    [Test]
    public async Task WaitForSnapshot_stays_in_the_snapshot_phase_while_the_slice_reports_work_remaining()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        state.State.InProgress = true;
        state.State.Phase = ResizePhase.Snapshot;
        state.State.OldPhysicalTreeId = TreeId;
        var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId);
        snapshot.RunSnapshotSliceAsync().Returns(false);

        await grain.WaitForSnapshotAsync();

        Assert.Multiple(() =>
        {
            Assert.That(state.State.Phase, Is.EqualTo(ResizePhase.Snapshot),
                "the alias must not swap onto a destination whose copy is still running");
            Assert.That(state.WriteCount, Is.Zero);
        });
        await snapshot.Received(1).RunSnapshotSliceAsync();
    }

    [Test]
    public async Task The_phase_timer_drives_the_snapshot_by_slices_and_never_by_the_unbounded_pass()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        state.State.InProgress = true;
        state.State.Phase = ResizePhase.Snapshot;
        state.State.OldPhysicalTreeId = TreeId;
        state.State.SnapshotTreeId = $"{TreeId}/resized/op1";
        var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId);
        snapshot.RunSnapshotSliceAsync().Returns(false, false, true);

        await grain.ProcessNextPhaseAsync();
        await grain.ProcessNextPhaseAsync();
        Assert.That(state.State.Phase, Is.EqualTo(ResizePhase.Snapshot));

        await grain.ProcessNextPhaseAsync();

        Assert.That(state.State.Phase, Is.EqualTo(ResizePhase.Swap),
            "the resize moves on the tick its snapshot reports finished");
        await snapshot.Received(3).RunSnapshotSliceAsync();
        await snapshot.DidNotReceive().RunSnapshotPassAsync();
    }

    // Issue #6466: a slice that overruns under storage saturation must not hold
    // the phase turn (starving the bootstrap coordinator's non-interleaved calls)
    // nor be re-issued behind itself on every tick.

    [Test]
    public async Task A_slow_snapshot_slice_does_not_hold_the_phase_turn_nor_stack_behind_itself()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        grain.SliceObservationWindow = TimeSpan.Zero;
        state.State.InProgress = true;
        state.State.Phase = ResizePhase.Snapshot;
        state.State.OldPhysicalTreeId = TreeId;
        state.State.OperationId = "op1";
        var slice = new TaskCompletionSource<bool>();
        var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId);
        snapshot.RunSnapshotSliceAsync().Returns(slice.Task);

        var first = grain.WaitForSnapshotAsync();
        Assert.That(first.IsCompleted, Is.True, "the phase turn must not wait on a running slice");
        await first;
        await grain.WaitForSnapshotAsync();
        await grain.WaitForSnapshotAsync();

        await snapshot.Received(1).RunSnapshotSliceAsync();
        Assert.That(state.State.Phase, Is.EqualTo(ResizePhase.Snapshot));

        slice.SetResult(true);
        await grain.WaitForSnapshotAsync();

        Assert.That(state.State.Phase, Is.EqualTo(ResizePhase.Swap),
            "the tick that observes the finished slice advances the phase");
        await snapshot.Received(1).RunSnapshotSliceAsync();
    }

    [Test]
    public async Task A_slice_finishing_within_the_observation_window_advances_on_the_same_tick()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        grain.SliceObservationWindow = TimeSpan.FromSeconds(30);
        state.State.InProgress = true;
        state.State.Phase = ResizePhase.Snapshot;
        state.State.OldPhysicalTreeId = TreeId;
        state.State.OperationId = "op1";
        var slice = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId);
        snapshot.RunSnapshotSliceAsync().Returns(slice.Task);

        var tick = grain.WaitForSnapshotAsync();
        Assert.That(tick.IsCompleted, Is.False, "the tick waits, bounded, for a running slice");
        slice.SetResult(true);
        await tick;

        Assert.That(state.State.Phase, Is.EqualTo(ResizePhase.Swap),
            "a fast slice must not cost an extra phase tick before the swap");
        await snapshot.Received(1).RunSnapshotSliceAsync();
    }

    [Test]
    public async Task A_completed_carried_over_slice_with_work_remaining_starts_the_next_slice_on_the_same_tick()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        grain.SliceObservationWindow = TimeSpan.Zero;
        state.State.InProgress = true;
        state.State.Phase = ResizePhase.Snapshot;
        state.State.OldPhysicalTreeId = TreeId;
        state.State.OperationId = "op1";
        var first = new TaskCompletionSource<bool>();
        var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId);
        snapshot.RunSnapshotSliceAsync().Returns(first.Task, Task.FromResult(true));

        await grain.WaitForSnapshotAsync();
        first.SetResult(false);
        await grain.WaitForSnapshotAsync();

        Assert.That(state.State.Phase, Is.EqualTo(ResizePhase.Swap));
        await snapshot.Received(2).RunSnapshotSliceAsync();
    }

    [Test]
    public async Task A_faulted_snapshot_slice_backs_off_before_the_next_slice()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        state.State.InProgress = true;
        state.State.Phase = ResizePhase.Snapshot;
        state.State.OldPhysicalTreeId = TreeId;
        state.State.OperationId = "op1";
        var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId);
        snapshot.RunSnapshotSliceAsync().Returns(
            Task.FromException<bool>(new TimeoutException("slice")),
            Task.FromException<bool>(new TimeoutException("slice")),
            Task.FromResult(false));

        Assert.ThrowsAsync<TimeoutException>(() => grain.WaitForSnapshotAsync());
        await grain.WaitForSnapshotAsync(); // backoff: 1 tick skipped
        await snapshot.Received(1).RunSnapshotSliceAsync();

        Assert.ThrowsAsync<TimeoutException>(() => grain.WaitForSnapshotAsync());
        await grain.WaitForSnapshotAsync(); // backoff: 2 ticks skipped
        await grain.WaitForSnapshotAsync();
        await snapshot.Received(2).RunSnapshotSliceAsync();

        await grain.WaitForSnapshotAsync();
        await snapshot.Received(3).RunSnapshotSliceAsync();
        Assert.That(state.State.Phase, Is.EqualTo(ResizePhase.Snapshot));
    }

    [Test]
    public void The_slice_backoff_doubles_per_consecutive_fault_up_to_its_cap()
    {
        Assert.Multiple(() =>
        {
            Assert.That(TreeResizeGrain.SliceBackoffTicks(0), Is.Zero);
            Assert.That(TreeResizeGrain.SliceBackoffTicks(1), Is.EqualTo(1));
            Assert.That(TreeResizeGrain.SliceBackoffTicks(3), Is.EqualTo(4));
            Assert.That(TreeResizeGrain.SliceBackoffTicks(64), Is.EqualTo(TreeResizeGrain.MaxSliceBackoffTicks));
        });
    }

    [Test]
    public async Task A_slice_left_running_by_an_earlier_operation_is_not_observed_by_the_next()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        grain.SliceObservationWindow = TimeSpan.Zero;
        state.State.InProgress = true;
        state.State.Phase = ResizePhase.Snapshot;
        state.State.OldPhysicalTreeId = TreeId;
        state.State.OperationId = "op1";
        var stale = new TaskCompletionSource<bool>();
        var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId);
        snapshot.RunSnapshotSliceAsync().Returns(stale.Task, Task.FromResult(false));

        await grain.WaitForSnapshotAsync();
        state.State.OperationId = "op2";
        stale.SetResult(true);
        await grain.WaitForSnapshotAsync();

        Assert.That(state.State.Phase, Is.EqualTo(ResizePhase.Snapshot),
            "op1's finished slice must not advance op2");
        await snapshot.Received(2).RunSnapshotSliceAsync();
    }

    [Test]
    public async Task A_fresh_activation_reissues_a_slice_left_in_flight_by_its_predecessor()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        grain.SliceObservationWindow = TimeSpan.Zero;
        state.State.InProgress = true;
        state.State.Phase = ResizePhase.Snapshot;
        state.State.OldPhysicalTreeId = TreeId;
        state.State.OperationId = "op1";
        var lost = new TaskCompletionSource<bool>();
        var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId);
        snapshot.RunSnapshotSliceAsync().Returns(lost.Task, Task.FromResult(true));

        await grain.WaitForSnapshotAsync();

        // The in-flight slice is activation-local; a new activation over the same
        // persisted state starts its own slice on its first tick.
        var (reactivated, _, _, factory2, _) = CreateGrain(existingState: state);
        var snapshot2 = factory2.GetGrain<ITreeSnapshotGrain>(TreeId);
        snapshot2.RunSnapshotSliceAsync().Returns(true);
        await reactivated.WaitForSnapshotAsync();
        lost.SetException(new TimeoutException("predecessor slice"));

        Assert.That(state.State.Phase, Is.EqualTo(ResizePhase.Swap));
        await snapshot2.Received(1).RunSnapshotSliceAsync();
    }
}
