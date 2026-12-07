using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class TreeResizeGrainTests
{
    private const string BootstrapOperationId = "bootstrap-op";

    private static void SeedHeldBootstrapCopy(FakePersistentState<TreeResizeState> state, ResizePhase phase)
    {
        state.State.InProgress = true;
        state.State.HoldForBootstrap = true;
        state.State.OperationId = BootstrapOperationId;
        state.State.Phase = phase;
        state.State.OldPhysicalTreeId = TreeId;
        state.State.SnapshotTreeId = TreeId + "/bootstrap-copy";
    }

    [Test]
    public Task A_held_bootstrap_copy_snapshot_tick_takes_no_alias_reservation() =>
        AssertPhaseTickTakesNoReservationAsync(ResizePhase.Snapshot);

    [Test]
    public Task A_held_bootstrap_copy_hold_tick_takes_no_alias_reservation() =>
        AssertPhaseTickTakesNoReservationAsync(ResizePhase.BootstrapHold);

    private static async Task AssertPhaseTickTakesNoReservationAsync(ResizePhase phase)
    {
        // Issue #5832: the copy held the alias reservation for the whole drain,
        // refusing a schema remediation for minutes.
        var (grain, state, _, factory, _) = CreateGrain();
        SeedHeldBootstrapCopy(state, phase);
        factory.GetGrain<ITreeSnapshotGrain>(TreeId).RunSnapshotSliceAsync().Returns(false);

        await grain.ProcessNextPhaseAsync();

        await factory.GetGrain<ITreeDeletionGrain>(TreeId).DidNotReceive()
            .BeginAliasChangeAsync(Arg.Any<string>());
        Assert.That(state.State.AliasReservationId, Is.Null);
    }

    [Test]
    public async Task Bootstrap_cutover_refused_by_another_alias_holder_leaves_the_copy_held()
    {
        var (grain, state, _, factory, _) = CreateGrain();
        SeedHeldBootstrapCopy(state, ResizePhase.BootstrapHold);
        var deletion = factory.GetGrain<ITreeDeletionGrain>(TreeId);
        deletion.BeginAliasChangeAsync(Arg.Any<string>())
            .ThrowsAsync(new LatticeAliasOperationInProgressException(TreeId, "remediation:1"));

        var refusal = Assert.ThrowsAsync<LatticeAliasOperationInProgressException>(
            () => grain.CompleteBootstrapCopyAsync(BootstrapOperationId));

        Assert.That(refusal!.HolderOperationId, Is.EqualTo("remediation:1"));
        await deletion.Received(1).BeginAliasChangeAsync(Arg.Any<string>());
        Assert.That(state.State.Phase, Is.EqualTo(ResizePhase.BootstrapHold));
        Assert.That(state.State.HoldForBootstrap, Is.True);
        Assert.That(state.State.BootstrapCopyCutover, Is.False);
        Assert.That(state.State.AliasReservationId, Is.Null, "the refused reservation is not left recorded");
    }

    [Test]
    public async Task Bootstrap_cutover_is_persisted_and_handed_to_the_phase_loop_without_swapping_in_turn()
    {
        // Issue #6467: the swap, reject and cleanup ran in the caller's turn and
        // outlasted the bootstrap coordinator's response timeout.
        var (grain, state, _, factory, _) = CreateGrain(activationServices: TimerServices());
        SeedHeldBootstrapCopy(state, ResizePhase.BootstrapHold);
        var registry = factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        registry.ResolveAsync(TreeId).Returns(Task.FromResult(TreeId));

        await grain.CompleteBootstrapCopyAsync(BootstrapOperationId);

        Assert.That(state.State.Phase, Is.EqualTo(ResizePhase.Swap));
        Assert.That(state.State.HoldForBootstrap, Is.False);
        Assert.That(state.State.BootstrapCopyCutover, Is.True);
        Assert.That(state.State.InProgress, Is.True);
        Assert.That(
            registry.ReceivedCalls().Select(c => c.GetMethodInfo().Name),
            Has.None.EqualTo(nameof(ILatticeRegistry.SwapAliasAsync)),
            "the alias swap runs on the phase loop, not in the caller's turn");
    }

    [Test]
    public async Task Bootstrap_cutover_is_refused_when_an_alias_change_superseded_the_copy()
    {
        var (grain, state, _, factory, _) = CreateGrain();
        SeedHeldBootstrapCopy(state, ResizePhase.BootstrapHold);
        factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .ResolveAsync(TreeId).Returns(Task.FromResult(TreeId + "/remediated"));
        var deletion = factory.GetGrain<ITreeDeletionGrain>(TreeId);

        Assert.ThrowsAsync<InvalidOperationException>(
            () => grain.CompleteBootstrapCopyAsync(BootstrapOperationId));

        await deletion.Received(1).BeginAliasChangeAsync(Arg.Any<string>());
        await deletion.Received(1).EndAliasChangeAsync(Arg.Any<string>());
        Assert.That(state.State.Phase, Is.EqualTo(ResizePhase.BootstrapHold));
        Assert.That(state.State.BootstrapCopyCutover, Is.False);
        Assert.That(state.State.AliasReservationId, Is.Null);
    }

    [Test]
    public async Task A_superseded_held_bootstrap_copy_stops_draining_and_is_refused_as_ready()
    {
        // Issue #5569: a superseded copy kept slicing, timing out every tick and
        // queueing the coordinator's abort behind each slice.
        var (grain, state, _, factory, _) = CreateGrain();
        SeedHeldBootstrapCopy(state, ResizePhase.Snapshot);
        factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .ResolveAsync(TreeId).Returns(Task.FromResult(TreeId + "/remediated"));
        var snapshot = factory.GetGrain<ITreeSnapshotGrain>(TreeId);

        await grain.ProcessNextPhaseAsync();

        await snapshot.DidNotReceive().RunSnapshotSliceAsync();
        Assert.That(state.State.Phase, Is.EqualTo(ResizePhase.Snapshot));
        Assert.ThrowsAsync<InvalidOperationException>(
            () => grain.IsBootstrapCopyReadyAsync(BootstrapOperationId));
    }

    [Test]
    public async Task A_current_held_bootstrap_copy_keeps_draining_and_reports_not_ready()
    {
        var (grain, state, _, factory, _) = CreateGrain();
        SeedHeldBootstrapCopy(state, ResizePhase.Snapshot);
        var snapshot = factory.GetGrain<ITreeSnapshotGrain>(TreeId);
        snapshot.RunSnapshotSliceAsync().Returns(false);

        await grain.ProcessNextPhaseAsync();

        await snapshot.Received(1).RunSnapshotSliceAsync();
        Assert.That(await grain.IsBootstrapCopyReadyAsync(BootstrapOperationId), Is.False);
    }

    [Test]
    public async Task Aborting_a_held_bootstrap_copy_does_not_wait_out_a_slow_discard()
    {
        // Issue #5569: the abort awaited the copy's discard in full, a slow WAL
        // trim outlasted the coordinator's response timeout, and every tick's
        // abort failed so the superseded copy was never released.
        var (grain, state, _, factory, _) = CreateGrain(activationServices: TimerServices());
        SeedHeldBootstrapCopy(state, ResizePhase.BootstrapHold);
        grain.BeforeSwapDiscardWait = TimeSpan.FromMilliseconds(50);
        var destination = factory.GetGrain<ITreeDeletionGrain>(TreeId + "/bootstrap-copy");
        var discard = new TaskCompletionSource();
        destination.DiscardDerivedPhysicalTreeAsync().Returns(discard.Task);

        Assert.That(await grain.RequestBootstrapCopyAbortAsync(BootstrapOperationId), Is.False);
        await grain.ProcessNextPhaseAsync().WaitAsync(TimeSpan.FromSeconds(10));

        await destination.Received(1).DiscardDerivedPhysicalTreeAsync();
        Assert.That(state.State.InProgress, Is.False);
        Assert.That(state.State.SnapshotTreeId, Is.Null);
        discard.SetResult();
    }

    [Test]
    public async Task Undoing_a_snapshot_phase_resize_twice_adopts_the_running_discard()
    {
        // Issue #6467: a retried before-swap undo relaunched the destination
        // discard while the earlier one was still in flight.
        var (grain, state, _, factory, _) = CreateGrain();
        SeedInFlightResize(state, ResizePhase.Snapshot);
        SetupOldTreeDeletion(factory, isDeleted: false);
        grain.BeforeSwapDiscardWait = TimeSpan.FromMilliseconds(50);
        var snapshotTreeId = state.State.SnapshotTreeId!;
        var destination = factory.GetGrain<ITreeDeletionGrain>(snapshotTreeId);
        var discard = new TaskCompletionSource();
        destination.DiscardDerivedPhysicalTreeAsync().Returns(discard.Task);

        await grain.UndoResizeAsync();
        SeedInFlightResize(state, ResizePhase.Snapshot);
        await grain.UndoResizeAsync();

        await destination.Received(1).DiscardDerivedPhysicalTreeAsync();
        discard.SetResult();
    }
}
