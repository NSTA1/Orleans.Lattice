using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Regression coverage for issue #6599: a resize whose snapshot slices kept
/// faulting with <see cref="ShardActivationTimeoutException"/> retried forever,
/// silently, while holding the tree's alias reservation - stalling every alias
/// operation queued behind it. After
/// <see cref="TreeResizeGrain.MaxConsecutiveSliceFailures"/> consecutive faults
/// the resize must fail terminally: unwind its copy, release the reservation
/// and record a diagnosing failure.
/// </summary>
public partial class TreeResizeGrainTests
{
    private const string HeldReservation = "resize:held-6599";

    private static ShardActivationTimeoutException SeedTimeout() =>
        new("shard seed did not complete")
        {
            TreeId = TreeId,
            ShardIndex = 3,
            TimeoutSeconds = 15,
        };

    private static void SeedSnapshotWithReservation(
        FakePersistentState<TreeResizeState> state)
    {
        SeedInFlightResize(state, ResizePhase.Snapshot);
        state.State.AliasReservationId = HeldReservation;
    }

    // Drives phase ticks, swallowing each tick's rethrown slice fault, until the
    // resize stops or the slice count reaches the target.
    private static async Task DriveSnapshotTicksAsync(
        TreeResizeGrain grain,
        FakePersistentState<TreeResizeState> state,
        ITreeSnapshotGrain snapshot,
        int stopAfterSlices,
        int maxTicks = 200)
    {
        for (var tick = 0; tick < maxTicks && state.State.InProgress; tick++)
        {
            try { await grain.WaitForSnapshotAsync(); }
            catch (Exception) { }

            var started = snapshot.ReceivedCalls()
                .Count(c => c.GetMethodInfo().Name == nameof(ITreeSnapshotGrain.RunSnapshotSliceAsync));
            if (started >= stopAfterSlices) return;
        }
    }

    [Test]
    public async Task Consecutive_shard_activation_timeouts_fail_the_resize_terminally_and_release_the_alias()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        SeedSnapshotWithReservation(state);
        SetupOldTreeDeletion(grainFactory, isDeleted: false);
        var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId);
        snapshot.RunSnapshotSliceAsync().ThrowsAsync(SeedTimeout());

        await DriveSnapshotTicksAsync(grain, state, snapshot, TreeResizeGrain.MaxConsecutiveSliceFailures);

        await snapshot.Received(TreeResizeGrain.MaxConsecutiveSliceFailures).RunSnapshotSliceAsync();
        await snapshot.Received(1).AbortAsync(UndoSnapshotSuffix);
        await grainFactory.GetGrain<ITreeDeletionGrain>($"{TreeId}/resized/{UndoSnapshotSuffix}")
            .Received(1).DiscardDerivedPhysicalTreeAsync();
        await grainFactory.GetGrain<ITreeDeletionGrain>(TreeId).Received().EndAliasChangeAsync(HeldReservation);

        var progress = await grain.GetUndoProgressAsync();
        Assert.Multiple(() =>
        {
            Assert.That(state.State.InProgress, Is.False, "the resize must stop retrying");
            Assert.That(state.State.AliasReservationId, Is.Null, "the alias reservation must be released");
            Assert.That(progress.Pending, Is.False);
            Assert.That(progress.FailedOperationId, Is.EqualTo(UndoSnapshotSuffix));
            Assert.That(progress.FailureMessage, Does.Contain("Snapshot"));
            Assert.That(progress.FailureMessage, Does.Contain("shard 3"));
            Assert.That(progress.FailureMessage, Does.Contain("15s"));
            Assert.That(progress.FailureMessage, Does.Contain(nameof(ShardActivationTimeoutException)));
        });
    }

    [Test]
    public async Task Fewer_than_the_cap_of_slice_faults_keep_the_resize_retrying()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        SeedSnapshotWithReservation(state);
        var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId);
        snapshot.RunSnapshotSliceAsync().ThrowsAsync(SeedTimeout());

        await DriveSnapshotTicksAsync(grain, state, snapshot, TreeResizeGrain.MaxConsecutiveSliceFailures - 1);

        // Stop just short of the cap: the next tick would start the capping slice.
        Assert.Multiple(() =>
        {
            Assert.That(state.State.InProgress, Is.True);
            Assert.That(state.State.Phase, Is.EqualTo(ResizePhase.Snapshot));
            Assert.That(state.State.AliasReservationId, Is.EqualTo(HeldReservation));
        });
        await snapshot.DidNotReceive().AbortAsync(Arg.Any<string>());
    }

    [Test]
    public async Task A_successful_slice_resets_the_consecutive_fault_count()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        SeedSnapshotWithReservation(state);
        var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId);
        var cap = TreeResizeGrain.MaxConsecutiveSliceFailures;
        var results = new List<Task<bool>>();
        for (var i = 0; i < cap - 1; i++) results.Add(Task.FromException<bool>(SeedTimeout()));
        results.Add(Task.FromResult(false));
        for (var i = 0; i < cap - 1; i++) results.Add(Task.FromException<bool>(SeedTimeout()));
        results.Add(Task.FromResult(false));
        snapshot.RunSnapshotSliceAsync().Returns(results[0], results.Skip(1).ToArray());

        await DriveSnapshotTicksAsync(grain, state, snapshot, results.Count);

        Assert.That(state.State.InProgress, Is.True,
            $"{2 * (cap - 1)} faults split by a success never reach {cap} in a row");
        await snapshot.DidNotReceive().AbortAsync(Arg.Any<string>());
    }

    [Test]
    public async Task A_bootstrap_readiness_poll_reports_the_diagnosis_once_the_snapshot_failed_terminally()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        SeedSnapshotWithReservation(state);
        SetupOldTreeDeletion(grainFactory, isDeleted: false);
        var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId);
        snapshot.RunSnapshotSliceAsync().ThrowsAsync(SeedTimeout());

        await DriveSnapshotTicksAsync(grain, state, snapshot, TreeResizeGrain.MaxConsecutiveSliceFailures);

        var ex = Assert.ThrowsAsync<InvalidOperationException>(
            () => grain.IsBootstrapCopyReadyAsync(UndoSnapshotSuffix));
        Assert.That(ex!.Message, Does.Contain("shard 3"));
    }

    [Test]
    public async Task Slice_faults_that_still_advance_the_copy_never_fail_the_resize()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        SeedSnapshotWithReservation(state);
        SetupOldTreeDeletion(grainFactory, isDeleted: false);
        var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId);
        snapshot.RunSnapshotSliceAsync().ThrowsAsync(SeedTimeout());
        var copied = 0;
        snapshot.GetProgressAsync().Returns(_ => Task.FromResult(new SnapshotProgress(
            true, false, UndoSnapshotSuffix, SnapshotPhase.Copy, ++copied, 67)));
        var slices = 3 * TreeResizeGrain.MaxConsecutiveSliceFailures;

        await DriveSnapshotTicksAsync(grain, state, snapshot, slices);

        await snapshot.Received(slices).RunSnapshotSliceAsync();
        Assert.Multiple(() =>
        {
            Assert.That(state.State.InProgress, Is.True,
                "a copy that banks shards on every faulted slice is converging, not stuck");
            Assert.That(state.State.AliasReservationId, Is.EqualTo(HeldReservation));
        });
        await snapshot.DidNotReceive().AbortAsync(Arg.Any<string>());
    }

    [Test]
    public async Task Slice_faults_after_the_copy_stops_advancing_still_fail_the_resize_at_the_cap()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        SeedSnapshotWithReservation(state);
        SetupOldTreeDeletion(grainFactory, isDeleted: false);
        var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId);
        snapshot.RunSnapshotSliceAsync().ThrowsAsync(SeedTimeout());
        var reads = 0;
        snapshot.GetProgressAsync().Returns(_ => Task.FromResult(new SnapshotProgress(
            true, false, UndoSnapshotSuffix, SnapshotPhase.Copy, Math.Min(++reads, 3), 67)));

        await DriveSnapshotTicksAsync(grain, state, snapshot, 3 + TreeResizeGrain.MaxConsecutiveSliceFailures);

        Assert.That(state.State.InProgress, Is.False, "once the copy stalls the #6599 cap applies again");
        await snapshot.Received(1).AbortAsync(UndoSnapshotSuffix);
    }

    [Test]
    public async Task A_faulted_terminal_unwind_is_retried_without_starting_another_slice()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        SeedSnapshotWithReservation(state);
        SetupOldTreeDeletion(grainFactory, isDeleted: false);
        var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(TreeId);
        snapshot.RunSnapshotSliceAsync().ThrowsAsync(SeedTimeout());
        snapshot.AbortAsync(UndoSnapshotSuffix).Returns(
            Task.FromException(new TimeoutException("abort")),
            Task.CompletedTask);

        await DriveSnapshotTicksAsync(grain, state, snapshot, TreeResizeGrain.MaxConsecutiveSliceFailures);
        if (state.State.InProgress)
        {
            await grain.WaitForSnapshotAsync();
        }

        Assert.That(state.State.InProgress, Is.False);
        await snapshot.Received(TreeResizeGrain.MaxConsecutiveSliceFailures).RunSnapshotSliceAsync();
        await snapshot.Received(2).AbortAsync(UndoSnapshotSuffix);
        Assert.That((await grain.GetUndoProgressAsync()).FailureMessage, Does.Contain("shard 3"));
    }
}
