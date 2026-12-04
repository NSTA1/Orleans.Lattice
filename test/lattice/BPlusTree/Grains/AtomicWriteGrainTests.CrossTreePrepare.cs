using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Cross-tree prepare-and-pause coverage for <see cref="AtomicWriteGrain"/>:
/// the <c>PrepareForCoordinatorAsync</c> path that stages writes, registers the
/// per-tree registry delegation, and parks in <see cref="AtomicWritePhase.Prepared"/>
/// awaiting the coordinator's finalize.
/// </summary>
public partial class AtomicWriteGrainTests
{
    [Test]
    public async Task PrepareForCoordinatorAsync_happy_path_parks_prepared_and_registers_delegation()
    {
        var registry = Substitute.For<ITxRegistryGrain>();
        var (grain, state, _, _, _) = CreateGrain(
            configureFactory: f => f.GetGrain<ITxRegistryGrain>(TreeId).Returns(registry));

        var vote = await grain.PrepareForCoordinatorAsync(
            TreeId, MakeEntries(("k1", [1]), ("k2", [2])), predicate: null, coordinatorKey: "xcoord-1",
            participants: new[] { TreeId });

        Assert.That(vote, Is.EqualTo(CrossTreePrepareVote.Prepared));
        Assert.That(state.State.Phase, Is.EqualTo(AtomicWritePhase.Prepared),
            "a fully-staged cross-tree sub-saga must park in Prepared awaiting finalize");
        await registry.Received(1).RegisterExternalDecisionAuthorityAsync(
            Arg.Any<Guid>(), "xcoord-1");
    }

    [Test]
    public void PrepareForCoordinatorAsync_park_registry_failure_propagates_not_voted_failed()
    {
        // A transient failure registering the registry delegation is RETRYABLE:
        // every prepared write is still staged. The grain must surface it as a
        // thrown exception (so the coordinator keeps the transaction Preparing
        // and retries), NOT a Failed vote - which would spuriously abort the
        // whole cross-tree saga and strand this sub-saga parked forever.
        var registry = Substitute.For<ITxRegistryGrain>();
        registry.RegisterExternalDecisionAuthorityAsync(Arg.Any<Guid>(), Arg.Any<string>())
            .Throws(new TimeoutException("registry blip"));
        var (grain, state, _, _, _) = CreateGrain(
            configureFactory: f => f.GetGrain<ITxRegistryGrain>(TreeId).Returns(registry));

        Assert.CatchAsync(() => grain.PrepareForCoordinatorAsync(
            TreeId, MakeEntries(("k1", [1])), predicate: null, coordinatorKey: "xcoord-1",
            participants: new[] { TreeId }));

        Assert.That(state.State.Phase, Is.Not.EqualTo(AtomicWritePhase.Prepared),
            "a failed park must leave the sub-saga in a retryable (non-parked) state");
        Assert.That(state.State.Phase, Is.Not.EqualTo(AtomicWritePhase.Completed),
            "a failed park must not terminate the sub-saga");
    }

    [Test]
    public async Task PrepareForCoordinatorAsync_park_retry_after_registry_failure_votes_prepared()
    {
        // First park attempt fails on the registry delegation; the second
        // succeeds (coordinator retry). The sub-saga must re-park cleanly and
        // vote Prepared - proving the failure was retryable, not terminal.
        var registry = Substitute.For<ITxRegistryGrain>();
        registry.RegisterExternalDecisionAuthorityAsync(Arg.Any<Guid>(), Arg.Any<string>())
            .Returns(_ => throw new TimeoutException("registry blip"), _ => Task.CompletedTask);
        var (grain, state, _, _, _) = CreateGrain(
            configureFactory: f => f.GetGrain<ITxRegistryGrain>(TreeId).Returns(registry));
        var entries = MakeEntries(("k1", [1]));

        Assert.CatchAsync(() => grain.PrepareForCoordinatorAsync(
            TreeId, entries, predicate: null, coordinatorKey: "xcoord-1",
            participants: new[] { TreeId }));

        var vote = await grain.PrepareForCoordinatorAsync(
            TreeId, entries, predicate: null, coordinatorKey: "xcoord-1",
            participants: new[] { TreeId });

        Assert.That(vote, Is.EqualTo(CrossTreePrepareVote.Prepared));
        Assert.That(state.State.Phase, Is.EqualTo(AtomicWritePhase.Prepared));
    }

    // Issue #2304: a sub-saga parked in Prepared whose coordinator completed
    // without finalizing it (it nacked, or its prepare timed out) self-aborts.
    [TestCase((int)TxStatus.Aborted)]
    [TestCase((int)TxStatus.InFlight)]
    public async Task Keepalive_aborts_a_prepared_sub_saga_whose_coordinator_completed_without_commit(
        int decision)
    {
        var (grain, state, coordinator) = await ParkPreparedAsync(isComplete: true, (TxStatus)decision);

        await grain.ReceiveReminder("atomic-write-keepalive", new TickStatus());

        Assert.That(state.State.Phase, Is.EqualTo(AtomicWritePhase.Completed));
        await coordinator.Received(1).IsCompleteAsync();
    }

    [TestCase(false, (int)TxStatus.InFlight)]
    [TestCase(true, (int)TxStatus.Committed)]
    public async Task Keepalive_leaves_a_prepared_sub_saga_parked_while_its_coordinator_can_still_drive_it(
        bool isComplete, int decision)
    {
        var (grain, state, _) = await ParkPreparedAsync(isComplete, (TxStatus)decision);

        await grain.ReceiveReminder("atomic-write-keepalive", new TickStatus());

        Assert.That(state.State.Phase, Is.EqualTo(AtomicWritePhase.Prepared));
    }

    private async Task<(AtomicWriteGrain grain, FakePersistentState<AtomicWriteState> state,
        ILatticeCrossTreeTxGrain coordinator)> ParkPreparedAsync(bool isComplete, TxStatus decision)
    {
        var registry = Substitute.For<ITxRegistryGrain>();
        var coordinator = Substitute.For<ILatticeCrossTreeTxGrain>();
        coordinator.IsCompleteAsync().Returns(isComplete);
        coordinator.GetDecisionAsync().Returns(decision);
        var (grain, state, _, _, _) = CreateGrain(configureFactory: f =>
        {
            f.GetGrain<ITxRegistryGrain>(TreeId).Returns(registry);
            f.GetGrain<ILatticeCrossTreeTxGrain>("xcoord-1").Returns(coordinator);
        });
        var vote = await grain.PrepareForCoordinatorAsync(
            TreeId, MakeEntries(("k1", [1])), predicate: null, coordinatorKey: "xcoord-1",
            participants: new[] { TreeId });
        Assert.That(vote, Is.EqualTo(CrossTreePrepareVote.Prepared));
        return (grain, state, coordinator);
    }
}
