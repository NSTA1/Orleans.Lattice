using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A child digest publish that finds <c>_splitGate</c> held (issue #3523). The
/// holder can be waiting on that very child: AcceptSplit and the Initialize
/// seeding call SetParentAsync on a child, which queues behind the child's
/// current turn, and that turn can be the publish. Waiting for the gate closed
/// the cycle until the publish deadline faulted, and the fault took the
/// child's completed split with it. A contended publish is instead parked and
/// folded by the holder before it releases the gate.
/// </summary>
public partial class BPlusInternalGrainTests
{
    /// <summary>
    /// Holds the node's split gate: an AcceptSplit whose recovery forward is
    /// parked on the returned completion source.
    /// </summary>
    private static async Task<(BPlusInternalGrain Grain, FakePersistentState<InternalNodeState> State, TaskCompletionSource<SplitResult?> Forward, Task<SplitResult?> Accept)>
        HoldSplitGateAsync()
    {
        var (grain, state, factory) = CreateDigestGrain();
        await grain.InitializeAsync("fox", Child0, Child1, childrenAreLeaves: true);
        var siblingId = InterruptSplit(state);

        var forward = new TaskCompletionSource<SplitResult?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var sibling = Substitute.For<IBPlusInternalGrain>();
        sibling.AcceptSplitAsync(Arg.Any<string>(), Arg.Any<GrainId>()).Returns(forward.Task);
        factory.GetGrain<IBPlusInternalGrain>(siblingId).Returns(sibling);

        var accept = grain.AcceptSplitAsync("zebra", Child3);
        await sibling.Received(1).AcceptSplitAsync("zebra", Child3);
        return (grain, state, forward, accept);
    }

    private static bool HasFolded(FakePersistentState<InternalNodeState> state, ChildDigestSnapshot snapshot) =>
        state.State.ChildDigests.TryGetValue(Child0, out var folded) && folded == snapshot;

    [Test]
    public async Task OnChildDigestPublished_parks_a_publish_that_finds_the_split_gate_held()
    {
        var (grain, state, forward, accept) = await HoldSplitGateAsync();
        var snapshot = DeferredSnapshot with { PublishSequence = 4 };

        var publish = grain.OnChildDigestPublishedAsync(Child0, snapshot);

        Assert.Multiple(() =>
        {
            Assert.That(publish.IsCompleted, Is.True,
                "a publish must not wait on a gate whose holder may be waiting on the publisher");
            Assert.That(HasFolded(state, snapshot), Is.False, "the fold belongs to the holder, under the gate");
        });

        forward.TrySetResult(null);
        var result = await accept.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Multiple(() =>
        {
            Assert.That(result, Is.Not.Null, "the holder's own division is unaffected");
            Assert.That(HasFolded(state, snapshot), Is.True, "the holder folds the parked publish before releasing");
        });
    }

    [Test]
    public async Task A_parked_publish_older_than_one_already_parked_for_the_child_is_dropped()
    {
        var (grain, state, forward, accept) = await HoldSplitGateAsync();
        var fresh = DeferredSnapshot with { PublishSequence = 5, EntryCount = 50 };

        await grain.OnChildDigestPublishedAsync(Child0, fresh);
        await grain.OnChildDigestPublishedAsync(Child0, DeferredSnapshot with { PublishSequence = 3, EntryCount = 30 });

        forward.TrySetResult(null);
        await accept.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.That(HasFolded(state, fresh), Is.True);
    }

    [Test]
    public async Task A_parked_publish_newer_than_one_already_parked_for_the_child_replaces_it()
    {
        var (grain, state, forward, accept) = await HoldSplitGateAsync();
        var fresh = DeferredSnapshot with { PublishSequence = 5, EntryCount = 50 };

        await grain.OnChildDigestPublishedAsync(Child0, DeferredSnapshot with { PublishSequence = 3, EntryCount = 30 });
        await grain.OnChildDigestPublishedAsync(Child0, fresh);

        forward.TrySetResult(null);
        await accept.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.That(HasFolded(state, fresh), Is.True);
    }

    [Test]
    public async Task A_parked_publish_whose_fold_faults_stays_parked_and_the_next_holder_folds_it()
    {
        var (grain, state, forward, accept) = await HoldSplitGateAsync();
        var snapshot = DeferredSnapshot with { PublishSequence = 9 };
        var faulted = false;
        var persisted = 0;
        state.OnWriteState = s =>
        {
            if (!s.ChildDigests.TryGetValue(Child0, out var d) || d.PublishSequence != 9)
            {
                return;
            }

            if (!faulted)
            {
                faulted = true;
                throw new IOException("storage unavailable");
            }

            persisted++;
        };

        await grain.OnChildDigestPublishedAsync(Child0, snapshot);
        forward.TrySetResult(null);
        var result = await accept.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Multiple(() =>
        {
            Assert.That(faulted, Is.True, "the fold under the holder's release was attempted");
            Assert.That(result, Is.Not.Null, "a fold fault must not take the holder's durable division with it");
        });

        // An unchanged parent makes SetParentAsync a gate holder that writes
        // nothing of its own, so any write now is the parked publish's fold.
        var before = persisted;
        await grain.SetParentAsync(state.State.ParentId);

        Assert.That(persisted, Is.GreaterThan(before), "the next holder re-drives the parked publish");
    }

    [Test]
    public async Task A_parked_fold_that_loses_an_etag_check_retires_the_activation()
    {
        // The release path swallows a failed fold as best-effort, so the runtime
        // never sees the conflict; without an explicit deactivation the activation
        // kept its stale etag and every later gate-held write failed against it.
        var (grain, state, forward, accept) = await HoldSplitGateAsync();
        state.OnWriteState = s =>
        {
            if (s.ChildDigests.TryGetValue(Child0, out var d) && d.PublishSequence == 9)
            {
                throw new Orleans.Storage.InconsistentStateException("etag mismatch", "stored", "current");
            }
        };

        await grain.OnChildDigestPublishedAsync(Child0, DeferredSnapshot with { PublishSequence = 9 });
        forward.TrySetResult(null);
        var result = await accept.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.That(result, Is.Not.Null, "the holder's own division is unaffected");
        ((IGrainBase)grain).GrainContext.Received(1).Deactivate(Arg.Any<DeactivationReason>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task A_parked_fold_that_faults_without_a_conflict_keeps_the_activation()
    {
        var (grain, state, forward, accept) = await HoldSplitGateAsync();
        state.OnWriteState = s =>
        {
            if (s.ChildDigests.TryGetValue(Child0, out var d) && d.PublishSequence == 9)
            {
                throw new IOException("storage unavailable");
            }
        };

        await grain.OnChildDigestPublishedAsync(Child0, DeferredSnapshot with { PublishSequence = 9 });
        forward.TrySetResult(null);
        await accept.WaitAsync(TimeSpan.FromSeconds(10));

        ((IGrainBase)grain).GrainContext.DidNotReceive().Deactivate(Arg.Any<DeactivationReason>(), Arg.Any<CancellationToken>());
    }

    /// <summary>
    /// The leaves that a bulk load has made, or that close with the silo, report at the same time. With a store for
    /// each parked publish the holder waited for as many stores as there are leaves, one after the other (epic #7131).
    /// </summary>
    [Test]
    public async Task All_parked_publishes_are_folded_with_one_store([Values] bool theirStoreFaults)
    {
        var (grain, state, _) = CreateDigestGrain();
        await grain.InitializeAsync("fox", Child0, Child1, childrenAreLeaves: true);
        await grain.AcceptSplitAsync("zebra", Child3);
        var children = new[] { Child0, Child1, Child3 };
        var stores = 0;
        var firstStore = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        state.BeforeWrite = () => ++stores == 1 ? firstStore.Task
            : stores == 2 && theirStoreFaults ? Task.FromException(new IOException("storage unavailable")) : Task.CompletedTask;

        var holder = grain.OnChildDigestPublishedAsync(Child0, Reported(0, 10));
        foreach (var (child, i) in children.Select((child, i) => (child, i)))
            await grain.OnChildDigestPublishedAsync(child, Reported(i, 20));
        Assert.That((holder.IsCompleted, stores), Is.EqualTo((false, 1)), "precondition: the first one is being stored");
        firstStore.SetResult();
        await holder.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.That(stores, Is.EqualTo(2), "one store for the three that waited");

        if (theirStoreFaults)
        {
            // They are in the table already, so the next store has them too, and an older one does not undo it.
            await grain.OnChildDigestPublishedAsync(Child1, Reported(1, 30));
            Assert.That(stores, Is.EqualTo(3));
        }

        var newest = theirStoreFaults ? 30 : 20;
        Assert.That(
            children.Select(child => state.State.ChildDigests[child].PublishSequence),
            Is.EqualTo(new[] { 20L, newest, 20L }));
        Assert.That(state.State.SubtreeEntryCount, Is.EqualTo(20 + (newest + 1) + 22));

        static ChildDigestSnapshot Reported(int child, long sequence) =>
            DeferredSnapshot with { PublishSequence = sequence, EntryCount = sequence + child };
    }

    /// <summary>
    /// A late report must not make the node forget that it owes a store: the fresher one is in the table, but not in the
    /// stored row, and the leaf may not report again for a long time.
    /// </summary>
    [Test]
    public async Task An_older_report_after_a_failed_store_does_not_keep_the_fresher_one_from_being_stored(
        [Values] bool itArrivesDuringTheStore)
    {
        var (grain, state, _) = CreateDigestGrain();
        await grain.InitializeAsync("fox", Child0, Child1, childrenAreLeaves: true);
        var (fresh, older) = (DeferredSnapshot with { PublishSequence = 20 }, DeferredSnapshot with { PublishSequence = 10, EntryCount = 1 });
        var stores = 0;
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var second = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondBegan = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        state.BeforeWrite = () =>
        {
            stores++;
            if (stores == 2)
                secondBegan.SetResult();
            return stores switch { 1 => first.Task, 2 => second.Task, _ => Task.CompletedTask };
        };

        // The first store is Child1's own. The second one, of what waited for it, fails.
        var holder = grain.OnChildDigestPublishedAsync(Child1, DeferredSnapshot with { PublishSequence = 5 });
        await grain.OnChildDigestPublishedAsync(Child0, fresh);
        first.SetResult();
        await secondBegan.Task.WaitAsync(TimeSpan.FromSeconds(10));
        if (itArrivesDuringTheStore)
            await grain.OnChildDigestPublishedAsync(Child0, older);
        second.SetException(new IOException("storage unavailable"));
        await holder.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.That(stores, Is.EqualTo(2), "precondition: nobody has stored it since");

        if (itArrivesDuringTheStore)
            await grain.SetParentAsync(state.State.ParentId);
        else
            await grain.OnChildDigestPublishedAsync(Child0, older);

        Assert.That(stores, Is.EqualTo(3), "whoever holds the gate next stores it");
        Assert.That(HasFolded(state, fresh), Is.True);
    }

    [Test]
    public async Task An_older_report_after_a_failed_store_of_the_leafs_own_call_makes_up_for_it()
    {
        var (grain, state, _) = CreateDigestGrain();
        await grain.InitializeAsync("fox", Child0, Child1, childrenAreLeaves: true);
        var fresh = DeferredSnapshot with { PublishSequence = 20 };
        state.ThrowOnWrite = new IOException("storage unavailable");
        await Assert.ThatAsync(() => grain.OnChildDigestPublishedAsync(Child0, fresh), Throws.InstanceOf<IOException>());
        var before = state.WriteCount;

        await grain.OnChildDigestPublishedAsync(Child0, DeferredSnapshot with { PublishSequence = 10, EntryCount = 1 });

        Assert.That(state.WriteCount, Is.EqualTo(before + 1));
        Assert.That(HasFolded(state, fresh), Is.True);
    }
}
