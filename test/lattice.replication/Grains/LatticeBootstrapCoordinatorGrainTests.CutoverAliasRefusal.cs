using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Replication.Grains;
using Orleans.Lattice.Replication.Tests.Fakes;

namespace Orleans.Lattice.Replication.Tests.Grains;

/// <summary>
/// Issue #5832: a re-seed's bootstrap copy takes the tree's alias reservation
/// only at cutover, so an alias operation that started during the drain (a schema
/// remediation, say) refuses the cutover. The coordinator must wait and retry,
/// not fail the bootstrap and discard a complete copy.
/// </summary>
public partial class LatticeBootstrapCoordinatorGrainTests
{
    [Test]
    public async Task A_cutover_refused_by_another_alias_holder_keeps_the_bootstrap_and_its_copy_then_retries()
    {
        var fake = new FakePersistentState<BootstrapCoordinatorState>();
        Seed(fake, LatticeBootstrapState.IncrementalHandoff);
        fake.State.UseShadowCopy = true;
        fake.State.ShadowCopyTreeId = $"{Tree}/shadow";
        var (grain, _, factory, _, _, _, _, _) = Create(fake);
        var resize = factory.GetGrain<ITreeResizeGrain>(Tree);
        resize.CompleteBootstrapCopyAsync(Arg.Any<string>())
            .ThrowsAsync(new LatticeAliasOperationInProgressException(Tree, "remediation:1"));

        await grain.ProcessNextPhaseAsync();

        Assert.Multiple(async () =>
        {
            Assert.That(fake.State.InProgress, Is.True, "the bootstrap must not be failed");
            Assert.That(fake.State.Phase, Is.EqualTo(LatticeBootstrapState.IncrementalHandoff));
            Assert.That(fake.State.ShadowCopyCutoverComplete, Is.False);
            await resize.DidNotReceive().RequestBootstrapCopyAbortAsync(Arg.Any<string>());
        });

        await grain.ProcessNextPhaseAsync();

        await resize.Received(2).CompleteBootstrapCopyAsync(Arg.Any<string>());
        await resize.DidNotReceive().RequestBootstrapCopyAbortAsync(Arg.Any<string>());
    }

    [Test]
    public async Task A_cutover_still_publishing_on_the_resize_phase_loop_is_polled_not_failed()
    {
        // Issue #6467: the resize grain hands the swap to its phase loop, so the
        // alias moves after CompleteBootstrapCopyAsync returns. The coordinator
        // must poll on its next tick rather than fail a complete copy.
        var fake = new FakePersistentState<BootstrapCoordinatorState>();
        Seed(fake, LatticeBootstrapState.IncrementalHandoff);
        fake.State.UseShadowCopy = true;
        fake.State.ShadowCopyTreeId = $"{Tree}/shadow";
        var (grain, _, factory, _, _, _, _, _) = Create(fake);
        var resize = factory.GetGrain<ITreeResizeGrain>(Tree);
        resize.CompleteBootstrapCopyAsync(Arg.Any<string>()).Returns(Task.CompletedTask);

        await grain.ProcessNextPhaseAsync();

        Assert.Multiple(async () =>
        {
            Assert.That(fake.State.InProgress, Is.True, "the bootstrap must not be failed");
            Assert.That(fake.State.Phase, Is.EqualTo(LatticeBootstrapState.IncrementalHandoff));
            Assert.That(fake.State.ShadowCopyCutoverComplete, Is.False);
            await resize.DidNotReceive().RequestBootstrapCopyAbortAsync(Arg.Any<string>());
        });

        await grain.ProcessNextPhaseAsync();

        await resize.Received(2).CompleteBootstrapCopyAsync(Arg.Any<string>());
    }

    [Test]
    public async Task A_published_cutover_goes_live_while_the_resize_is_still_cleaning_up_the_old_copy()
    {
        // Issue #6583: the alias is published at the swap while the resize still
        // rejects and deletes the old copy. That cleanup can run for minutes on a
        // loaded silo; holding the bootstrap for it left the sender's re-seed
        // unanswered, so the cutover completes as soon as the copy is authoritative.
        var fake = new FakePersistentState<BootstrapCoordinatorState>();
        Seed(fake, LatticeBootstrapState.IncrementalHandoff);
        fake.State.UseShadowCopy = true;
        fake.State.ShadowCopyTreeId = $"{Tree}/shadow";
        var (grain, _, factory, _, _, _, _, _) = Create(fake);
        var resize = factory.GetGrain<ITreeResizeGrain>(Tree);
        resize.IsIdleAsync().Returns(false);

        await grain.ProcessNextPhaseAsync();

        Assert.That(fake.State.ShadowCopyCutoverComplete, Is.True);
    }

    [Test]
    public async Task A_copy_start_while_a_previous_resize_is_still_finishing_waits_instead_of_failing()
    {
        // Issue #6583: with the cutover no longer waiting for the old copy's
        // cleanup, the next bootstrap of the tree can arrive while that cleanup
        // still runs. It waits for the resize to go idle rather than being refused.
        var fake = new FakePersistentState<BootstrapCoordinatorState>();
        Seed(fake, LatticeBootstrapState.RequestingSnapshot);
        fake.State.UseShadowCopy = true;
        var (grain, _, factory, _, _, _, _, _) = Create(fake);
        var resize = factory.GetGrain<ITreeResizeGrain>(Tree);
        resize.IsIdleAsync().Returns(false);
        resize.GetHeldBootstrapCopyOperationIdAsync().Returns((string?)null);
        resize.BeginBootstrapCopyAsync(Arg.Any<string>())
            .ThrowsAsync(new InvalidOperationException("A resize or bootstrap copy is already in progress."));

        await grain.ProcessNextPhaseAsync();

        Assert.Multiple(async () =>
        {
            Assert.That(fake.State.Phase, Is.EqualTo(LatticeBootstrapState.RequestingSnapshot));
            Assert.That(fake.State.InProgress, Is.True);
            Assert.That(fake.State.ShadowCopyTreeId, Is.Null);
            await resize.DidNotReceive().BeginBootstrapCopyAsync(Arg.Any<string>());
        });

        resize.IsIdleAsync().Returns(true);
        resize.BeginBootstrapCopyAsync(Arg.Any<string>()).Returns($"{Tree}/shadow");
        try
        {
            await grain.ProcessNextPhaseAsync();
        }
        catch (Exception)
        {
            // The drain beyond the copy start is not faked here; only the copy start matters.
        }

        await resize.Received(1).BeginBootstrapCopyAsync("test-op");
    }

    [Test]
    public async Task A_copy_start_behind_a_busy_resize_past_the_ceiling_is_attempted()
    {
        var fake = new FakePersistentState<BootstrapCoordinatorState>();
        Seed(fake, LatticeBootstrapState.RequestingSnapshot);
        fake.State.UseShadowCopy = true;
        var (grain, _, factory, _, _, _, _, _) = Create(fake);
        var resize = factory.GetGrain<ITreeResizeGrain>(Tree);
        resize.IsIdleAsync().Returns(false);
        resize.GetHeldBootstrapCopyOperationIdAsync().Returns((string?)null);
        resize.BeginBootstrapCopyAsync(Arg.Any<string>())
            .ThrowsAsync(new InvalidOperationException("A resize or bootstrap copy is already in progress."));
        grain.BusyResizeMaxWait = TimeSpan.Zero;

        Assert.ThrowsAsync<InvalidOperationException>(() => grain.ProcessNextPhaseAsync());
        await resize.Received(1).BeginBootstrapCopyAsync("test-op");
    }
}
