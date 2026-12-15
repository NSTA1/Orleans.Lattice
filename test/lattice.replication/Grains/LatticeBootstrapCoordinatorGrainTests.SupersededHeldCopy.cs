using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Replication.Grains;
using Orleans.Lattice.Replication.Tests.Fakes;

namespace Orleans.Lattice.Replication.Tests.Grains;

/// <summary>
/// Issue #6475: a begin that outlived its caller's deadline can leave the tree's
/// resize grain holding a bootstrap copy under an operation id a later kickoff
/// superseded. The coordinator remembers the ids it superseded and discards a
/// copy held under one of them, and leaves any other held copy alone.
/// </summary>
public partial class LatticeBootstrapCoordinatorGrainTests
{
    [Test]
    public async Task A_kickoff_remembers_the_operation_id_it_supersedes()
    {
        var fake = new FakePersistentState<BootstrapCoordinatorState>();
        fake.State.InProgress = false;
        fake.State.Phase = LatticeBootstrapState.Failed;
        fake.State.OperationId = "old-op";
        var (grain, _, _, _, _, _, _, _) = Create(fake);

        Assert.That(await grain.TryInitiateBootstrapAsync(SourceCluster), Is.True);

        Assert.Multiple(() =>
        {
            Assert.That(fake.State.OperationId, Is.Not.EqualTo("old-op"));
            Assert.That(fake.State.SupersededOperationIds, Is.EqualTo(new[] { "old-op" }));
        });
    }

    [Test]
    public async Task Superseded_operation_ids_are_capped_keeping_the_newest()
    {
        var fake = new FakePersistentState<BootstrapCoordinatorState>();
        fake.State.InProgress = false;
        fake.State.Phase = LatticeBootstrapState.Failed;
        fake.State.OperationId = "newest";
        fake.State.SupersededOperationIds = Enumerable.Range(0, LatticeBootstrapCoordinatorGrain.MaxSupersededOperationIds)
            .Select(i => $"op-{i}")
            .ToList();
        var (grain, _, _, _, _, _, _, _) = Create(fake);

        await grain.TryInitiateBootstrapAsync(SourceCluster);

        Assert.Multiple(() =>
        {
            Assert.That(fake.State.SupersededOperationIds, Has.Count.EqualTo(LatticeBootstrapCoordinatorGrain.MaxSupersededOperationIds));
            Assert.That(fake.State.SupersededOperationIds, Does.Not.Contain("op-0"));
            Assert.That(fake.State.SupersededOperationIds[^1], Is.EqualTo("newest"));
        });
    }

    [Test]
    public void A_kickoff_whose_persist_fails_restores_the_superseded_ids()
    {
        var fake = new FakePersistentState<BootstrapCoordinatorState>();
        fake.State.OperationId = "old-op";
        var (grain, _, _, _, _, _, _, _) = Create(fake);
        fake.ThrowOnWrite = new InvalidOperationException("write boom");

        Assert.ThrowsAsync<InvalidOperationException>(() => grain.TryInitiateBootstrapAsync(SourceCluster));

        Assert.That(fake.State.SupersededOperationIds, Is.Empty);
    }

    [Test]
    public async Task A_copy_held_under_a_superseded_operation_id_is_discarded_before_the_copy_starts()
    {
        var fake = new FakePersistentState<BootstrapCoordinatorState>();
        Seed(fake, LatticeBootstrapState.RequestingSnapshot);
        fake.State.UseShadowCopy = true;
        fake.State.SupersededOperationIds = ["old-op"];
        var (grain, _, factory, _, _, _, _, _) = Create(fake);
        var resize = factory.GetGrain<ITreeResizeGrain>(Tree);
        resize.GetHeldBootstrapCopyOperationIdAsync().Returns("old-op");
        resize.IsIdleAsync().Returns(false);
        resize.RequestBootstrapCopyAbortAsync("old-op").Returns(false);

        await grain.ProcessNextPhaseAsync();

        Assert.Multiple(async () =>
        {
            Assert.That(fake.State.InProgress, Is.True);
            Assert.That(fake.State.Phase, Is.EqualTo(LatticeBootstrapState.RequestingSnapshot));
            await resize.Received(1).RequestBootstrapCopyAbortAsync("old-op");
            await resize.DidNotReceive().BeginBootstrapCopyAsync(Arg.Any<string>());
        });

        resize.RequestBootstrapCopyAbortAsync("old-op").Returns(true);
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

        Assert.Multiple(async () =>
        {
            await resize.Received(1).BeginBootstrapCopyAsync("test-op");
            await resize.Received(2).RequestBootstrapCopyAbortAsync("old-op");
            Assert.That(fake.State.SupersededOperationIds, Is.Empty);
        });
    }

    [Test]
    public async Task A_copy_held_under_an_operation_id_this_coordinator_never_superseded_is_left_alone()
    {
        var fake = new FakePersistentState<BootstrapCoordinatorState>();
        Seed(fake, LatticeBootstrapState.RequestingSnapshot);
        fake.State.UseShadowCopy = true;
        fake.State.SupersededOperationIds = ["old-op"];
        var (grain, _, factory, _, _, _, _, _) = Create(fake);
        var resize = factory.GetGrain<ITreeResizeGrain>(Tree);
        resize.GetHeldBootstrapCopyOperationIdAsync().Returns("someone-else");
        resize.IsIdleAsync().Returns(false);

        await grain.ProcessNextPhaseAsync();

        await resize.DidNotReceive().RequestBootstrapCopyAbortAsync(Arg.Any<string>());
        await resize.DidNotReceive().AbortBootstrapCopyAsync(Arg.Any<string>());
        await resize.DidNotReceive().BeginBootstrapCopyAsync(Arg.Any<string>());
    }

    [Test]
    public async Task A_superseded_copy_that_refuses_its_discard_is_kept_and_no_longer_tracked()
    {
        var fake = new FakePersistentState<BootstrapCoordinatorState>();
        Seed(fake, LatticeBootstrapState.RequestingSnapshot);
        fake.State.UseShadowCopy = true;
        fake.State.SupersededOperationIds = ["old-op"];
        var (grain, _, factory, _, _, _, _, _) = Create(fake);
        var resize = factory.GetGrain<ITreeResizeGrain>(Tree);
        resize.GetHeldBootstrapCopyOperationIdAsync().Returns("old-op");
        resize.IsIdleAsync().Returns(false);
        resize.RequestBootstrapCopyAbortAsync("old-op")
            .ThrowsAsync(new InvalidOperationException("The bootstrap copy is authoritative."));

        await grain.ProcessNextPhaseAsync();

        Assert.Multiple(async () =>
        {
            Assert.That(fake.State.InProgress, Is.True, "the bootstrap keeps waiting, bounded as before");
            Assert.That(fake.State.SupersededOperationIds, Is.Empty);
            await resize.DidNotReceive().BeginBootstrapCopyAsync(Arg.Any<string>());
        });

        await grain.ProcessNextPhaseAsync();

        await resize.Received(1).RequestBootstrapCopyAbortAsync("old-op");
    }
}
