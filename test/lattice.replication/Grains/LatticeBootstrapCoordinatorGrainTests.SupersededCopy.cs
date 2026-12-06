using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Replication.Grains;
using Orleans.Lattice.Replication.Tests.Fakes;

namespace Orleans.Lattice.Replication.Tests.Grains;

/// <summary>
/// Issue #6340, round two: a bootstrap whose shadow copy is superseded used to
/// await the copy's abort inside the failing turn. That abort waits on the
/// copy's tree deletion, which outlasted the call timeout, so the coordinator
/// never pivoted and no re-seed started. A superseded copy is now discarded in
/// the background and held discard-pending, and a split refusal of the copy's
/// start is waited out up to a ceiling instead of failing at once.
/// </summary>
public partial class LatticeBootstrapCoordinatorGrainTests
{
    private static InvalidOperationException SupersededRefusal() =>
        new("The bootstrap copy was superseded. " + BootstrapCopySupersession.RefusalMarker);

    private static InvalidOperationException SplitRefusal() =>
        new(ShardMigrationResizeInterlock.MigrationInProgressRefusalPrefix + " on shard 1.");

    [Test]
    public async Task A_superseded_copy_is_held_discard_pending_without_awaiting_its_abort()
    {
        var (grain, fake, resize, hwm, _) = CreateSupersededShadowBootstrap();
        resize.IsBootstrapCopyReadyAsync(Arg.Any<string>()).ThrowsAsync(SupersededRefusal());
        var abort = new TaskCompletionSource();
        resize.AbortBootstrapCopyAsync(Arg.Any<string>()).Returns(abort.Task);

        var pivot = grain.ProcessNextPhaseAsync();
        Assert.That(pivot.IsCompleted, Is.True, "the pivot must not wait on the copy's abort");
        Assert.ThrowsAsync<InvalidOperationException>(() => pivot);

        Assert.Multiple(async () =>
        {
            Assert.That(fake.State.Phase, Is.EqualTo(LatticeBootstrapState.Failed));
            Assert.That(fake.State.InProgress, Is.True, "held only to finish the discard");
            Assert.That(fake.State.ShadowCopyTreeId, Is.EqualTo($"{Tree}/shadow"), "the copy is not orphaned");
            Assert.That(fake.State.ShadowCopyCutoverComplete, Is.False);
            await resize.Received(1).AbortBootstrapCopyAsync("test-op");
            await hwm.DidNotReceive().ClearBootstrapFloorAsync(Arg.Any<CancellationToken>());
            Assert.ThrowsAsync<InvalidOperationException>(() => grain.TryInitiateBootstrapAsync(OtherSource));
        });

        abort.SetResult();
        fake.State.NextRedriveAtUtcTicks = 0;
        await grain.ProcessNextPhaseAsync();

        Assert.Multiple(async () =>
        {
            Assert.That(fake.State.InProgress, Is.False);
            Assert.That(fake.State.ShadowCopyTreeId, Is.Null);
            await hwm.Received(1).ClearBootstrapFloorAsync(Arg.Any<CancellationToken>());
            Assert.That(await grain.TryInitiateBootstrapAsync(SourceCluster), Is.True, "a re-seed can start again");
        });
    }

    [Test]
    public void A_superseded_refusal_during_the_incremental_handoff_is_also_held_discard_pending()
    {
        var (grain, fake, resize, _, _) = CreateSupersededShadowBootstrap();
        fake.State.Phase = LatticeBootstrapState.IncrementalHandoff;
        resize.IsBootstrapCopyReadyAsync(Arg.Any<string>()).ThrowsAsync(SupersededRefusal());
        resize.AbortBootstrapCopyAsync(Arg.Any<string>()).Returns(new TaskCompletionSource().Task);

        var pivot = grain.ProcessNextPhaseAsync();

        Assert.That(pivot.IsCompleted, Is.True);
        Assert.Multiple(() =>
        {
            Assert.That(fake.State.Phase, Is.EqualTo(LatticeBootstrapState.Failed));
            Assert.That(fake.State.InProgress, Is.True);
            Assert.That(fake.State.ShadowCopyTreeId, Is.Not.Null);
        });
    }

    [Test]
    public async Task A_split_refusal_of_the_copy_start_is_waited_out_below_the_ceiling()
    {
        var fake = new FakePersistentState<BootstrapCoordinatorState>();
        Seed(fake, LatticeBootstrapState.RequestingSnapshot);
        fake.State.UseShadowCopy = true;
        var (grain, _, factory, _, _, _, _, _) = Create(fake);
        var resize = factory.GetGrain<ITreeResizeGrain>(Tree);
        resize.BeginBootstrapCopyAsync(Arg.Any<string>()).ThrowsAsync(SplitRefusal());

        await grain.ProcessNextPhaseAsync();

        Assert.Multiple(() =>
        {
            Assert.That(fake.State.Phase, Is.EqualTo(LatticeBootstrapState.RequestingSnapshot));
            Assert.That(fake.State.InProgress, Is.True);
            Assert.That(fake.State.ShadowCopyTreeId, Is.Null);
        });

        resize.BeginBootstrapCopyAsync(Arg.Any<string>()).Returns($"{Tree}/shadow");
        try
        {
            await grain.ProcessNextPhaseAsync();
        }
        catch (Exception)
        {
            // The drain beyond the copy start is not faked here; only the recorded copy matters.
        }

        await resize.Received(2).BeginBootstrapCopyAsync("test-op");
    }

    [Test]
    public async Task A_split_refusal_past_the_ceiling_fails_the_bootstrap()
    {
        var fake = new FakePersistentState<BootstrapCoordinatorState>();
        Seed(fake, LatticeBootstrapState.RequestingSnapshot);
        fake.State.UseShadowCopy = true;
        var (grain, _, factory, _, _, _, _, _) = Create(fake);
        var resize = factory.GetGrain<ITreeResizeGrain>(Tree);
        resize.BeginBootstrapCopyAsync(Arg.Any<string>()).ThrowsAsync(SplitRefusal());

        await grain.ProcessNextPhaseAsync();
        grain.SplitRefusalMaxWait = TimeSpan.Zero;

        Assert.ThrowsAsync<InvalidOperationException>(() => grain.ProcessNextPhaseAsync());
        Assert.That(fake.State.Phase, Is.EqualTo(LatticeBootstrapState.Failed));
    }
}
