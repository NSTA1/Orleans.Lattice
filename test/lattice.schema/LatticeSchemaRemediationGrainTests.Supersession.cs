using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Schema.Tests;

public partial class LatticeSchemaRemediationGrainTests
{
    // Issue #5289: the cutover publishes only over the physical tree it captured.

    [Test]
    public async Task Cutover_superseded_before_it_starts_installs_no_policy_swaps_nothing_and_aborts_naming_it()
    {
        var h = CreateGrain(new[] { ("k1", "{\"a\":1}") });
        h.Registry.ResolveAsync(TreeId).Returns(TreeId);
        await h.Grain.AcceptAsync(LatticeValueTransform.Passthrough(), JsonPolicy(), "op");
        while (h.State.State.Phase != LatticeSchemaRemediationPhase.Cutover)
        {
            await h.Grain.RunSliceAsync("op");
        }

        h.Registry.ResolveAsync(TreeId).Returns("admin-copy");
        var report = (await h.Grain.RunSliceAsync("op")).Report;

        Assert.Multiple(async () =>
        {
            Assert.That(report.DidAbort, Is.True);
            Assert.That(report.OffendingKey, Is.Null);
            Assert.That(report.Reason, Does.Contain("'admin-copy'").And.Contain("superseded"));
            Assert.That(h.State.State.InProgress, Is.False);
            Assert.That(h.State.State.AliasReservationId, Is.Null, "the reservation is released");
            await h.PolicyStore.DidNotReceive().SetPolicyAsync(
                Arg.Any<string>(), Arg.Any<LatticeSchemaPolicy>(), Arg.Any<CancellationToken>());
            await h.Registry.DidNotReceive().SwapAliasAsync(
                Arg.Any<string>(), Arg.Any<string>(), Arg.Any<ShardMap>(), Arg.Any<int?>(), Arg.Any<string?>());
            await h.Destination.Received(1).DeleteTreeAsync();
        });
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task Cutover_superseded_at_its_swap_restores_the_prior_policy_and_aborts(bool hadPolicy)
    {
        var prior = hadPolicy ? MaxLenPolicy(100) : null;
        var h = CreateGrain(new[] { ("k1", "{\"a\":1}") }, existingPolicy: prior);
        var current = TreeId;
        h.Registry.ResolveAsync(TreeId).Returns(_ => Task.FromResult(current));
        h.Registry.SwapAliasAsync(TreeId, Arg.Any<string>(), Arg.Any<ShardMap>(), Arg.Any<int?>(), Arg.Any<string?>())
            .Returns(_ =>
            {
                // A change that landed between the cutover's check and its swap: the
                // registry's expected-identity fence refuses the swap.
                current = "admin-copy";
                return Task.FromException<TreeRegistryEntry?>(new InvalidOperationException("moved"));
            });

        var report = await h.Grain.StartAsync(LatticeValueTransform.Passthrough(), JsonPolicy());

        Assert.Multiple(async () =>
        {
            Assert.That(report.DidAbort, Is.True);
            Assert.That(report.OffendingKey, Is.Null);
            Assert.That(report.Reason, Does.Contain("'admin-copy'"));
            Assert.That(h.State.State.AliasReservationId, Is.Null, "the reservation is released");
            if (hadPolicy)
            {
                await h.PolicyStore.Received(1).SetPolicyAsync(TreeId, prior!, Arg.Any<CancellationToken>());
            }
            else
            {
                await h.PolicyStore.Received(1).ClearPolicyAsync(TreeId, Arg.Any<CancellationToken>());
            }

            await h.Destination.Received(1).DeleteTreeAsync();
        });
    }

    // Issue #6527: discarding a destination never holds the grain turn on its
    // soft-delete, which a saturated cluster can stall past the call timeout.

    [Test]
    public async Task A_restart_over_a_bootstrap_copy_does_not_wait_on_the_discarded_destination_soft_delete()
    {
        var h = CreateGrain(new[] { ("k1", "{\"a\":1}") });
        h.Grain.SliceObservationWindow = TimeSpan.Zero;
        var resize = Substitute.For<ITreeResizeGrain>();
        resize.IsBootstrapCopyCutoverTreeAsync("bootstrap-copy").Returns(true);
        h.GrainFactory.GetGrain<ITreeResizeGrain>(TreeId).Returns(resize);
        var hung = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        h.Destination.DeleteTreeAsync(Arg.Any<CancellationToken>()).Returns(hung.Task);
        await h.Grain.AcceptAsync(LatticeValueTransform.Passthrough(), JsonPolicy(), "op");
        while (h.State.State.Phase != LatticeSchemaRemediationPhase.Cutover)
        {
            await h.Grain.RunSliceAsync("op");
        }

        var discarded = h.State.State.DestinationTreeId;
        h.Registry.ResolveAsync(TreeId).Returns("bootstrap-copy");
        var slice = h.Grain.RunSliceAsync("op");
        var finished = await Task.WhenAny(slice, Task.Delay(TimeSpan.FromSeconds(10)));

        Assert.That(finished, Is.SameAs(slice), "the restart must not wait on the hung soft-delete");
        await slice;
        Assert.Multiple(async () =>
        {
            Assert.That(h.State.State.InProgress, Is.True);
            Assert.That(h.State.State.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.Build), "issue #6571: the passed dry run is not repeated");
            Assert.That(h.State.State.PhaseTotal, Is.EqualTo(1), "the build's total is the copied count");
            Assert.That(h.State.State.SourcePhysicalTreeId, Is.EqualTo("bootstrap-copy"));
            Assert.That(h.State.State.DestinationTreeId, Is.Not.EqualTo(discarded));
            Assert.That(h.Grain.LastDiscard!.IsCompleted, Is.False, "the soft-delete still runs detached");
            await h.Destination.Received(1).DeleteTreeAsync(Arg.Any<CancellationToken>());
        });
        hung.SetResult();
    }

    [Test]
    public async Task A_refused_supersession_and_a_cancel_do_not_wait_on_the_discarded_destination_soft_delete()
    {
        var hung = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var refused = CreateGrain(new[] { ("k1", "{\"a\":1}") });
        refused.Grain.SliceObservationWindow = TimeSpan.Zero;
        refused.Destination.DeleteTreeAsync(Arg.Any<CancellationToken>()).Returns(hung.Task);
        await refused.Grain.AcceptAsync(LatticeValueTransform.Passthrough(), JsonPolicy(), "op");
        while (refused.State.State.Phase != LatticeSchemaRemediationPhase.Cutover)
        {
            await refused.Grain.RunSliceAsync("op");
        }

        refused.Registry.ResolveAsync(TreeId).Returns("admin-copy");
        var slice = refused.Grain.RunSliceAsync("op");

        var seed = ReservedInFlight(LatticeSchemaRemediationPhase.Build);
        var cancelled = CreateGrain(FiveDocuments, seed);
        cancelled.Destination.DeleteTreeAsync(Arg.Any<CancellationToken>()).Returns(hung.Task);
        var cancel = cancelled.Grain.CancelAsync("op-rollback");

        var both = Task.WhenAll(slice, cancel);
        var finished = await Task.WhenAny(both, Task.Delay(TimeSpan.FromSeconds(10)));

        Assert.That(finished, Is.SameAs(both), "neither path may wait on the hung soft-delete");
        Assert.Multiple(() =>
        {
            Assert.That(slice.Result.Report.DidAbort, Is.True);
            Assert.That(refused.State.State.InProgress, Is.False);
            Assert.That(cancel.Result.WasCancelled, Is.True);
            Assert.That(cancelled.State.State.InProgress, Is.False);
        });
        hung.SetResult();
    }

    [Test]
    public async Task A_failed_detached_soft_delete_still_leaves_the_remediation_aborted()
    {
        var seed = InFlightTransform(
            LatticeSchemaRemediationPhase.Build,
            LatticeValueTransform.Passthrough(),
            MaxLenPolicy(3));
        var h = CreateGrain(new[] { ("k1", "{\"too\":\"big\"}") }, seed);
        h.Destination.DeleteTreeAsync(Arg.Any<CancellationToken>())
            .Returns(Task.FromException(new InvalidOperationException("delete failed")));

        await h.Grain.RunRemediationPassAsync();

        Assert.That(h.State.State.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.Aborted));
        Assert.That(h.Grain.LastDiscard!.IsFaulted, Is.True);
    }

    [Test]
    public void Cutover_swap_refused_while_still_on_the_captured_source_stays_in_cutover_for_retry()
    {
        // A refusal that is not a supersession - the tree still resolves to the
        // source - keeps the documented retry contract: in flight, reservation held.
        var h = CreateGrain(new[] { ("k1", "{\"a\":1}") });
        h.Registry.SwapAliasAsync(TreeId, Arg.Any<string>(), Arg.Any<ShardMap>(), Arg.Any<int?>(), Arg.Any<string?>())
            .Returns(Task.FromException<TreeRegistryEntry?>(new InvalidOperationException("refused")));

        Assert.ThrowsAsync<InvalidOperationException>(
            () => h.Grain.StartAsync(LatticeValueTransform.Passthrough(), JsonPolicy()));

        Assert.Multiple(() =>
        {
            Assert.That(h.State.State.InProgress, Is.True);
            Assert.That(h.State.State.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.Cutover));
            Assert.That(h.State.State.AliasReservationId, Is.Not.Null);
        });
    }
}
