using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Views;

namespace Orleans.Lattice.Tests.Views;

public sealed partial class ViewMaintainerMaintenanceCancellationTests
{
    [Test]
    public async Task EnsureBound_source_swap_heal_advances_in_bounded_slices_before_swapping()
    {
        var h = Create(bound: Retired, sourceKeyCount: 5);
        h.Grain.HealSliceKeyBudget = 2;

        // Three projection slices (2 + 2 + 1 keys); the first also begins and scans,
        // the last one swaps.
        const int stepsBeforeSwap = 2;
        for (var step = 0; step < stepsBeforeSwap; step++)
        {
            Assert.That(await h.Grain.EnsureBoundForTestingAsync(h.Registration), Is.True,
                "a heal in progress must short-circuit the drain");
            Assert.Multiple(() =>
            {
                Assert.That(h.State.State.ActiveGeneration, Is.EqualTo(0),
                    $"step {step} must not publish the generation before the final slice");
                Assert.That(h.State.State.BoundPhysicalTreeId, Is.EqualTo(Retired));
            });
        }

        Assert.That(await h.Grain.EnsureBoundForTestingAsync(h.Registration), Is.True);
        Assert.Multiple(() =>
        {
            Assert.That(h.State.State.ActiveGeneration, Is.EqualTo(1));
            Assert.That(h.State.State.BoundPhysicalTreeId, Is.EqualTo(First));
        });
        await h.Reader.Received(1).GetHeadOffsetAsync(First, 0, Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task EnsureBound_heal_restarts_after_a_decommission_cancellation_invalidates_it()
    {
        var h = Create(bound: Retired, sourceKeyCount: 5);
        h.Grain.HealSliceKeyBudget = 2;
        await h.Grain.EnsureBoundForTestingAsync(h.Registration);
        await h.Grain.EnsureBoundForTestingAsync(h.Registration);
        await h.Reader.Received(1).GetHeadOffsetAsync(First, 0, Arg.Any<CancellationToken>());

        await h.Grain.CancelMaintenanceForDecommissionAsync();
        await h.Grain.EnsureBoundForTestingAsync(h.Registration);

        await h.Reader.Received(2).GetHeadOffsetAsync(First, 0, Arg.Any<CancellationToken>());
        Assert.That(h.State.State.ActiveGeneration, Is.EqualTo(0),
            "the restarted heal must begin again rather than resume the invalidated one");
    }

    [Test]
    public async Task EnsureBound_heal_backs_off_after_a_transient_begin_timeout()
    {
        var h = Create(bound: Retired, sourceKeyCount: 1);
        var calls = 0;
        h.Reader.GetHeadOffsetAsync(First, 0, Arg.Any<CancellationToken>())
            .Returns(_ => ++calls == 1
                ? Task.FromException<long>(new TimeoutException("replay read timed out"))
                : Task.FromResult(0L));

        Assert.That(async () => await h.Grain.EnsureBoundForTestingAsync(h.Registration),
            Throws.InstanceOf<TimeoutException>());

        Assert.That(await h.Grain.EnsureBoundForTestingAsync(h.Registration), Is.True,
            "a heal in backoff must still short-circuit the drain");
        Assert.That(calls, Is.EqualTo(1), "the drain inside the backoff window must not re-run the heal step");

        h.Clock.Advance(ViewMaintainerGrain.HealTransientBackoffInitial + TimeSpan.FromMilliseconds(1));
        Assert.That(await h.Grain.EnsureBoundForTestingAsync(h.Registration), Is.True);
        Assert.Multiple(() =>
        {
            Assert.That(calls, Is.EqualTo(2));
            Assert.That(h.State.State.ActiveGeneration, Is.EqualTo(1));
            Assert.That(h.State.State.BoundPhysicalTreeId, Is.EqualTo(First));
        });
    }

    [Test]
    public async Task EnsureBound_heal_keeps_its_progress_across_a_transient_projection_timeout()
    {
        var h = Create(bound: Retired, sourceKeyCount: 5);
        h.Grain.HealSliceKeyBudget = 2;
        await h.Grain.EnsureBoundForTestingAsync(h.Registration);

        h.Source.GetWithVersionAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromException<VersionedValue>(new TimeoutException("source read timed out")));
        Assert.That(async () => await h.Grain.EnsureBoundForTestingAsync(h.Registration),
            Throws.InstanceOf<TimeoutException>());

        h.Source.GetWithVersionAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(_ => Task.FromResult(new VersionedValue
            { Value = [1], Version = new HybridLogicalClock { WallClockTicks = 10 } }));
        h.Clock.Advance(ViewMaintainerGrain.HealTransientBackoffInitial + TimeSpan.FromMilliseconds(1));
        await h.Grain.EnsureBoundForTestingAsync(h.Registration);
        await h.Grain.EnsureBoundForTestingAsync(h.Registration);

        Assert.That(h.State.State.ActiveGeneration, Is.EqualTo(1));
        await h.Reader.Received(1).GetHeadOffsetAsync(First, 0, Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task EnsureBound_heal_resumes_past_a_transient_shadow_clear_timeout_without_recapturing()
    {
        var h = Create(bound: Retired, sourceKeyCount: 1);
        var clears = 0;
        h.Shadow.KeysAsync(Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<bool>(), Arg.Any<bool?>(), Arg.Any<CancellationToken>())
            .Returns(_ => ++clears == 1 ? ThrowingKeys(new TimeoutException("shadow clear timed out")) : KeysFrom([], null));

        Assert.That(async () => await h.Grain.EnsureBoundForTestingAsync(h.Registration),
            Throws.InstanceOf<TimeoutException>());

        h.Clock.Advance(ViewMaintainerGrain.HealTransientBackoffInitial + TimeSpan.FromMilliseconds(1));
        Assert.That(await h.Grain.EnsureBoundForTestingAsync(h.Registration), Is.True);

        Assert.Multiple(() =>
        {
            Assert.That(h.State.State.ActiveGeneration, Is.EqualTo(1),
                "the resumed heal must publish the generation it began, not mint another");
            Assert.That(h.State.State.BoundPhysicalTreeId, Is.EqualTo(First));
        });
        await h.Reader.Received(1).GetHeadOffsetAsync(First, 0, Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task EnsureBound_logs_the_identity_change_once_across_heal_backoff_drains()
    {
        var h = Create(bound: Retired, sourceKeyCount: 1);
        var calls = 0;
        h.Reader.GetHeadOffsetAsync(First, 0, Arg.Any<CancellationToken>())
            .Returns(_ => ++calls == 1
                ? Task.FromException<long>(new TimeoutException("replay read timed out"))
                : Task.FromResult(0L));

        Assert.That(async () => await h.Grain.EnsureBoundForTestingAsync(h.Registration),
            Throws.InstanceOf<TimeoutException>());
        await h.Grain.EnsureBoundForTestingAsync(h.Registration);
        await h.Grain.EnsureBoundForTestingAsync(h.Registration);
        h.Clock.Advance(ViewMaintainerGrain.HealTransientBackoffInitial + TimeSpan.FromMilliseconds(1));
        await h.Grain.EnsureBoundForTestingAsync(h.Registration);

        Assert.That(h.State.State.BoundPhysicalTreeId, Is.EqualTo(First));
        Assert.That(h.Logs.Warnings.Count(w => w.Message.Contains("physical identity changed", StringComparison.Ordinal)),
            Is.EqualTo(1), "a heal held in backoff must not re-log the transition on every drain");
    }

    private static async IAsyncEnumerable<string> ThrowingKeys(Exception fault)
    {
        await Task.Yield();
        throw fault;
#pragma warning disable CS0162 // Unreachable: the yield makes this an iterator.
        yield break;
#pragma warning restore CS0162
    }

    [Test]
    public async Task EnsureBound_heal_restarts_without_backoff_after_a_non_transient_fault()
    {
        var h = Create(bound: Retired, sourceKeyCount: 1);
        var calls = 0;
        h.Reader.GetHeadOffsetAsync(First, 0, Arg.Any<CancellationToken>())
            .Returns(_ => ++calls == 1
                ? Task.FromException<long>(new InvalidOperationException("real fault"))
                : Task.FromResult(0L));

        Assert.That(async () => await h.Grain.EnsureBoundForTestingAsync(h.Registration),
            Throws.InvalidOperationException);
        Assert.That(await h.Grain.EnsureBoundForTestingAsync(h.Registration), Is.True);

        Assert.Multiple(() =>
        {
            Assert.That(calls, Is.EqualTo(2), "a real fault must not be delayed by the transient backoff");
            Assert.That(h.State.State.ActiveGeneration, Is.EqualTo(1));
        });
    }

    [Test]
    public void IsTransientHealFailure_classifies_timeouts_saturation_and_cancellations()
    {
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        Assert.Multiple(() =>
        {
            Assert.That(ViewMaintainerGrain.IsTransientHealFailure(new TimeoutException(), default, default), Is.True);
            Assert.That(ViewMaintainerGrain.IsTransientHealFailure(new OperationCanceledException(), default, default), Is.True,
                "a cancellation nobody asked for is a call deadline");
            Assert.That(ViewMaintainerGrain.IsTransientHealFailure(new OperationCanceledException(), cancelled.Token, default), Is.False);
            Assert.That(ViewMaintainerGrain.IsTransientHealFailure(new OperationCanceledException(), default, cancelled.Token), Is.False);
            Assert.That(ViewMaintainerGrain.IsTransientHealFailure(new InvalidOperationException(), default, default), Is.False);
        });
    }

    [Test]
    public void HealTransientBackoffDelay_doubles_up_to_the_ceiling()
    {
        Assert.Multiple(() =>
        {
            Assert.That(ViewMaintainerGrain.HealTransientBackoffDelay(1), Is.EqualTo(ViewMaintainerGrain.HealTransientBackoffInitial));
            Assert.That(ViewMaintainerGrain.HealTransientBackoffDelay(2), Is.EqualTo(ViewMaintainerGrain.HealTransientBackoffInitial * 2));
            Assert.That(ViewMaintainerGrain.HealTransientBackoffDelay(16), Is.EqualTo(ViewMaintainerGrain.HealTransientBackoffMax));
        });
    }
}
