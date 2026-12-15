using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Timers;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6384: retiring a consolidation donor must not hold the caller - the
/// fold coordinator - for the whole storage walk. Under load a single slow leaf
/// clear held the coordinator and the donor's shard root for tens of seconds and
/// timed out the shrink's folds. The retired flag is what makes the shard a
/// routing tombstone, so it is persisted in-call; the storage release runs on a
/// deferred grain-timer turn.
/// </summary>
public partial class ShardRootGrainRetireTests
{
    private static ITimerRegistry CreateTimerRegistry()
    {
        var timers = Substitute.For<ITimerRegistry>();
        timers.RegisterGrainTimer(
                Arg.Any<IGrainContext>(),
                Arg.Any<Func<Func<CancellationToken, Task>, CancellationToken, Task>>(),
                Arg.Any<Func<CancellationToken, Task>>(),
                Arg.Any<GrainTimerCreationOptions>())
            .Returns(_ => Substitute.For<IGrainTimer>());
        return timers;
    }

    private static Func<CancellationToken, Task>? CapturedReleaseCallback(ITimerRegistry timers)
    {
        var call = timers.ReceivedCalls()
            .LastOrDefault(c => c.GetMethodInfo().Name == nameof(ITimerRegistry.RegisterGrainTimer));
        return (Func<CancellationToken, Task>?)call?.GetArguments()[2];
    }

    [Test]
    public async Task Retire_returns_without_waiting_for_a_slow_storage_release()
    {
        var timers = CreateTimerRegistry();
        var h = CreateHarness(timers: timers);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        h.Leaf.ClearGrainStateAsync().Returns(_ => gate.Task);

        var retire = h.Grain.RetireAsync();
        var finished = await Task.WhenAny(retire, Task.Delay(TimeSpan.FromSeconds(5)));
        gate.TrySetResult();

        Assert.That(finished, Is.SameAs(retire),
            "RetireAsync must not hold its caller for the storage walk; a slow leaf clear stalls the fold coordinator.");
        await retire;
        Assert.Multiple(() =>
        {
            Assert.That(h.State.State.IsRetired, Is.True, "the routing tombstone is persisted in-call");
            Assert.That(h.State.State.MovedAwaySlots.Keys, Is.EquivalentTo(new[] { 1, 3 }));
        });
    }

    [Test]
    public async Task Retire_releases_the_storage_on_the_deferred_timer_turn()
    {
        var timers = CreateTimerRegistry();
        var h = CreateHarness(timers: timers);

        await h.Grain.RetireAsync();

        await h.Leaf.DidNotReceive().ClearGrainStateAsync();
        Assert.That(h.State.State.RootNodeId, Is.Not.Null, "the release has not run yet");

        var release = CapturedReleaseCallback(timers);
        Assert.That(release, Is.Not.Null, "the release must be scheduled");
        await release!(CancellationToken.None);

        await h.Leaf.Received().ClearGrainStateAsync();
        Assert.Multiple(() =>
        {
            Assert.That(h.State.State.IsRetired, Is.True);
            Assert.That(h.State.State.RootNodeId, Is.Null);
            Assert.That(h.State.State.MovedAwaySlots.Keys, Is.EquivalentTo(new[] { 1, 3 }));
        });
    }

    [Test]
    public async Task A_failed_deferred_release_is_rescheduled()
    {
        var timers = CreateTimerRegistry();
        var h = CreateHarness(timers: timers);
        await h.Grain.RetireAsync();
        var first = CapturedReleaseCallback(timers)!;

        h.Leaf.ClearGrainStateAsync().Returns(
            _ => Task.FromException(new TimeoutException("slow leaf")),
            _ => Task.CompletedTask);
        await first(CancellationToken.None);

        Assert.That(h.State.State.RootNodeId, Is.Not.Null, "a failed walk leaves the storage for the retry");
        var registrations = timers.ReceivedCalls()
            .Count(c => c.GetMethodInfo().Name == nameof(ITimerRegistry.RegisterGrainTimer));
        Assert.That(registrations, Is.EqualTo(2), "the failed release must be rescheduled");
        await CapturedReleaseCallback(timers)!(CancellationToken.None);

        Assert.That(h.State.State.RootNodeId, Is.Null, "the rescheduled release completes the walk");
    }

    [Test]
    public async Task Activation_resumes_an_unfinished_release_of_a_retired_shard()
    {
        var timers = CreateTimerRegistry();
        var h = CreateHarness(timers: timers);
        h.State.State.IsRetired = true;

        await ((IGrainBase)h.Grain).OnActivateAsync(CancellationToken.None);

        var release = CapturedReleaseCallback(timers);
        Assert.That(release, Is.Not.Null, "a retired shard that still holds storage must resume its release");
        await release!(CancellationToken.None);
        Assert.That(h.State.State.RootNodeId, Is.Null);
    }
}
