using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The detached soft-delete teardown (issue #6517): a delete call returns once
/// the deletion is durably recorded, even when marking the shards deleted
/// outlasts the caller's response timeout, and the owed teardown is completed
/// by the activation's timer.
/// </summary>
public partial class TreeDeletionGrainTests
{
    [Test]
    public async Task DeleteTree_returns_once_recorded_when_the_shard_teardown_stalls()
    {
        var h = CreateTimedGrain();
        var stalled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        for (var i = 0; i < ShardCount; i++)
            h.Factory.GetGrain<IShardRootGrain>($"{TreeId}/{i}").MarkDeletedAsync().Returns(stalled.Task);

        var window = TreeDeletionGrain.TeardownObservationWindow;
        TreeDeletionGrain.TeardownObservationWindow = TimeSpan.FromMilliseconds(50);
        try
        {
            var delete = h.Grain.DeleteTreeAsync();
            var finished = await Task.WhenAny(delete, Task.Delay(TimeSpan.FromSeconds(10)));

            Assert.That(finished, Is.SameAs(delete), "the delete call waited on the stalled shard teardown");
            await delete;
            Assert.Multiple(() =>
            {
                Assert.That(h.State.State.IsDeleted, Is.True);
                Assert.That(h.State.State.SoftDeleteTeardownPending, Is.True);
                Assert.That(TimerOptions(h.Timers), Has.Count.EqualTo(1));
            });
            await h.Reminders.Received().RegisterOrUpdateReminder(
                Arg.Any<GrainId>(), KeepaliveReminderName, Arg.Any<TimeSpan>(), Arg.Any<TimeSpan>());
            await h.Factory.GetGrain<ITombstoneCompactionGrain>(TreeId).DidNotReceive().UnregisterReminderAsync();

            stalled.SetResult();
            await TickLatestTimerAsync(h.Timers);

            Assert.That(h.State.State.SoftDeleteTeardownPending, Is.False);
            await h.Factory.GetGrain<ITombstoneCompactionGrain>(TreeId).Received(1).UnregisterReminderAsync();
        }
        finally
        {
            TreeDeletionGrain.TeardownObservationWindow = window;
            stalled.TrySetResult();
        }
    }

    [Test]
    public async Task DeleteTree_clears_the_owed_teardown_inline_when_it_completes_promptly()
    {
        var h = CreateTimedGrain();

        await h.Grain.DeleteTreeAsync();

        Assert.Multiple(() =>
        {
            Assert.That(h.State.State.IsDeleted, Is.True);
            Assert.That(h.State.State.SoftDeleteTeardownPending, Is.False);
            Assert.That(TimerOptions(h.Timers), Is.Empty);
        });
    }

    [Test]
    public async Task Activation_resumes_an_owed_teardown_recorded_by_an_earlier_activation()
    {
        var h = CreateTimedGrain(s =>
        {
            DeletedJustNow(s);
            s.SoftDeleteTeardownPending = true;
        });

        await ((IGrainBase)h.Grain).OnActivateAsync(CancellationToken.None);
        await TickLatestTimerAsync(h.Timers);

        Assert.That(h.State.State.SoftDeleteTeardownPending, Is.False);
        for (var i = 0; i < ShardCount; i++)
            await h.Factory.GetGrain<IShardRootGrain>($"{TreeId}/{i}").Received(1).MarkDeletedAsync();
    }
}
