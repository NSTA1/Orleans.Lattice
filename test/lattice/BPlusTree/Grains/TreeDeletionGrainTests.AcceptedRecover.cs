using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The accept-then-poll recovery (issue #6441): <see cref="TreeDeletionGrain.BeginRecoverAsync"/>
/// records the recovery and hands the shard walk to a timer, so a recovery whose
/// walk outlasts one grain call's deadline still completes and can be polled.
/// </summary>
public partial class TreeDeletionGrainTests
{
    private static async Task TickLatestTimerAsync(ITimerRegistry timers)
    {
        var call = timers.ReceivedCalls()
            .Last(c => c.GetMethodInfo().Name == nameof(ITimerRegistry.RegisterGrainTimer));
        var args = call.GetArguments();
        var invoke = (Func<Func<CancellationToken, Task>, CancellationToken, Task>)args[1]!;
        await invoke((Func<CancellationToken, Task>)args[2]!, CancellationToken.None);
    }

    [Test]
    public void BeginRecover_on_a_live_tree_throws()
    {
        var h = CreateTimedGrain();

        Assert.ThrowsAsync<InvalidOperationException>(() => h.Grain.BeginRecoverAsync());
        Assert.Multiple(() =>
        {
            Assert.That(h.State.State.RecoverInProgress, Is.False);
            Assert.That(TimerOptions(h.Timers), Is.Empty);
        });
    }

    [Test]
    public async Task BeginRecover_records_the_recovery_and_returns_without_touching_a_shard()
    {
        var h = CreateTimedGrain(DeletedJustNow);

        await h.Grain.BeginRecoverAsync();

        Assert.Multiple(() =>
        {
            Assert.That(h.State.State.RecoverInProgress, Is.True);
            Assert.That(h.State.State.IsDeleted, Is.True);
            Assert.That(TimerOptions(h.Timers), Has.Count.EqualTo(1));
        });
        await h.Reminders.Received(1).RegisterOrUpdateReminder(
            Arg.Any<GrainId>(), KeepaliveReminderName, Arg.Any<TimeSpan>(), Arg.Any<TimeSpan>());
        for (var i = 0; i < ShardCount; i++)
            await h.Factory.GetGrain<IShardRootGrain>($"{TreeId}/{i}").DidNotReceive().UnmarkDeletedAsync();
        Assert.That((await h.Grain.GetDeletionStatusAsync()).RecoverInProgress, Is.True);
    }

    [Test]
    public async Task BeginRecover_while_the_accepted_recovery_runs_is_acknowledged_without_re_arming()
    {
        var h = CreateTimedGrain(DeletedJustNow);
        await h.Grain.BeginRecoverAsync();

        await h.Grain.BeginRecoverAsync();

        Assert.That(TimerOptions(h.Timers), Has.Count.EqualTo(1));
    }

    [Test]
    public async Task The_recover_tick_recovers_every_shard_and_clears_the_record()
    {
        var h = CreateTimedGrain(DeletedJustNow);
        await h.Grain.BeginRecoverAsync();

        await TickLatestTimerAsync(h.Timers);

        for (var i = 0; i < ShardCount; i++)
        {
            var shard = h.Factory.GetGrain<IShardRootGrain>($"{TreeId}/{i}");
            await shard.Received(1).UnmarkDeletedAsync();
            await shard.Received(1).ReseedNodeBindingsAsync(0);
        }
        var status = await h.Grain.GetDeletionStatusAsync();
        Assert.Multiple(() =>
        {
            Assert.That(h.State.State.IsDeleted, Is.False);
            Assert.That(h.State.State.RecoverInProgress, Is.False);
            Assert.That(status.IsDeleted, Is.False);
            Assert.That(status.RecoverInProgress, Is.False);
        });
    }

    [Test]
    public async Task A_faulted_recover_tick_keeps_the_recovery_and_the_next_tick_completes_it()
    {
        var h = CreateTimedGrain(DeletedJustNow);
        var shard = h.Factory.GetGrain<IShardRootGrain>($"{TreeId}/0");
        shard.ReseedNodeBindingsAsync(Arg.Any<int>())
            .Returns(Task.FromException<int>(new TimeoutException("deadline")), Task.FromResult(-1));
        await h.Grain.BeginRecoverAsync();

        await TickLatestTimerAsync(h.Timers);

        Assert.Multiple(() =>
        {
            Assert.That(h.State.State.RecoverInProgress, Is.True, "a faulted attempt must stay resumable");
            Assert.That(h.State.State.IsDeleted, Is.True);
        });

        await TickLatestTimerAsync(h.Timers);

        Assert.Multiple(() =>
        {
            Assert.That(h.State.State.RecoverInProgress, Is.False);
            Assert.That(h.State.State.IsDeleted, Is.False);
        });
    }

    [Test]
    public async Task The_keepalive_resumes_an_accepted_recovery_after_a_deactivation()
    {
        var h = CreateTimedGrain(s =>
        {
            DeletedJustNow(s);
            s.RecoverInProgress = true;
        });

        await h.Grain.ReceiveReminder(KeepaliveReminderName, new TickStatus());

        Assert.That(TimerOptions(h.Timers), Has.Count.EqualTo(1));
        await TickLatestTimerAsync(h.Timers);
        Assert.That(h.State.State.IsDeleted, Is.False);
    }

    [Test]
    public async Task A_purge_is_refused_while_a_recovery_is_in_progress()
    {
        var h = CreateTimedGrain(DeletedJustNow);
        await h.Grain.BeginRecoverAsync();

        Assert.ThrowsAsync<InvalidOperationException>(() => h.Grain.BeginPurgeAsync());
        Assert.ThrowsAsync<InvalidOperationException>(() => h.Grain.PurgeNowAsync());
        await AssertNoShardPurgedAsync(h.Factory);
    }
}
