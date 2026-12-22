using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The fold's side of issue #6969: a fold whose start fails after its intent was
/// saved must still be driven to its end, and one an earlier version left with no
/// driver must be restarted by a retry.
/// </summary>
public partial class TreeShardConsolidationGrainTests
{
    private static IEnumerable<NSubstitute.Core.ICall> ArmedTimers(Harness h) =>
        h.Timers.ReceivedCalls().Where(c => c.GetMethodInfo().Name == nameof(ITimerRegistry.RegisterGrainTimer));

    private static async Task TickUntilIdleAsync(Harness h)
    {
        var tick = (Func<CancellationToken, Task>)ArmedTimers(h).Single().GetArguments()[2]!;
        for (var i = 0; i < 16 && !await h.Grain.IsIdleAsync(); i++)
            await tick(CancellationToken.None);
    }

    private static Task ReceivedKeepalive(Harness h, int times) =>
        h.Reminders.Received(times).RegisterOrUpdateReminder(
            Arg.Any<GrainId>(), Arg.Any<string>(), Arg.Any<TimeSpan>(), Arg.Any<TimeSpan>());

    [Test]
    public async Task A_fold_whose_donor_does_not_answer_after_the_save_finishes_without_a_second_call(
        [Values] bool saturated)
    {
        var h = CreateGrain(leafEntries: DonorChain());
        Exception fault = saturated ? new LatticeSaturatedException("saturated") : new TimeoutException("no answer");
        h.Donor.BeginSplitAsync(Arg.Any<int>(), Arg.Any<int[]>(), Arg.Any<int>()).Returns(
            _ => throw fault,
            _ => Task.CompletedTask);

        Assert.That(async () => await h.Grain.StartAsync(0), Throws.Exception.SameAs(fault));

        Assert.That(h.State.State.InProgress, Is.True);
        await ReceivedKeepalive(h, 1);
        await TickUntilIdleAsync(h);
        AssertFoldLanded(h);
    }

    [Test]
    public async Task A_fold_left_undriven_by_an_earlier_version_is_restarted_once([Values] bool viaStart)
    {
        var h = CreateGrain(
            existingState: InFlightState(ShardConsolidationPhase.BeginShadowWrite), leafEntries: DonorChain());

        await (viaStart ? h.Grain.StartAsync(0) : h.Grain.EnsureDrivenAsync());
        await h.Grain.EnsureDrivenAsync();

        Assert.That(ArmedTimers(h).Count(), Is.EqualTo(1));
        await ReceivedKeepalive(h, 1);
        await TickUntilIdleAsync(h);
        AssertFoldLanded(h);
    }

    [Test]
    public async Task A_refused_fold_removes_its_keepalive()
    {
        var h = CreateGrain(leafEntries: DonorChain());
        h.Reminders.GetReminder(Arg.Any<GrainId>(), Arg.Any<string>())
            .Returns(Task.FromResult<IGrainReminder?>(Substitute.For<IGrainReminder>()));
        h.Donor.BeginSplitAsync(Arg.Any<int>(), Arg.Any<int[]>(), Arg.Any<int>())
            .ThrowsAsync(new InvalidOperationException("a migration is already in progress"));

        Assert.ThrowsAsync<InvalidOperationException>(() => h.Grain.StartAsync(0));

        Assert.That(h.State.State.InProgress, Is.False);
        await h.Reminders.Received(1).UnregisterReminder(Arg.Any<GrainId>(), Arg.Any<IGrainReminder>());
    }

    [Test]
    public async Task A_resumed_fold_whose_pair_changed_is_abandoned([Values] bool donorLostASlot)
    {
        var h = CreateGrain(
            existingState: InFlightState(ShardConsolidationPhase.BeginShadowWrite), leafEntries: DonorChain());
        // Either a donor slot went elsewhere, or the survivor was itself folded away.
        var slots = (int[])h.PersistedMap!.Slots.Clone();
        for (var i = 0; i < slots.Length; i++)
            if (slots[i] == (donorLostASlot ? 1 : 0))
            {
                slots[i] = 2;
                if (donorLostASlot) break;
            }
        h.PersistedMap = new ShardMap { Slots = slots, Version = 7 };

        await h.Grain.RunConsolidationPassAsync();

        await h.Donor.Received(1).AbortSplitAsync();
        await h.Donor.DidNotReceive().EnterRejectPhaseAsync();
        Assert.Multiple(() =>
        {
            Assert.That(h.State.State.InProgress, Is.False);
            Assert.That(h.State.State.Complete, Is.False);
            Assert.That(h.PersistedMap!.Version, Is.EqualTo(7), "An abandoned fold must not touch the routing map.");
        });
    }

    [Test]
    public async Task A_resumed_fold_never_aborts_the_record_of_the_migration_that_refused_it()
    {
        var h = CreateGrain(
            existingState: InFlightState(ShardConsolidationPhase.BeginShadowWrite), leafEntries: DonorChain());
        h.Donor.GetMigrationTargetShardIndexAsync().Returns(Task.FromResult<int?>(9));
        h.Donor.BeginSplitAsync(Arg.Any<int>(), Arg.Any<int[]>(), Arg.Any<int>())
            .ThrowsAsync(new InvalidOperationException("already has a migration in progress to shard 9"));

        await h.Grain.RunConsolidationPassAsync();

        await h.Donor.DidNotReceive().AbortSplitAsync();
        Assert.That(h.State.State.InProgress, Is.False);
    }
}
