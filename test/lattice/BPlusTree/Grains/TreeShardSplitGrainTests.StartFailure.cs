using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A split whose start fails after its intent was saved must still be driven to
/// its end (issue #6969). It used to be saved before the keepalive and the phase
/// timer existed, so a fault in between left a split that nothing resumed: a
/// retry was accepted because the split was in progress, the shard could never be
/// split again, and every resize of the tree was refused.
/// </summary>
public partial class TreeShardSplitGrainTests
{
    /// <summary>
    /// The saved state and the substitutes one coordinator talks to, across as many
    /// activations as a test needs.
    /// </summary>
    private sealed class StartHarness
    {
        private readonly IGrainFactory _factory = Substitute.For<IGrainFactory>();
        private readonly LatticeOptions _options = new();
        private bool _hasReminder;

        public StartHarness()
        {
            Registry = Substitute.For<ILatticeRegistry>();
            _factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(Registry);
            Registry.ResolveAsync(TreeId).Returns(TreeId);
            Registry.GetEntryAsync(Arg.Any<string>()).Returns(_ => Task.FromResult<TreeRegistryEntry?>(
                new TreeRegistryEntry { MaxLeafKeys = 128, MaxInternalChildren = 128, ShardCount = 2, ShardMap = Map }));
            Registry.AllocateNextShardIndexAsync(TreeId, Arg.Any<int>()).Returns(ci => Task.FromResult((int)ci[1] + 1));
            Registry.ReassignSlotsAsync(TreeId, Arg.Any<int[]>(), Arg.Any<int>(), Arg.Any<ShardMap>(), Arg.Any<string>())
                .Returns(ci => Task.FromResult<ShardMap?>((ShardMap)ci[3]));

            Source = ShardSubstituteCombinedCalls.CreateComposed();
            Source.GetLeftmostLeafIdAsync().Returns(Task.FromResult<GrainId?>(null));
            var target = Substitute.For<IShardRootGrain>();
            _factory.GetGrain<IShardRootGrain>(Arg.Any<string>())
                .Returns(ci => ((string)ci[0]).EndsWith("/0", StringComparison.Ordinal) ? Source : target);
            _factory.StubResizeIdle();

            Reminders = Substitute.For<IReminderRegistry>();
            Reminders.RegisterOrUpdateReminder(Arg.Any<GrainId>(), SplitKeepaliveReminder, Arg.Any<TimeSpan>(), Arg.Any<TimeSpan>())
                .Returns(_ =>
                {
                    _hasReminder = true;
                    return Task.FromResult(Substitute.For<IGrainReminder>());
                });
            Reminders.GetReminder(Arg.Any<GrainId>(), SplitKeepaliveReminder)
                .Returns(_ => Task.FromResult<IGrainReminder?>(_hasReminder ? Substitute.For<IGrainReminder>() : null)!);
            Reminders.UnregisterReminder(Arg.Any<GrainId>(), Arg.Any<IGrainReminder>())
                .Returns(_ =>
                {
                    _hasReminder = false;
                    return Task.CompletedTask;
                });
        }

        public FakePersistentState<TreeShardSplitState> State { get; } = new();

        public ShardMap Map { get; set; } = ShardMap.CreateDefault(16, 2);

        public ILatticeRegistry Registry { get; }

        public IShardRootGrain Source { get; }

        public IReminderRegistry Reminders { get; }

        public bool HasReminder => _hasReminder;

        public Activation Activate()
        {
            var context = Substitute.For<IGrainContext>();
            context.GrainId.Returns(GrainId.Create("split", $"{TreeId}/0"));
            var timers = Substitute.For<ITimerRegistry>();
            var timer = Substitute.For<IGrainTimer>();
            timers.RegisterGrainTimer(
                    Arg.Any<IGrainContext>(),
                    Arg.Any<Func<Func<CancellationToken, Task>, CancellationToken, Task>>(),
                    Arg.Any<Func<CancellationToken, Task>>(),
                    Arg.Any<GrainTimerCreationOptions>())
                .Returns(timer);
            context.ActivationServices.Returns(new ServiceCollection().AddSingleton(timers).BuildServiceProvider());

            var monitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
            monitor.Get(Arg.Any<string>()).Returns(_options);
            var grain = new TreeShardSplitGrain(
                context, _factory, Reminders, monitor, TestOptionsResolver.ForFactory(_factory, _options),
                NullLogger<TreeShardSplitGrain>.Instance, State);
            return new Activation(grain, context, timers, timer);
        }
    }

    private sealed record Activation(
        TreeShardSplitGrain Grain, IGrainContext Context, ITimerRegistry Timers, IGrainTimer Timer)
    {
        private IEnumerable<NSubstitute.Core.ICall> Armed =>
            Timers.ReceivedCalls().Where(c => c.GetMethodInfo().Name == nameof(ITimerRegistry.RegisterGrainTimer));

        public int TimersArmed => Armed.Count();

        /// <summary>Runs the armed timer's own callback until the split ends, and nothing else.</summary>
        public async Task TickUntilIdleAsync()
        {
            var tick = (Func<CancellationToken, Task>)Armed.Single().GetArguments()[2]!;
            for (var i = 0; i < 10 && !await Grain.IsIdleAsync(); i++)
                await tick(CancellationToken.None);
        }
    }

    /// <summary>What v10.6.0 leaves when the sweep of its start fails: a saved intent and an open source record.</summary>
    private static void SeedSplitStuckByAnEarlierVersion(StartHarness h)
    {
        h.State.State = new TreeShardSplitState
        {
            InProgress = true,
            Phase = ShardSplitPhase.BeginShadowWrite,
            OperationId = "stuck",
            SourceShardIndex = 0,
            TargetShardIndex = 2,
            MovedSlots = [8, 10, 12, 14],
            OriginalShardMap = ShardMap.CreateDefault(16, 2),
            PhysicalTreeId = TreeId,
        };
        h.Source.GetMigrationTargetShardIndexAsync().Returns(Task.FromResult<int?>(2));
    }

    [Test]
    public async Task A_split_whose_sweep_fails_once_finishes_without_a_second_call()
    {
        var h = new StartHarness();
        var split = h.Activate();
        h.Source.GetLeftmostLeafIdAsync().Returns(
            _ => throw new LatticeSaturatedException("the leaf is still replaying"),
            _ => Task.FromResult<GrainId?>(null));

        Assert.ThrowsAsync<LatticeSaturatedException>(() => split.Grain.SplitAsync(0));

        Assert.That(h.State.State.InProgress, Is.True, "The split was saved, so it has started.");
        await split.TickUntilIdleAsync();
        Assert.Multiple(() =>
        {
            Assert.That(h.State.State.Complete, Is.True);
            Assert.That(h.HasReminder, Is.False, "A finished split retires its keepalive.");
        });
        await h.Registry.Received(1).ReassignSlotsAsync(
            TreeId, Arg.Any<int[]>(), 2, Arg.Any<ShardMap>(), Arg.Any<string>());
    }

    [Test]
    public async Task A_split_whose_silo_stops_right_after_the_save_is_resumed_by_its_keepalive()
    {
        var h = new StartHarness();
        var keepaliveAtFirstSave = false;
        h.State.OnWriteState = _ =>
        {
            keepaliveAtFirstSave = h.HasReminder;
            h.State.OnWriteState = null;
        };
        h.Source.BeginSplitAsync(Arg.Any<int>(), Arg.Any<int[]>(), Arg.Any<int>()).Returns(
            _ => throw new SiloUnavailableException("the silo stopped"),
            _ => Task.CompletedTask);
        Assert.ThrowsAsync<SiloUnavailableException>(() => h.Activate().Grain.SplitAsync(0));
        Assert.That(keepaliveAtFirstSave, Is.True, "A stop at any point after the save must find the keepalive registered.");

        var next = h.Activate();
        await next.Grain.ReceiveReminder(SplitKeepaliveReminder, new TickStatus());
        await next.TickUntilIdleAsync();

        Assert.That(h.State.State.Complete, Is.True);
    }

    [Test]
    public async Task A_split_left_stuck_by_an_earlier_version_is_finished_by_a_retry(
        [Values] bool viaSplit)
    {
        var h = new StartHarness();
        SeedSplitStuckByAnEarlierVersion(h);
        var split = h.Activate();

        await (viaSplit ? split.Grain.SplitAsync(0) : split.Grain.EnsureDrivenAsync());

        Assert.That(h.HasReminder, Is.True);
        await split.TickUntilIdleAsync();
        Assert.That(h.State.State.Complete, Is.True);
        await h.Registry.DidNotReceiveWithAnyArgs().AllocateNextShardIndexAsync(default!, default);
    }

    [Test]
    public async Task A_split_that_is_driven_never_gets_a_second_driver()
    {
        var h = new StartHarness();
        var split = h.Activate();
        await split.Grain.SplitAsync(0);

        await split.Grain.SplitAsync(0);
        await split.Grain.EnsureDrivenAsync();
        await split.Grain.ReceiveReminder(SplitKeepaliveReminder, new TickStatus());

        Assert.That(split.TimersArmed, Is.EqualTo(1));
    }

    [Test]
    public async Task EnsureDriven_does_nothing_when_no_split_is_in_progress()
    {
        var h = new StartHarness();
        var split = h.Activate();

        await split.Grain.EnsureDrivenAsync();

        Assert.Multiple(() =>
        {
            Assert.That(split.TimersArmed, Is.Zero);
            Assert.That(h.HasReminder, Is.False);
        });
    }

    [Test]
    public async Task A_refused_start_removes_the_keepalive_and_the_timer_and_can_be_started_again()
    {
        var h = new StartHarness();
        var split = h.Activate();
        h.Source.BeginSplitAsync(Arg.Any<int>(), Arg.Any<int[]>(), Arg.Any<int>()).Returns(
            _ => throw new InvalidOperationException("a migration is already in progress"),
            _ => Task.CompletedTask);

        Assert.ThrowsAsync<InvalidOperationException>(() => split.Grain.SplitAsync(0));

        Assert.Multiple(() =>
        {
            Assert.That(h.State.State.InProgress, Is.False);
            Assert.That(h.HasReminder, Is.False);
        });
        split.Timer.Received(1).Dispose();

        await split.Grain.SplitAsync(0);
        Assert.Multiple(() =>
        {
            Assert.That(split.TimersArmed, Is.EqualTo(2), "The second start arms its own timer.");
            Assert.That(h.HasReminder, Is.True);
        });
    }

    [Test]
    public void A_failed_save_leaves_neither_keepalive_nor_timer()
    {
        var h = new StartHarness();
        var split = h.Activate();
        h.State.ThrowOnWrite = new IOException("storage unavailable");

        Assert.ThrowsAsync<IOException>(() => split.Grain.SplitAsync(0));

        Assert.That(h.HasReminder, Is.False);
        split.Timer.Received(1).Dispose();
    }

    [Test]
    public void A_refused_start_whose_undo_cannot_be_saved_keeps_the_keepalive_and_reactivates()
    {
        var h = new StartHarness();
        var split = h.Activate();
        h.Source.BeginSplitAsync(Arg.Any<int>(), Arg.Any<int[]>(), Arg.Any<int>())
            .Returns(_ =>
            {
                h.State.ThrowOnWrite = new IOException("storage unavailable");
                throw new InvalidOperationException("a migration is already in progress");
            });

        Assert.ThrowsAsync<IOException>(() => split.Grain.SplitAsync(0));

        Assert.That(h.HasReminder, Is.True, "The saved intent stands, so something must still resume it.");
        split.Context.ReceivedWithAnyArgs(1).Deactivate(default);
    }

    [Test]
    public async Task A_saturated_source_does_not_undo_a_split_whose_record_may_be_open()
    {
        // The source writes its record and then opens the hand-off marker, so a
        // saturation can arrive with the record in place. Undoing only the
        // coordinator would leave that record with no owner.
        var h = new StartHarness();
        var split = h.Activate();
        h.Source.BeginSplitAsync(Arg.Any<int>(), Arg.Any<int[]>(), Arg.Any<int>()).Returns(
            _ => throw new LatticeSaturatedException("the source is saturated"),
            _ => Task.CompletedTask);

        Assert.ThrowsAsync<LatticeSaturatedException>(() => split.Grain.SplitAsync(0));
        Assert.That(h.State.State.InProgress, Is.True);

        await split.TickUntilIdleAsync();
        Assert.That(h.State.State.Complete, Is.True);
    }

    [Test]
    public async Task A_resumed_split_whose_slots_another_migration_took_is_abandoned()
    {
        var h = new StartHarness();
        SeedSplitStuckByAnEarlierVersion(h);
        var slots = (int[])ShardMap.CreateDefault(16, 2).Slots.Clone();
        slots[8] = 1;
        h.Map = new ShardMap { Slots = slots, Version = 1 };

        await h.Activate().Grain.RunSplitPassAsync();

        await h.Source.Received(1).AbortSplitAsync();
        await h.Registry.DidNotReceiveWithAnyArgs().ReassignSlotsAsync(default!, default!, default, default!, default!);
        Assert.Multiple(() =>
        {
            Assert.That(h.State.State.InProgress, Is.False);
            Assert.That(h.State.State.Complete, Is.False);
        });
    }

    [Test]
    public async Task A_resumed_split_never_aborts_the_record_of_the_migration_that_refused_it()
    {
        var h = new StartHarness();
        SeedSplitStuckByAnEarlierVersion(h);
        h.Source.GetMigrationTargetShardIndexAsync().Returns(Task.FromResult<int?>(1));
        h.Source.BeginSplitAsync(Arg.Any<int>(), Arg.Any<int[]>(), Arg.Any<int>())
            .ThrowsAsync(new InvalidOperationException("already has a migration in progress to shard 1"));

        await h.Activate().Grain.RunSplitPassAsync();

        await h.Source.DidNotReceive().AbortSplitAsync();
        Assert.That(h.State.State.InProgress, Is.False);
    }

    [Test]
    public void A_resumed_split_refused_while_its_own_record_is_open_is_kept()
    {
        // A soft-deleted tree refuses every operation. Dropping the split would
        // leave its record on the source for good once the tree is recovered.
        var h = new StartHarness();
        SeedSplitStuckByAnEarlierVersion(h);
        h.Source.BeginSplitAsync(Arg.Any<int>(), Arg.Any<int[]>(), Arg.Any<int>())
            .ThrowsAsync(new InvalidOperationException("the tree is deleted"));

        Assert.ThrowsAsync<InvalidOperationException>(() => h.Activate().Grain.RunSplitPassAsync());

        Assert.That(h.State.State.InProgress, Is.True);
    }
}
