using Microsoft.Extensions.Logging;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// #7011: a replay is given up for the time it has stood still, not for its age. While the leaf's
/// list of deferred records is full, a replay that is cut keeps next to nothing, so a leaf that
/// needed longer than the age allowed was cut again and again and stayed closed.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const int SlowReplayRecords = 80;

    [Test]
    public async Task Slow_replay_with_a_full_list_opens_the_leaf_in_one_attempt([Values] bool rangeReads)
    {
        // Two partitions of twenty slices, a tenth of a second each: four seconds.
        var budget = TimeSpan.FromMilliseconds(rangeReads ? 1000 : 500);
        var work = new SlowWork(TimeSpan.FromMilliseconds(100));
        var opening = new SlowOpening(await SlowLeafAsync(budget, _ => work.DoAsync(), clock: work.Clock), work, budget, rangeReads);

        await opening.RunAsync();

        Assert.Multiple(() =>
        {
            Assert.That(opening.Attempts, Is.EqualTo(1));
            Assert.That(opening.Took, Is.GreaterThanOrEqualTo(TimeSpan.FromSeconds(4)), "precondition: it took longer than its age would have allowed");
            Assert.That(opening.Refusals[0], Is.EqualTo(budget), "the first caller is refused at its own deadline");
            Assert.That(opening.Refusals.Skip(1), Is.Not.Empty.And.All.EqualTo(TimeSpan.Zero), "and the later ones at once");
        });
    }

    [Test]
    public async Task Replay_that_stops_moving_half_way_is_still_given_up([Values] bool rangeReads)
    {
        var budget = TimeSpan.FromMilliseconds(500);
        var work = new SlowWork(TimeSpan.FromMilliseconds(100));
        using var log = new ColdReplayLoopCapturingLoggerFactory();
        var leaf = await SlowLeafAsync(budget, loggerFactory: log, clock: work.Clock, beforeRead: read =>
            read < 6 ? work.DoAsync() : read == 6 ? work.StopAsync() : Task.CompletedTask);
        var opening = new SlowOpening(leaf, work, budget, rangeReads);
        var original = leaf.ReplayBarrierForTest;

        while (ReferenceEquals(leaf.ReplayBarrierForTest, original))
            await opening.StepAsync();

        var allowed = budget * (rangeReads ? 1 : BPlusLeafGrain.ReplayBarrierAbandonMultiple);
        Assert.That(work.HasStoodStillFor, Is.EqualTo(allowed), "given up by the first caller to come once it has stood still for that long");
        Assert.That(log.At(LogLevel.Information).Where(l => l.Contains("gave up its catch-up")), Has.One.Matches(
            $@"rule: {(rangeReads ? "second range read" : "four wait budgets")}\). It had stood still for {allowed} and was {allowed + budget} old. "
            + @"The leaf's checkpoints were -?\d+,-?\d+, and this activation had applied \d+ records."));
        work.GoOn();
        await opening.RunAsync();
    }

    [Test]
    public async Task Replay_that_reads_only_records_it_holds_back_is_not_given_up()
    {
        // Three seconds for the first partition, and nothing of it is applied until both are read.
        var budget = TimeSpan.FromMilliseconds(500);
        var work = new SlowWork(TimeSpan.FromMilliseconds(150));
        var leaf = await SlowLeafAsync(budget, _ => work.DoAsync(), clock: work.Clock, record: o =>
            BuildDeleteRange($"x{o:D3}", $"y{o:D3}", hlcPhysical: 500, treeId: BarrierTreeId));

        await OpensInOneAttemptAsync(new(leaf, work, budget, rangeReads: false));
    }

    [Test]
    public async Task Replay_that_waits_for_the_outcome_of_many_batches_is_not_given_up()
    {
        // The log is read at once; what takes long is the registry, one batch after another.
        var budget = TimeSpan.FromMilliseconds(500);
        var work = new SlowWork(TimeSpan.FromMilliseconds(100));
        var registry = Substitute.For<ITxRegistryGrain>();
        registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(async _ =>
        {
            await work.DoAsync();
            return TxStatus.InFlight;
        });
        var leaf = await SlowLeafAsync(budget, _ => Task.CompletedTask, registry, offset =>
            BuildPreparedSet(Guid.NewGuid(), $"k{offset:D3}", [1], treeId: BarrierTreeId), clock: work.Clock);

        await OpensInOneAttemptAsync(new(leaf, work, budget, rangeReads: false));
    }

    [Test]
    public async Task Replay_that_applies_its_deferred_records_slowly_is_not_given_up()
    {
        // The log is read at once. Most range deletes found no room in the list, so in the last
        // phase the checkpoint is stored after each of them.
        var budget = TimeSpan.FromMilliseconds(500);
        var work = new SlowWork(TimeSpan.FromMilliseconds(100));
        var leaf = await SlowLeafAsync(budget, _ => Task.CompletedTask, slowWrite: work.DoAsync, clock: work.Clock);

        await OpensInOneAttemptAsync(new(leaf, work, budget, rangeReads: false));
    }

    private static async Task OpensInOneAttemptAsync(SlowOpening opening)
    {
        await opening.RunAsync();

        Assert.Multiple(() =>
        {
            Assert.That(opening.Attempts, Is.EqualTo(1));
            Assert.That(opening.Took, Is.GreaterThan(opening.Budget * BPlusLeafGrain.ReplayBarrierAbandonMultiple), "precondition: it took longer than the age rule allowed");
        });
    }

    /// <summary>What a replay waits for, one piece after the other. Each takes its time on a clock that only the test moves.</summary>
    private sealed class SlowWork(TimeSpan takes)
    {
        private TaskCompletionSource? _piece;
        private long? _stoppedAt;

        internal ManualTimeProvider Clock { get; } = new();

        /// <summary>Whether time can go on: the replay waits, for a piece or for good.</summary>
        internal bool IsAwaited => Volatile.Read(ref _piece) is not null || _stoppedAt is not null;

        internal TimeSpan HasStoodStillFor => Clock.GetElapsedTime(_stoppedAt!.Value);

        internal Task DoAsync()
        {
            var piece = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Volatile.Write(ref _piece, piece);
            return piece.Task;
        }

        /// <summary>A piece that never ends.</summary>
        internal Task StopAsync()
        {
            _stoppedAt = Clock.GetTimestamp();
            return new TaskCompletionSource().Task;
        }

        /// <summary>The replay no longer waits for the piece that never ends.</summary>
        internal void GoOn() => _stoppedAt = null;

        /// <summary>The time of one piece passes, and the one that is awaited ends.</summary>
        internal void Pass()
        {
            Clock.Advance(takes);
            Interlocked.Exchange(ref _piece, null)?.SetResult();
        }
    }

    /// <summary>Callers that ask a leaf again and again while it opens: whenever a piece of work ends, unless one still waits.</summary>
    private sealed class SlowOpening(BPlusLeafGrain leaf, SlowWork work, TimeSpan budget, bool rangeReads)
    {
        private readonly HashSet<Task> _attempts = new(ReferenceEqualityComparer.Instance);
        private readonly long _began = work.Clock.GetTimestamp();
        private Task<bool>? _call;
        private long _calledAt;

        internal TimeSpan Budget => budget;
        internal int Attempts => _attempts.Count;
        internal TimeSpan Took => work.Clock.GetElapsedTime(_began);

        /// <summary>How long each refused caller had waited.</summary>
        internal List<TimeSpan> Refusals { get; } = [];

        internal async Task RunAsync()
        {
            while (!await StepAsync())
                Assert.That(Took, Is.LessThan(TimeSpan.FromMinutes(1)), $"the leaf does not open, {Attempts} attempts so far (on the test's clock)");
        }

        /// <summary>One piece of the replay's work. Returns whether a caller was answered.</summary>
        internal async Task<bool> StepAsync()
        {
            Note();
            if (_call is null)
            {
                _calledAt = work.Clock.GetTimestamp();
                _call = IsAnsweredAsync();
            }

            await TestPoll.UntilAsync(() => _call.IsCompleted || work.Clock.ArmedTimers > 0 || HasOpened(), "the caller to wait or to be refused");
            Note();
            if (_call.IsCompleted && await EndCallAsync())
                return true;
            if (leaf.ReplayBarrierForTest is null)
                return false; // That caller gave the replay up.

            await TestPoll.UntilAsync(() => work.IsAwaited || HasOpened(), "the replay to wait for its next piece of work");
            work.Pass();
            if (_call is null || work.Clock.GetElapsedTime(_calledAt) < budget)
                return false;
            await TestPoll.UntilAsync(() => _call.IsCompleted, "the caller's deadline to end its wait");
            return await EndCallAsync();
        }

        private bool HasOpened() => leaf.ReplayBarrierForTest is not { IsCompleted: false };

        private async Task<bool> EndCallAsync()
        {
            var answered = await _call!;
            _call = null;
            if (!answered)
                Refusals.Add(work.Clock.GetElapsedTime(_calledAt));
            return answered;
        }

        private async Task<bool> IsAnsweredAsync()
        {
            try
            {
                await (rangeReads ? leaf.CountAsync("a", "z") : (Task)leaf.GetAsync("any"));
                return true;
            }
            catch (LatticeSaturatedException)
            {
                return false;
            }
        }

        private void Note()
        {
            if (leaf.ReplayBarrierForTest is { } attempt)
                _attempts.Add(attempt);
        }
    }

    /// <summary>
    /// #7014: with a full list an opening that ends keeps next to nothing, so a log read that storage
    /// did not answer in time is made again within the same opening.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task A_log_read_given_up_at_its_deadline_is_made_again_in_the_same_opening()
    {
        BPlusLeafGrain.DriveSliceReadDeadlineForTest = TestSliceReadDeadline;
        try
        {
            var (gate, baseline) = await WarmReplayGateAsync();
            var (reads, stuck) = (0, new TaskCompletionSource());
            var leaf = await SlowLeafAsync(TimeSpan.FromSeconds(5), read =>
            {
                reads = read;
                return read is 6 or 30 or 31 ? stuck.Task : Task.CompletedTask;
            });

            var attempts = await CallUntilOpenAsync(leaf);

            Assert.Multiple(() =>
            {
                Assert.That(attempts, Is.EqualTo(1));
                Assert.That(reads, Is.EqualTo((2 * SlowReplayRecords / 4) + 3), "every slice was read once, and three of them were asked for again");
                Assert.That(gate.CurrentCount, Is.EqualTo(baseline), "every permit is back");
            });
        }
        finally
        {
            BPlusLeafGrain.DriveSliceReadDeadlineForTest = null;
        }
    }

    [Test]
    [NonParallelizable]
    public async Task An_opening_that_waits_for_its_permit_again_ends_when_its_caller_gives_it_up()
    {
        // Between the two reads the permit goes to whoever waits for it, here for good. An opening
        // that could not be cancelled there would hold up the next one for as long (#7004).
        var budget = TimeSpan.FromMilliseconds(500);
        var held = 0;
        SemaphoreSlim? gate = null;
        Task? other = null;
        BPlusLeafGrain.DriveSliceReadDeadlineForTest = TestSliceReadDeadline;
        try
        {
            (gate, var baseline) = await WarmReplayGateAsync();
            var stuck = new TaskCompletionSource();
            var leaf = await SlowLeafAsync(budget, read =>
            {
                if (read != 6)
                    return Task.CompletedTask;
                held = DrainEveryReplayPermit(gate);
                other = gate.WaitAsync();
                return stuck.Task;
            });
            var opening = leaf.ReplayBarrierForTest!;

            await TestPoll.UntilAsync(
                async () =>
                {
                    await CallAsync(leaf);
                    return !ReferenceEquals(leaf.ReplayBarrierForTest, opening);
                },
                "another opening to begin",
                timeout: TimeSpan.FromMinutes(1),
                cadence: AfterARefusal);

            Assert.That(async () => await opening.WaitAsync(TimeSpan.FromSeconds(10)), Throws.InstanceOf<OperationCanceledException>());
            Assert.That(other!.IsCompleted, Is.True, "precondition: another replay got the permit");
            gate.Release(held + 1);
            (held, other) = (0, null);

            await CallUntilOpenAsync(leaf);
            Assert.That(gate.CurrentCount, Is.EqualTo(baseline), "the opening that ended without its permit returned none");
        }
        finally
        {
            BPlusLeafGrain.DriveSliceReadDeadlineForTest = null;
            if (gate is not null && held + (other is null ? 0 : 1) is > 0 and var owed)
                gate.Release(owed);
        }
    }

    [TestCase(2.6, 1)]
    [TestCase(6, 2)]
    [NonParallelizable]
    public async Task Replay_has_its_full_time_once_admitted_but_not_while_it_is_queued(double budgetsInTheQueue, int expectedAttempts)
    {
        // The first slice takes two budgets, more than the late admission leaves of the four. A
        // slow machine has more than a budget to spare in both cases.
        var budget = TimeSpan.FromMilliseconds(500);
        var (gate, _) = await WarmReplayGateAsync();
        var held = DrainEveryReplayPermit(gate);
        try
        {
            var leaf = await SlowLeafAsync(budget, read => read == 1 ? Task.Delay(budget * 2) : Task.CompletedTask);
            var opening = CallUntilOpenAsync(leaf);
            await Task.Delay(budget * budgetsInTheQueue);
            Assert.That(leaf.ReplayParkedForPermitForTest, Is.True, "precondition: a replay is queued");
            gate.Release(held);
            held = 0;

            Assert.That(await opening, Is.EqualTo(expectedAttempts));
        }
        finally
        {
            if (held > 0)
                gate.Release(held);
        }
    }

    /// <summary>A leaf with two partitions to read, half of their records range deletes, and room for ten of them.</summary>
    private static async Task<BPlusLeafGrain> SlowLeafAsync(
        TimeSpan budget, Func<int, Task> beforeRead, ITxRegistryGrain? registry = null, Func<int, LatticeMutation>? record = null, Func<Task>? slowWrite = null,
        ILoggerFactory? loggerFactory = null, TimeProvider? clock = null)
    {
        var reads = 0;
        record ??= o => o % 2 == 0
            ? BuildCommittedSet($"k{o:D3}", [1], hlcPhysical: 100, treeId: BarrierTreeId)
            : BuildDeleteRange($"x{o:D3}", $"y{o:D3}", hlcPhysical: 500, treeId: BarrierTreeId);
        CommitLogSliceEntry[] log = [.. Enumerable.Range(1, registry is null ? SlowReplayRecords : SlowReplayRecords / 2)
            .Select(o => new CommitLogSliceEntry(o, record(o)))];
        var coordinator = Substitute.For<ILeafReplayCoordinatorGrain>();
        coordinator.GetHeadOffsetAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult(log.Length + 1L));
        coordinator.GetTailOffsetAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult(0L));
        coordinator.ReadSliceAsync(Arg.Any<long>(), Arg.Any<long>(), Arg.Any<int>(), Arg.Any<CancellationToken>()).Returns(async call =>
        {
            var (from, to) = (call.ArgAt<long>(0), call.ArgAt<long>(1));
            await beforeRead(++reads).WaitAsync(call.ArgAt<CancellationToken>(3));
            return (IReadOnlyList<CommitLogSliceEntry>)[.. log.Where(e => e.Offset > from && e.Offset <= to).Take(4)];
        });
        var state = new FakePersistentState<LeafNodeState>();
        state.State.TreeId = BarrierTreeId;
        if (slowWrite is not null)
            state.BeforeWrite = slowWrite;
        var (grain, _) = BuildResumableLeaf(
            state, coordinator, new InMemorySnapshotStore().Stub, reclassifyEveryN: 1, maxDurableUnresolvedReplayWork: 10, registry: registry, loggerFactory: loggerFactory,
            configureOptions: o =>
            {
                o.WalPartitions = 2;
                o.LeafReplayBarrierWaitBudget = budget;
            });
        if (clock is not null)
            grain.ReplayBarrierClock = clock;
        await ((IGrainBase)grain).OnActivateAsync(CancellationToken.None);
        return grain;
    }

    /// <summary>A refused read comes back after a pause, as its retry layers do.</summary>
    private static readonly TimeSpan AfterARefusal = TimeSpan.FromMilliseconds(50);

    private static async Task<bool> CallAsync(BPlusLeafGrain leaf)
    {
        try
        {
            await leaf.GetAsync("any");
            return true;
        }
        catch (LatticeSaturatedException)
        {
            return false;
        }
    }

    /// <summary>How many times the leaf began to open until it was open.</summary>
    private static async Task<int> CallUntilOpenAsync(BPlusLeafGrain leaf)
    {
        var attempts = new HashSet<Task>(ReferenceEqualityComparer.Instance);
        await TestPoll.UntilAsync(
            async () =>
            {
                Note();
                var opened = await CallAsync(leaf);

                // An attempt that a call starts can also open the leaf within that call.
                Note();
                return opened;
            },
            "the leaf to open",
            timeout: TimeSpan.FromMinutes(2),
            cadence: AfterARefusal);
        return attempts.Count;

        void Note()
        {
            if (leaf.ReplayBarrierForTest is { } attempt)
                attempts.Add(attempt);
        }
    }
}
