using System.Diagnostics;
using Microsoft.Extensions.Logging;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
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
        var leaf = await SlowLeafAsync(budget, _ => Task.Delay(100));

        var (attempts, refusals) = await CallUntilOpenAsync(leaf, rangeReads);

        Assert.Multiple(() =>
        {
            Assert.That(attempts, Is.EqualTo(1));
            Assert.That(refusals, Is.Not.Empty, "precondition: the replay outlived a caller's budget");
            Assert.That(refusals, Is.All.LessThan(budget + TimeSpan.FromSeconds(2)), "callers are refused at their own deadline as before");
        });
    }

    [Test]
    public async Task Replay_that_stops_moving_half_way_is_still_given_up([Values] bool rangeReads)
    {
        var budget = TimeSpan.FromMilliseconds(500);
        var stoppedAt = 0L;
        var stuck = new TaskCompletionSource();
        using var log = new ColdReplayLoopCapturingLoggerFactory();
        var leaf = await SlowLeafAsync(budget, loggerFactory: log, beforeRead: read =>
        {
            if (read != 6)
                return read < 6 ? Task.Delay(100) : Task.CompletedTask;
            stoppedAt = Stopwatch.GetTimestamp();
            return stuck.Task;
        });
        var original = leaf.ReplayBarrierForTest;

        while (ReferenceEquals(leaf.ReplayBarrierForTest, original))
            await CallAsync(leaf, rangeReads);

        var allowed = budget * (rangeReads ? 1 : BPlusLeafGrain.ReplayBarrierAbandonMultiple);
        Assert.That(
            Stopwatch.GetElapsedTime(stoppedAt),
            Is.InRange(allowed - TimeSpan.FromMilliseconds(50), allowed + (budget * 2)),
            "given up once it has stood still for that long, by the next caller to notice");
        Assert.That(log.At(LogLevel.Information).Where(l => l.Contains("gave up its catch-up")), Has.One.Matches(
            $@"rule: {(rangeReads ? "second range read" : "four wait budgets")}\). It had stood still for 00:00:0\d\S* and was 00:00:0\d\S* old. "
            + @"The leaf's checkpoints were -?\d+,-?\d+, and this activation had applied \d+ records."));
        await CallUntilOpenAsync(leaf, rangeReads);
    }

    [Test]
    public async Task Replay_that_reads_only_records_it_holds_back_is_not_given_up()
    {
        // Three seconds for the first partition, and nothing of it is applied until both are read.
        var budget = TimeSpan.FromMilliseconds(500);
        var leaf = await SlowLeafAsync(budget, _ => Task.Delay(150), record: o =>
            BuildDeleteRange($"x{o:D3}", $"y{o:D3}", hlcPhysical: 500, treeId: BarrierTreeId));

        var (attempts, _) = await CallUntilOpenAsync(leaf, rangeReads: false);

        Assert.That(attempts, Is.EqualTo(1));
    }

    [Test]
    public async Task Replay_that_waits_for_the_outcome_of_many_batches_is_not_given_up()
    {
        // The log is read at once; what takes long is the registry, one batch after another.
        var budget = TimeSpan.FromMilliseconds(500);
        var registry = Substitute.For<ITxRegistryGrain>();
        registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(async _ =>
        {
            await Task.Delay(100);
            return TxStatus.InFlight;
        });
        var leaf = await SlowLeafAsync(budget, _ => Task.CompletedTask, registry, offset =>
            BuildPreparedSet(Guid.NewGuid(), $"k{offset:D3}", [1], treeId: BarrierTreeId));

        var (attempts, refusals) = await CallUntilOpenAsync(leaf, rangeReads: false);

        Assert.Multiple(() =>
        {
            Assert.That(attempts, Is.EqualTo(1));
            Assert.That(refusals, Has.Count.GreaterThanOrEqualTo(BPlusLeafGrain.ReplayBarrierAbandonMultiple), "precondition: it took longer than the age rule allowed");
        });
    }

    [Test]
    public async Task Replay_that_applies_its_deferred_records_slowly_is_not_given_up()
    {
        // The log is read at once. Most range deletes found no room in the list, so in the last
        // phase the checkpoint is stored after each of them.
        var budget = TimeSpan.FromMilliseconds(500);
        var leaf = await SlowLeafAsync(budget, _ => Task.CompletedTask, slowWrites: true);

        var (attempts, refusals) = await CallUntilOpenAsync(leaf, rangeReads: false);

        Assert.Multiple(() =>
        {
            Assert.That(attempts, Is.EqualTo(1));
            Assert.That(refusals, Has.Count.GreaterThanOrEqualTo(BPlusLeafGrain.ReplayBarrierAbandonMultiple), "precondition: it took longer than the age rule allowed");
        });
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

            var (attempts, _) = await CallUntilOpenAsync(leaf, rangeReads: false);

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

            while (ReferenceEquals(leaf.ReplayBarrierForTest, opening))
                await CallAsync(leaf, rangeReads: false);

            Assert.That(async () => await opening.WaitAsync(TimeSpan.FromSeconds(10)), Throws.InstanceOf<OperationCanceledException>());
            Assert.That(other!.IsCompleted, Is.True, "precondition: another replay got the permit");
            gate.Release(held + 1);
            (held, other) = (0, null);

            await CallUntilOpenAsync(leaf, rangeReads: false);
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
            var opening = CallUntilOpenAsync(leaf, rangeReads: false);
            await Task.Delay(budget * budgetsInTheQueue);
            Assert.That(leaf.ReplayParkedForPermitForTest, Is.True, "precondition: a replay is queued");
            gate.Release(held);
            held = 0;

            Assert.That((await opening).Attempts, Is.EqualTo(expectedAttempts));
        }
        finally
        {
            if (held > 0)
                gate.Release(held);
        }
    }

    /// <summary>A leaf with two partitions to read, half of their records range deletes, and room for ten of them.</summary>
    private static async Task<BPlusLeafGrain> SlowLeafAsync(
        TimeSpan budget, Func<int, Task> beforeRead, ITxRegistryGrain? registry = null, Func<int, LatticeMutation>? record = null, bool slowWrites = false,
        ILoggerFactory? loggerFactory = null)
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
        if (slowWrites)
            state.BeforeWrite = () => Task.Delay(100);
        var (grain, _) = BuildResumableLeaf(
            state, coordinator, new InMemorySnapshotStore().Stub, reclassifyEveryN: 1, maxDurableUnresolvedReplayWork: 10, registry: registry, loggerFactory: loggerFactory,
            configureOptions: o =>
            {
                o.WalPartitions = 2;
                o.LeafReplayBarrierWaitBudget = budget;
            });
        await ((IGrainBase)grain).OnActivateAsync(CancellationToken.None);
        return grain;
    }

    private static async Task<bool> CallAsync(BPlusLeafGrain leaf, bool rangeReads)
    {
        try
        {
            await (rangeReads ? leaf.CountAsync("a", "z") : (Task)leaf.GetAsync("any"));
            return true;
        }
        catch (LatticeSaturatedException)
        {
            // A refused range read comes back after a pause, as its retry layers do.
            if (rangeReads)
                await Task.Delay(50);
            return false;
        }
    }

    private static async Task<(int Attempts, List<TimeSpan> Refusals)> CallUntilOpenAsync(BPlusLeafGrain leaf, bool rangeReads)
    {
        var attempts = new HashSet<Task>(ReferenceEqualityComparer.Instance);
        var refusals = new List<TimeSpan>();
        var started = Stopwatch.StartNew();
        while (started.Elapsed < TimeSpan.FromSeconds(60))
        {
            Note();
            var call = Stopwatch.StartNew();
            var opened = await CallAsync(leaf, rangeReads);

            // An attempt that a call starts can also open the leaf within that call.
            Note();
            if (opened)
                return (attempts.Count, refusals);
            refusals.Add(call.Elapsed);
        }

        throw new TimeoutException($"The leaf did not open in {attempts.Count} attempts.");

        void Note()
        {
            if (leaf.ReplayBarrierForTest is { } attempt)
                attempts.Add(attempt);
        }
    }
}
