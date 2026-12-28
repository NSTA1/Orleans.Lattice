using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Serialization.Invocation;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The bounds on how long a serial turn waits for root-driven leaf divisions
/// (issue #6942): a run yields between divisions, a shard root holds only a few
/// runs, and neither ever exposes a division whose link has not landed.
/// </summary>
/// <remarks>
/// Each test runs on an exclusive scheduler, which every await of the grain
/// resumes on, so its interleavings are those of an activation.
/// </remarks>
public sealed partial class ShardRootGrainSplitLinkTests
{
    private static readonly TimeSpan DivisionTestTimeout = TimeSpan.FromSeconds(10);

    /// <summary>A leaf whose requested divisions complete when the test says so.</summary>
    private sealed class DividingLeaf
    {
        private readonly Queue<TaskCompletionSource<SplitResult?>> _calls = new();

        public DividingLeaf(Harness h, GrainId id)
        {
            Id = id;
            h.AddLeaf(id);
            h.Leaf(id).CompleteRequestedDivisionAsync().Returns(_ =>
            {
                Calls++;
                var call = new TaskCompletionSource<SplitResult?>(TaskCreationOptions.RunContinuationsAsynchronously);
                _calls.Enqueue(call);
                return call.Task;
            });
        }

        public GrainId Id { get; }

        /// <summary>How many times the shard root has asked the leaf to divide.</summary>
        public int Calls { get; private set; }

        /// <summary>Answers the oldest unanswered request; <see langword="null"/> is "nothing to divide".</summary>
        public void Answer(string? promotedKey) => _calls.Dequeue().SetResult(promotedKey is null ? null : new SplitResult
        {
            PromotedKey = promotedKey,
            NewSiblingId = GrainId.Create("leaf", "sibling-" + promotedKey),
            ChildIsLeaf = true,
            Donor = Id,
        });
    }

    private static Task OnActivationSchedulerAsync(Func<Task> test) =>
        Task.Factory.StartNew(
            test,
            CancellationToken.None,
            TaskCreationOptions.DenyChildAttach,
            new ConcurrentExclusiveSchedulerPair().ExclusiveScheduler).Unwrap();

    /// <summary>Lets every continuation already able to run do so.</summary>
    private static async Task SettleAsync()
    {
        for (var i = 0; i < 50; i++)
        {
            await Task.Yield();
        }

        await Task.Delay(20);
    }

    private static async Task UntilAsync(Func<bool> condition, string because)
    {
        var deadline = DateTime.UtcNow + DivisionTestTimeout;
        while (!condition())
        {
            Assert.That(DateTime.UtcNow, Is.LessThan(deadline), $"timed out waiting for {because}");
            await Task.Delay(5);
        }
    }

    private static Task SerialTurn(ShardRootGrain grain, Func<Task> body) => ShardCall(grain, nameof(IShardRootGrain.CompleteSplitAsync), body);

    private static Task ShardCall(ShardRootGrain grain, string methodName, Func<Task> body)
    {
        var request = Substitute.For<IInvokable>();
        request.GetInterfaceType().Returns(typeof(IShardRootGrain));
        request.GetMethodName().Returns(methodName);
        request.GetMethod().Returns(typeof(IShardRootGrain).GetMethods().First(m => m.Name == methodName));
        var context = Substitute.For<IIncomingGrainCallContext>();
        context.Request.Returns(request);
        context.Invoke().Returns(_ => body());
        return ((IIncomingGrainCallFilter)grain).Invoke(context);
    }

    /// <summary>Requests a division as the leaf does from inside a batch write, which then finishes.</summary>
    private static async Task<bool> RequestFromBatchWriteAsync(ShardRootGrain grain, GrainId leafId)
    {
        var slot = grain.BeginBatchWrite();
        try
        {
            return await grain.RequestLeafDivisionAsync(leafId, requestedByWrite: true);
        }
        finally
        {
            grain.EndBatchWrite(slot);
        }
    }

    /// <summary>
    /// The yield bound, and the invariant that limits it: with a serial turn waiting,
    /// a run stops after the division it has in flight, but only once that division
    /// is linked. Red if the run keeps dividing (the turn waits for the second
    /// division) or if it parks before the link (the turn runs beside an unlinked one).
    /// </summary>
    [Test]
    public Task A_run_yields_to_a_waiting_serial_turn_between_divisions_and_never_before_the_link() => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness();
        var leaf = new DividingLeaf(h, LeftLeafId);
        var link = new TaskCompletionSource<SplitResult?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var linking = false;
        h.Node(RootId).AcceptSplitAsync("g", Arg.Any<GrainId>()).Returns(_ =>
        {
            linking = true;
            return link.Task;
        });

        Assert.That(await RequestFromBatchWriteAsync(h.Grain, LeftLeafId), Is.True);
        await UntilAsync(() => leaf.Calls == 1, "the run to ask the leaf to divide");

        var turnBody = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var turnStarted = false;
        var turn = SerialTurn(h.Grain, () =>
        {
            turnStarted = true;
            return turnBody.Task;
        });

        leaf.Answer("g");
        await UntilAsync(() => linking, "the division to be linked");
        await SettleAsync();
        Assert.Multiple(() =>
        {
            Assert.That(turnStarted, Is.False, "THE ASSERTION. No serial turn may run between a division and its link.");
            Assert.That(h.Grain.LeafDivisionsInFlight, Is.EqualTo(1));
        });

        link.SetResult(null);
        await UntilAsync(() => turnStarted, "the serial turn to run after one division");
        await SettleAsync();
        Assert.Multiple(() =>
        {
            Assert.That(leaf.Calls, Is.EqualTo(1), "THE ASSERTION. The run must not start another division while a turn waits.");
            Assert.That(h.Grain.LeafDivisionsInFlight, Is.Zero, "a parked run is not counted");
            Assert.That(h.Grain.LeafDivisionRuns, Is.EqualTo(1), "but it is still held");
        });

        turnBody.SetResult();
        await turn;
        await UntilAsync(() => leaf.Calls == 2, "the parked run to resume after the serial turn");
        Assert.That(h.Grain.LeafDivisionsInFlight, Is.EqualTo(1));

        leaf.Answer(null);
        await UntilAsync(() => h.Grain.LeafDivisionRuns == 0, "the run to finish");
        Assert.That(h.Grain.LeafDivisionsInFlight, Is.Zero);
    });

    /// <summary>
    /// Issue #6997: a merge of far more rows than a leaf holds divides its leaf once in the call, however
    /// many divisions the rows need. A drain that made them all in its calls took 25 times as long.
    /// </summary>
    [Test]
    public Task A_large_merge_divides_once_in_the_call_and_its_leaves_divide_on_afterwards() => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness();
        var donor = new DividingLeaf(h, LeftLeafId);
        var firstHalf = new DividingLeaf(h, GrainId.Create("leaf", "sibling-g"));
        var secondHalf = new DividingLeaf(h, GrainId.Create("leaf", "sibling-c"));
        h.Leaf(LeftLeafId).MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>())
            .Returns(new SplitResult { PromotedKey = "g", NewSiblingId = firstHalf.Id, ChildIsLeaf = true, Donor = LeftLeafId });
        var rows = Enumerable.Range(0, 1_024).ToDictionary(i => $"a{i:D4}", i => LwwValue<byte[]>.Create([1], new HybridLogicalClock { WallClockTicks = i + 1 }));

        await SerialTurn(h.Grain, async () =>
        {
            await h.Grain.MergeManyAsync(rows, isCrossShardMigration: true);
            await SettleAsync();
            Assert.That(donor.Calls + firstHalf.Calls, Is.Zero, "no further division in the call");
        });
        await h.Leaf(LeftLeafId).Received(1).MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>());

        await UntilAsync(() => donor.Calls == 1, "the old half to divide");
        donor.Answer("c");
        await UntilAsync(() => donor.Calls == 2, "the old half to be asked again");
        Assert.That(firstHalf.Calls, Is.Zero, "one leaf at a time");
        donor.Answer(null);
        await UntilAsync(() => firstHalf.Calls == 1, "the new half to divide");
        firstHalf.Answer(null);
        await UntilAsync(() => secondHalf.Calls == 1, "the half of the half to divide");
        secondHalf.Answer(null);
        await UntilAsync(() => h.Grain.LeavesOverLimit == 0, "every leaf to be within its limit");
        Assert.That(h.Grain.LeafDivisionRuns, Is.Zero);
    });

    /// <summary>With the option off, every division is made inside the call: one leaf's worth of rows at a time.</summary>
    [Test]
    public Task A_large_merge_arrives_in_leaf_sizes_when_leaves_divide_only_inside_a_call() => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness(new LatticeOptions { AsyncLeafSplitCompletion = false });
        var donor = new DividingLeaf(h, LeftLeafId);
        var sizes = new List<int>();
        h.Leaf(LeftLeafId).MergeManyAsync(Arg.Do<Dictionary<string, LwwValue<byte[]>>>(part => sizes.Add(part.Count)), Arg.Any<bool>())
            .Returns(Task.FromResult<SplitResult?>(null));
        var rows = Enumerable.Range(0, 1_024).ToDictionary(i => $"a{i:D4}", i => LwwValue<byte[]>.Create([1], new HybridLogicalClock { WallClockTicks = i + 1 }));

        await SerialTurn(h.Grain, () => h.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        await SettleAsync();

        Assert.That(sizes, Is.EqualTo(Enumerable.Repeat(LatticeConstants.DefaultMaxLeafKeys, 8)));
        Assert.That(donor.Calls, Is.Zero, "nothing is left for afterwards");
    });

    /// <summary>
    /// A leaf whose own run is still going when a large merge reaches it: the merge's divisions wait for
    /// that run, take no slot meanwhile, and then divide what the merge brought.
    /// </summary>
    [Test]
    public Task Divisions_after_a_merge_wait_for_the_leafs_own_run_and_take_no_slot_meanwhile() => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness();
        var leaf = new DividingLeaf(h, LeftLeafId);
        var half = new DividingLeaf(h, GrainId.Create("leaf", "sibling-g"));
        h.Leaf(LeftLeafId).MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>()).Returns(Task.FromResult<SplitResult?>(null));
        var others = Enumerable.Range(1, ShardRootGrain.MaxLeafDivisionRuns).Select(i => new DividingLeaf(h, GrainId.Create("leaf", $"busy-{i}"))).ToArray();
        var rows = Enumerable.Range(0, 1_024).ToDictionary(i => $"a{i:D4}", i => LwwValue<byte[]>.Create([1], new HybridLogicalClock { WallClockTicks = i + 1 }));

        Assert.That(await RequestFromBatchWriteAsync(h.Grain, LeftLeafId), Is.True);
        await UntilAsync(() => leaf.Calls == 1, "the leaf's own run");
        await h.Grain.MergeManyAsync(rows, isCrossShardMigration: true);
        await SettleAsync();
        foreach (var other in others[..^1])
            Assert.That(await RequestFromBatchWriteAsync(h.Grain, other.Id), Is.True);
        Assert.That(await RequestFromBatchWriteAsync(h.Grain, others[^1].Id), Is.False, "the runs leaves asked for stay within their cap");

        // Its own run ends without a division, and the run for the merge follows.
        leaf.Answer(null);
        await UntilAsync(() => leaf.Calls == 2, "the run for the merge");
        leaf.Answer("g");
        await UntilAsync(() => leaf.Calls == 3, "the leaf to be asked again");
        leaf.Answer(null);
        await UntilAsync(() => half.Calls == 1, "its new half to divide");
        half.Answer(null);
        await UntilAsync(() => h.Grain.LeavesOverLimit == 0, "both to be within the limit");
    });

    /// <summary>
    /// A leaf that is still over its limit asks after a second, and by then it may wait here for its turn. It does not divide
    /// beside the others, or many leaves would do so at once.
    /// </summary>
    [Test]
    public Task A_leaf_that_waits_its_turn_after_a_merge_gets_no_second_run_when_it_asks() => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness();
        var donor = new DividingLeaf(h, LeftLeafId);
        var half = new DividingLeaf(h, GrainId.Create("leaf", "sibling-g"));
        h.Leaf(LeftLeafId).MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>())
            .Returns(new SplitResult { PromotedKey = "g", NewSiblingId = half.Id, ChildIsLeaf = true, Donor = LeftLeafId });
        var rows = Enumerable.Range(0, 1_024).ToDictionary(i => $"a{i:D4}", i => LwwValue<byte[]>.Create([1], new HybridLogicalClock { WallClockTicks = i + 1 }));
        await SerialTurn(h.Grain, () => h.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        await UntilAsync(() => donor.Calls == 1, "the old half to divide");

        Assert.That(await h.Grain.RequestLeafDivisionAsync(half.Id, requestedByWrite: false), Is.True, "it is taken care of");
        await SettleAsync();
        Assert.That((half.Calls, h.Grain.LeafDivisionRuns), Is.EqualTo((0, 1)));

        donor.Answer(null);
        await UntilAsync(() => half.Calls == 1, "the new half to divide");
        half.Answer(null);
        await UntilAsync(() => h.Grain.LeavesOverLimit == 0, "both to be within the limit");
    });

    /// <summary>A leaf that opened over its limit asks by itself; its new half is over the limit too.</summary>
    [Test]
    public Task The_new_half_of_a_leaf_that_asked_for_its_division_divides_too() => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness();
        var leaf = new DividingLeaf(h, LeftLeafId);
        var half = new DividingLeaf(h, GrainId.Create("leaf", "sibling-g"));

        Assert.That(await h.Grain.RequestLeafDivisionAsync(LeftLeafId, requestedByWrite: false), Is.True);
        await UntilAsync(() => leaf.Calls == 1, "the leaf to divide");
        leaf.Answer("g");
        await UntilAsync(() => leaf.Calls == 2, "the leaf to be asked again");
        leaf.Answer(null);
        await UntilAsync(() => half.Calls == 1, "its new half to divide");
        half.Answer(null);
        await UntilAsync(() => h.Grain.LeavesOverLimit == 0 && h.Grain.LeafDivisionRuns == 0, "both to be done");
    });

    [Test]
    public Task A_merge_of_no_more_rows_than_a_leaf_holds_leaves_nothing_to_divide() => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness();
        var donor = new DividingLeaf(h, LeftLeafId);
        var rows = Enumerable.Range(0, 128).ToDictionary(i => $"a{i:D4}", i => LwwValue<byte[]>.Create([1], new HybridLogicalClock { WallClockTicks = i + 1 }));

        await SerialTurn(h.Grain, () => h.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        await SettleAsync();

        Assert.That(donor.Calls, Is.Zero);
        Assert.That(h.Grain.LeavesOverLimit, Is.Zero);
    });

    [Test]
    public Task A_serial_turn_runs_after_at_most_one_division_per_counted_run() => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness();
        var leaves = Enumerable.Range(0, ShardRootGrain.MaxLeafDivisionRuns)
            .Select(i => new DividingLeaf(h, GrainId.Create("leaf", $"busy-{i}")))
            .ToArray();
        foreach (var leaf in leaves)
        {
            Assert.That(await RequestFromBatchWriteAsync(h.Grain, leaf.Id), Is.True);
        }

        await UntilAsync(() => leaves.All(l => l.Calls == 1), "every run to ask its leaf to divide");
        var turnStarted = false;
        var turn = SerialTurn(h.Grain, () =>
        {
            turnStarted = true;
            return Task.CompletedTask;
        });

        // New requests for the same leaves must not extend the wait either.
        foreach (var leaf in leaves)
        {
            Assert.That(await RequestFromBatchWriteAsync(h.Grain, leaf.Id), Is.True);
        }

        for (var i = 0; i < leaves.Length; i++)
        {
            Assert.That(turnStarted, Is.False, "the turn waits for every division in flight");
            leaves[i].Answer($"c{i}");
            await SettleAsync();
        }

        await turn.WaitAsync(DivisionTestTimeout);
        Assert.That(turnStarted, Is.True);
        await UntilAsync(() => leaves.All(l => l.Calls == 2), "every parked run to resume");
    });

    [Test]
    public Task A_run_parked_behind_a_serial_turn_starts_after_it() => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness();
        var leaf = new DividingLeaf(h, LeftLeafId);
        var turnBody = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var turn = SerialTurn(h.Grain, () => turnBody.Task);

        // Only a request with no write behind it is taken during a serial turn.
        Assert.That(await h.Grain.RequestLeafDivisionAsync(LeftLeafId, requestedByWrite: false), Is.True);
        await SettleAsync();
        Assert.Multiple(() =>
        {
            Assert.That(leaf.Calls, Is.Zero, "no division starts during a serial turn");
            Assert.That(h.Grain.LeafDivisionRuns, Is.EqualTo(1));
        });

        turnBody.SetResult();
        await turn;
        await UntilAsync(() => leaf.Calls == 1, "the parked run to start");
    });

    /// <summary>
    /// Progress for the run: a serial turn that arrives after the run is counted but
    /// before it divides must wait for that one division. Red if the run looks for a
    /// waiting turn first, which back-to-back serial turns would turn into starvation.
    /// </summary>
    [Test]
    public Task A_just_counted_run_divides_once_while_a_serial_turn_waits() => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness();
        var leaf = new DividingLeaf(h, LeftLeafId);

        // A link left over from an earlier operation holds the run in its prepare step.
        var prepare = new TaskCompletionSource<SplitResult?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var preparing = false;
        h.State.State.PendingChildLinks.Add(new() { PromotedKey = "p", ChildId = SiblingId, ChildIsLeaf = true, Ancestors = [] });
        h.Node(RootId).AcceptSplitAsync("p", SiblingId).Returns(_ =>
        {
            preparing = true;
            return prepare.Task;
        });
        Assert.That(await RequestFromBatchWriteAsync(h.Grain, LeftLeafId), Is.True);
        await UntilAsync(() => preparing, "the counted run to prepare");

        var turnStarted = false;
        var turn = SerialTurn(h.Grain, () =>
        {
            turnStarted = true;
            return Task.CompletedTask;
        });
        prepare.SetResult(null);
        await UntilAsync(() => leaf.Calls == 1, "the run to divide once although a turn waits");
        await SettleAsync();
        Assert.That(turnStarted, Is.False);

        leaf.Answer("g");
        await turn.WaitAsync(DivisionTestTimeout);
        await UntilAsync(() => leaf.Calls == 2, "the run to resume after the turn");
    });

    /// <summary>
    /// A parked run is counted again as soon as the turn it waited for releases it.
    /// The runtime admits the next serial turn only after the ending one has run its
    /// release, so one scheduling step is all the run is owed; an await between the
    /// release and the re-count would let back-to-back turns overtake it for ever.
    /// </summary>
    [Test]
    public Task A_parked_run_is_counted_again_before_the_next_serial_turn_can_start() => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness();
        var leaf = new DividingLeaf(h, LeftLeafId);
        var firstBody = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = SerialTurn(h.Grain, () => firstBody.Task);
        Assert.That(await h.Grain.RequestLeafDivisionAsync(LeftLeafId, requestedByWrite: false), Is.True);
        Assert.That(h.Grain.LeafDivisionsInFlight, Is.Zero, "a request during a serial turn starts parked, never counted");

        firstBody.SetResult();
        await first;
        await Task.Yield();
        Assert.That(h.Grain.LeafDivisionsInFlight, Is.EqualTo(1), "THE ASSERTION. The run is counted in the step the release queued.");

        var secondStarted = false;
        var second = SerialTurn(h.Grain, () =>
        {
            secondStarted = true;
            return Task.CompletedTask;
        });
        await UntilAsync(() => leaf.Calls == 1, "the run to divide ahead of the next turn");
        await SettleAsync();
        Assert.That(secondStarted, Is.False);
        leaf.Answer("g");
        await second.WaitAsync(DivisionTestTimeout);
    });

    /// <summary>
    /// The ceiling: a run gives its slot up after a fixed number of divisions although
    /// its leaf still has more. It ends without the leaf reporting nothing to do, which
    /// is what retires a request, so the leaf re-requests the rest.
    /// </summary>
    [Test]
    public Task A_run_that_reaches_its_ceiling_ends_and_frees_its_slot() => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness();
        var leaf = new DividingLeaf(h, LeftLeafId);
        Assert.That(await RequestFromBatchWriteAsync(h.Grain, LeftLeafId), Is.True);
        for (var i = 1; i <= ShardRootGrain.MaxLeafDivisionsPerRun; i++)
        {
            await UntilAsync(() => leaf.Calls == i, $"division {i}");
            leaf.Answer($"c{i}");
        }

        await UntilAsync(() => h.Grain.LeafDivisionRuns == 0, "the run to end at its ceiling");
        Assert.That(leaf.Calls, Is.EqualTo(ShardRootGrain.MaxLeafDivisionsPerRun));
    });

    /// <summary>
    /// A leaf that cannot settle a division yet hands it out again however often it is linked.
    /// The run links it once and ends: the leaf asks again after its pause.
    /// </summary>
    [Test]
    public Task A_run_that_gets_back_the_division_it_has_linked_ends_at_once() => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness();
        var leaf = new DividingLeaf(h, LeftLeafId);
        Assert.That(await h.Grain.RequestLeafDivisionAsync(LeftLeafId, requestedByWrite: false), Is.True);
        await UntilAsync(() => leaf.Calls == 1, "the run to ask the leaf");
        leaf.Answer("c");
        await UntilAsync(() => leaf.Calls == 2, "the run to ask again");
        leaf.Answer("c");
        await UntilAsync(() => h.Grain.LeafDivisionRuns == 0, "the run to end");
        Assert.That(leaf.Calls, Is.EqualTo(2));
        await h.Leaf(LeftLeafId).Received(1).AcknowledgeSplitLinkRecordedAsync(Arg.Any<GrainId>());
    });

    /// <summary>
    /// The cap: it covers parked runs, applies to a leaf's own re-request as to a
    /// write's, and still absorbs a repeat request for a leaf it holds.
    /// </summary>
    [Test]
    public Task A_shard_root_at_its_cap_declines_a_division_until_a_run_finishes() => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness();
        var leaves = Enumerable.Range(0, ShardRootGrain.MaxLeafDivisionRuns)
            .Select(i => new DividingLeaf(h, GrainId.Create("leaf", $"busy-{i}")))
            .ToArray();
        var extra = new DividingLeaf(h, GrainId.Create("leaf", "extra"));
        var turnBody = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var turn = SerialTurn(h.Grain, () => turnBody.Task);
        foreach (var leaf in leaves)
        {
            Assert.That(await h.Grain.RequestLeafDivisionAsync(leaf.Id, requestedByWrite: false), Is.True);
        }

        Assert.That(await h.Grain.RequestLeafDivisionAsync(extra.Id, requestedByWrite: false), Is.False, "parked runs fill the cap");
        turnBody.SetResult();
        await turn;
        await UntilAsync(() => leaves.All(l => l.Calls == 1), "every parked run to start");

        Assert.That(await RequestFromBatchWriteAsync(h.Grain, extra.Id), Is.False, "THE ASSERTION. Counted runs fill the cap.");
        Assert.That(await RequestFromBatchWriteAsync(h.Grain, leaves[0].Id), Is.True, "a leaf already held is absorbed");
        Assert.That(h.Grain.LeafDivisionRuns, Is.EqualTo(ShardRootGrain.MaxLeafDivisionRuns));

        leaves[1].Answer(null);
        await UntilAsync(() => h.Grain.LeafDivisionRuns < ShardRootGrain.MaxLeafDivisionRuns, "a run to finish");
        Assert.That(await RequestFromBatchWriteAsync(h.Grain, extra.Id), Is.True);
        await UntilAsync(() => extra.Calls == 1, "the division to start once a run has finished");
    });

    [Test]
    public Task A_lone_batch_write_is_relieved_of_its_division_and_a_lone_point_write_is_not() => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness();
        _ = new DividingLeaf(h, LeftLeafId);
        var fromPointWrite = true;
        await ShardCall(h.Grain, nameof(IShardRootGrain.SetAsync), async () =>
            fromPointWrite = await h.Grain.RequestLeafDivisionAsync(LeftLeafId, requestedByWrite: true));

        Assert.That(fromPointWrite, Is.False, "a lone point writer divides inline");
        Assert.That(await RequestFromBatchWriteAsync(h.Grain, LeftLeafId), Is.True);
    });

    /// <summary>
    /// A batch write's division reaches its parent by the path a write's own
    /// division takes, and its donor is acknowledged once the link is recorded.
    /// </summary>
    [Test]
    public Task A_batch_writes_division_is_linked_and_its_donor_acknowledged() => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness();
        var leaf = new DividingLeaf(h, LeftLeafId);
        h.Leaf(LeftLeafId).SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>()).Returns(async _ =>
        {
            Assert.That(await h.Grain.RequestLeafDivisionAsync(LeftLeafId, requestedByWrite: true), Is.True);
            return (SplitResult?)null;
        });

        await h.Grain.SetManyAsync([new("a", [1])]).WaitAsync(DivisionTestTimeout);
        Assert.That(h.Grain.LeafDivisionRuns, Is.EqualTo(1), "the batch write returned with its division still pending");

        await UntilAsync(() => leaf.Calls == 1, "the shard root to ask the leaf to divide");
        leaf.Answer("g");
        await UntilAsync(() => leaf.Calls == 2, "the run to look again");
        leaf.Answer(null);
        await UntilAsync(() => h.Grain.LeafDivisionRuns == 0, "the run to finish");

        var sibling = GrainId.Create("leaf", "sibling-g");
        Received.InOrder(() =>
        {
            h.Node(RootId).AcceptSplitAsync("g", sibling);
            h.Leaf(LeftLeafId).AcknowledgeSplitLinkRecordedAsync(sibling);
        });
        Assert.That(h.State.State.PendingChildLinks, Is.Empty);
    });

    /// <summary>
    /// While its request is refused a write hands an unlinked division back, and the
    /// leaf's re-request can be taken before that write has linked it, so the write and
    /// the run deliver the same link at once. Uses a real parent: its duplicate
    /// detection is what makes the second delivery harmless.
    /// </summary>
    [Test]
    public Task A_division_linked_by_a_write_and_by_a_run_at_once_is_linked_once() => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness();
        var leaf = new DividingLeaf(h, LeftLeafId);
        var sibling = GrainId.Create("leaf", "sibling-g");
        h.AddLeaf(sibling);
        var parentContext = Substitute.For<IGrainContext>();
        parentContext.GrainId.Returns(RootId);
        var parentState = new FakePersistentState<InternalNodeState>();
        var parent = new BPlusInternalGrain(parentContext, parentState, h.Factory, TestOptionsResolver.Create(factory: h.Factory));
        h.Internals[RootId] = parent;
        await parent.InitializeAsync("m", LeftLeafId, RightLeafId, childrenAreLeaves: true);

        var accepting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var acceptEntered = false;
        h.Leaf(sibling).SetParentAndGetChildDigestSnapshotAsync(Arg.Any<GrainId>()).Returns(async _ =>
        {
            acceptEntered = true;
            await accepting.Task;
            return default(ChildDigestSnapshot);
        });
        h.Leaf(LeftLeafId).SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>()).Returns(
            Task.FromResult<SplitResult?>(LeafSplit("g", sibling) with { Donor = LeftLeafId }));

        Assert.That(await h.Grain.RequestLeafDivisionAsync(LeftLeafId, requestedByWrite: false), Is.True);
        await UntilAsync(() => leaf.Calls == 1, "the run to ask for the division");
        leaf.Answer("g");
        await UntilAsync(() => acceptEntered, "the run's link to reach the parent");
        var write = h.Grain.SetManyAsync([new("a", [1])]);
        await SettleAsync();
        Assert.That(write.IsCompleted, Is.False, "precondition: the write delivers the same link while the run's is in flight");

        accepting.SetResult();
        await write.WaitAsync(DivisionTestTimeout);
        await UntilAsync(() => leaf.Calls == 2, "the run to look again");
        leaf.Answer(null);
        await UntilAsync(() => h.Grain.LeafDivisionRuns == 0, "the run to finish");

        Assert.Multiple(() =>
        {
            Assert.That(parentState.State.Children.Select(c => (c.SeparatorKey, c.ChildId)), Is.EqualTo(new (string?, GrainId)[]
            {
                (null, LeftLeafId), ("g", sibling), ("m", RightLeafId),
            }), "THE ASSERTION. The parent routes to the sibling once.");
            Assert.That(h.State.State.PendingChildLinks, Is.Empty, "and no link is left owed");
        });
    });

    /// <summary>
    /// Bulk load and bulk switch drain earlier batch writes from inside a serial turn
    /// and then rely on no division acting on the old routing. A division those
    /// writes need is declined, so it runs inside a write the drain waits for, and a
    /// parked run stays parked until the turn is over. Red if a write's division is
    /// taken during a serial turn.
    /// </summary>
    [Test]
    public Task Draining_batch_writes_from_a_serial_turn_leaves_no_division_on_the_old_routing() => OnActivationSchedulerAsync(async () =>
    {
        var h = CreateOneLevelHarness();
        var written = new DividingLeaf(h, LeftLeafId);
        var parked = new DividingLeaf(h, RightLeafId);
        var slot = h.Grain.BeginBatchWrite();
        var drained = false;
        var turnBody = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var turn = SerialTurn(h.Grain, async () =>
        {
            await h.Grain.DrainBatchWritesAdmittedBeforeAsync();
            drained = true;
            await turnBody.Task;
        });

        Assert.That(await h.Grain.RequestLeafDivisionAsync(LeftLeafId, requestedByWrite: true), Is.False,
            "THE ASSERTION. The batch write must divide inline, where the drain waits for it.");
        Assert.That(await h.Grain.RequestLeafDivisionAsync(RightLeafId, requestedByWrite: false), Is.True);
        await SettleAsync();
        Assert.That(drained, Is.False, "the drain waits for the batch write, and so for its inline division");

        h.Grain.EndBatchWrite(slot);
        await UntilAsync(() => drained, "the batch write to drain");
        await SettleAsync();
        Assert.That(written.Calls + parked.Calls, Is.Zero, "no root-driven division runs before the turn ends");

        turnBody.SetResult();
        await turn;
        await UntilAsync(() => parked.Calls == 1, "the parked run to start on the new routing");
    });
}
