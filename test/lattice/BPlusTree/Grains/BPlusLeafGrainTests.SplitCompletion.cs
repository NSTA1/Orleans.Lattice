using System.Collections.Concurrent;
using System.Reflection;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Asynchronous leaf-split completion, leaf side (issue #5847). A write that
/// leaves its leaf over capacity offers the division to its shard root
/// (<see cref="IShardRootGrain.RequestLeafDivisionAsync"/>). When the shard root
/// takes it the write is acknowledged and the shard root
/// drives the division through
/// <see cref="IBPlusLeafGrain.CompleteRequestedDivisionAsync"/>; when it declines,
/// the write divides inline. A watchdog the leaf arms with a taken request
/// re-requests a division that has not completed.
/// </summary>
/// <remarks>
/// Every fixture enters through a public seam - <c>SetAsync</c>,
/// <c>SetManyAsync</c>, <c>CompleteRequestedDivisionAsync</c> or
/// <see cref="IGrainBase.OnActivateAsync"/> - and runs the watchdog through the
/// callback the leaf handed to the real <see cref="ITimerRegistry"/>. Reflection is
/// used only to arrange: to hold the split gate.
/// </remarks>
public partial class BPlusLeafGrainTests
{
    private const string SplitCompletionTreeId = "split-completion-tree";

    private static readonly GrainId SplitCompletionLeafId = GrainId.Create("leaf", "split-completion-leaf");

    private sealed record SplitCompletionTimer(
        Func<CancellationToken, Task> Turn,
        GrainTimerCreationOptions Options,
        IGrainTimer Timer);

    private sealed class SplitCompletionRig
    {
        public required BPlusLeafGrain Grain { get; init; }

        public required FakePersistentState<LeafNodeState> State { get; init; }

        public required IShardRootGrain ShardRoot { get; init; }

        /// <summary>Every division request the leaf made of its shard root.</summary>
        public List<GrainId> Requests { get; } = [];

        /// <summary>Whether each request in <see cref="Requests"/> was made by a write.</summary>
        public List<bool> RequestsByWrite { get; } = [];

        /// <summary>
        /// Whether the shard root takes a request a write makes - it does under
        /// concurrent load - or declines it so the write divides inline.
        /// </summary>
        public bool TakesWriteRequests { get; set; } = true;

        /// <summary>
        /// Whether the shard root takes a request with no write behind it - it does
        /// unless it holds as many divisions as it will.
        /// </summary>
        public bool TakesWatchdogRequests { get; set; } = true;

        /// <summary>
        /// Every timer the leaf has registered. A replay may leave the test's thread, as it never
        /// leaves the activation's in a silo, so two can be registered at once.
        /// </summary>
        public required ConcurrentBag<SplitCompletionTimer> Timers { get; init; }

        /// <summary>For each call that handed rows to a new leaf: whether it says that the leaf is to divide on.</summary>
        public List<bool> TransfersToldToDivideOn { get; } = [];

        /// <summary>For each birth of a new leaf the same.</summary>
        public List<bool> ToldAtBirth { get; } = [];

        /// <summary>A fault for the next transfer of rows to the new leaf, if any.</summary>
        public Exception? TransferFault { get; set; }

        /// <summary>A fault for the leaf's next batch append, if any.</summary>
        public Exception? AppendFault { get; set; }

        /// <summary>A fault for the next <c>RequestLeafDivisionAsync</c> call, if any.</summary>
        public Exception? RequestFault { get; set; }

        /// <summary>
        /// The division watchdog the leaf holds armed, read from the grain so a
        /// timer some other concern registers is never mistaken for it.
        /// </summary>
        public SplitCompletionTimer LiveWatchdog()
        {
            var field = typeof(BPlusLeafGrain).GetField("_divisionWatchdog", BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.That(field, Is.Not.Null, "_divisionWatchdog was renamed; update this fixture.");
            var armed = field!.GetValue(Grain);
            Assert.That(armed, Is.Not.Null, "no division watchdog is armed on the leaf");
            return Timers.Single(t => ReferenceEquals(t.Timer, armed));
        }
    }

    private static SplitCompletionRig CreateSplitCompletionRig(
        int maxLeafKeys = 3,
        bool asyncCompletion = true,
        bool asyncBatchCompletion = true,
        bool activatable = false,
        long maxLeafBytes = LatticeOptions.DefaultMaxLeafBytes,
        bool logsWrites = false)
    {
        SplitCompletionRig? made = null;
        static Task<T> FaultOr<T>(Exception? fault, T result) => fault is null ? Task.FromResult(result) : Task.FromException<T>(fault);
        var state = new FakePersistentState<LeafNodeState>();
        state.State.TreeId = SplitCompletionTreeId;
        state.State.ShardIndex = 0;

        var sibling = Substitute.For<IBPlusLeafGrain, IGrainBase>();
        var siblingContext = Substitute.For<IGrainContext>();
        siblingContext.GrainId.Returns(GrainId.Create("leaf", Guid.NewGuid().ToString("N")));
        ((IGrainBase)sibling).GrainContext.Returns(siblingContext);
        sibling.MergeEntriesAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>())
            .Returns(_ =>
            {
                made?.TransfersToldToDivideOn.Add(SplitTransferScope.TakeNotes().DividesOn);
                var fault = made?.TransferFault;
                if (fault is not null) made!.TransferFault = null;
                return FaultOr<SplitResult?>(fault, null);
            });

        sibling.When(s => s.InitializeSiblingAsync(Arg.Any<SiblingInitialization>()))
            .Do(call => made?.ToldAtBirth.Add(call.Arg<SiblingInitialization>().DividesOnAfterMerge));

        var shardRoot = Substitute.For<IShardRootGrain>();
        var grainFactory = Substitute.For<IGrainFactory>();
        grainFactory.GetGrain<IShardRootGrain>(Arg.Any<string>()).Returns(shardRoot);
        grainFactory.GetGrain<IBPlusLeafGrain>(Arg.Any<GrainId>()).Returns(sibling);
        grainFactory.GetGrain<IBPlusLeafGrain>(Arg.Any<Guid>()).Returns(sibling);

        var timers = new ConcurrentBag<SplitCompletionTimer>();
        var registry = Substitute.For<ITimerRegistry>();
        registry.RegisterGrainTimer(
                Arg.Any<IGrainContext>(),
                Arg.Any<Func<Func<CancellationToken, Task>, CancellationToken, Task>>(),
                Arg.Any<Func<CancellationToken, Task>>(),
                Arg.Any<GrainTimerCreationOptions>())
            .Returns(ci =>
            {
                var timer = Substitute.For<IGrainTimer>();
                timers.Add(new SplitCompletionTimer(
                    ci.ArgAt<Func<CancellationToken, Task>>(2),
                    ci.ArgAt<GrainTimerCreationOptions>(3),
                    timer));
                return timer;
            });

        var services = new ServiceCollection();
        services.AddSingleton(registry);
        if (logsWrites)
        {
            var writer = Substitute.For<ICommitLogWriter>();
            writer.AppendManyAsync(Arg.Any<IReadOnlyList<WalRecord>>(), Arg.Any<CancellationToken>()).Returns(ci =>
            {
                var fault = made?.AppendFault;
                if (fault is not null) made!.AppendFault = null;
                return FaultOr<IReadOnlyList<long>>(fault, new long[ci.ArgAt<IReadOnlyList<WalRecord>>(0).Count]);
            });
            services.AddSingleton(writer);
        }

        if (activatable)
        {
            // The replay dependencies an activation resolves, stubbed as the
            // capture-seam fixtures stub them: an empty log and a tail-replay
            // classification, so activation takes no capture of its own.
            var snapshotStorage = Substitute.For<ILeafSnapshotStorageGrain>();
            snapshotStorage.LoadAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult<LeafSnapshotBlob?>(null));
            var coordinator = Substitute.For<ILeafReplayCoordinatorGrain>();
            coordinator.GetHeadOffsetAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult(0L));
            coordinator.GetTailOffsetAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult(0L));
            coordinator.ReadSliceAsync(Arg.Any<long>(), Arg.Any<long>(), Arg.Any<int>(), Arg.Any<CancellationToken>())
                .Returns(Task.FromResult<IReadOnlyList<CommitLogSliceEntry>>([]));
            grainFactory.GetGrain<ILeafSnapshotStorageGrain>(Arg.Any<Guid>()).Returns(snapshotStorage);
            grainFactory.GetGrain<ILeafReplayCoordinatorGrain>(Arg.Any<string>()).Returns(coordinator);

            var detector = Substitute.For<ILatticeFallOffLogDetector>();
            detector.ClassifyAsync(
                    Arg.Any<string>(), Arg.Any<int>(), Arg.Any<long>(), Arg.Any<TimeSpan>(),
                    Arg.Any<ResolvedLatticeOptions>(), Arg.Any<CancellationToken>())
                .Returns(Task.FromResult(FallOffLogDecision.TailReplay));
            services.AddSingleton(Substitute.For<ICommitLogReader>());
            services.AddSingleton(Substitute.For<ILeafCursorReporter>());
            services.AddSingleton(detector);
            state.State.ProjectionCheckpointOffset = -1L;
        }

        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(SplitCompletionLeafId);
        context.ActivationServices.Returns(services.BuildServiceProvider());

        var resolver = TestOptionsResolver.Create(
            baseOptions: new LatticeOptions { AsyncLeafSplitCompletion = asyncCompletion, AsyncBatchLeafSplitCompletion = asyncBatchCompletion, WalPartitions = 1, MaxLeafBytes = maxLeafBytes },
            maxLeafKeys: maxLeafKeys,
            shardCount: 1,
            factory: grainFactory);
        var grain = new BPlusLeafGrain(
            context, state, grainFactory, resolver,
            TestMutationObservers.NoObservers(),
            TestOriginClusterIdResolver.Default());

        var rig = made = new SplitCompletionRig { Grain = grain, State = state, ShardRoot = shardRoot, Timers = timers };

        shardRoot.RequestLeafDivisionAsync(Arg.Any<GrainId>(), Arg.Any<bool>())
            .Returns(ci =>
            {
                rig.Requests.Add(ci.ArgAt<GrainId>(0));
                var byWrite = ci.ArgAt<bool>(1);
                rig.RequestsByWrite.Add(byWrite);
                var fault = rig.RequestFault;
                rig.RequestFault = null;
                return fault is null
                    ? Task.FromResult(byWrite ? rig.TakesWriteRequests : rig.TakesWatchdogRequests)
                    : Task.FromException<bool>(fault);
            });

        return rig;
    }

    private static string SplitCompletionKey(int i) => $"k{i:D3}";

    private static byte[] SplitCompletionValue(int i) => Encoding.UTF8.GetBytes($"v{i}");

    private static async Task WriteSplitCompletionKeysAsync(SplitCompletionRig rig, int from, int to)
    {
        for (var i = from; i < to; i++)
        {
            await rig.Grain.SetAsync(SplitCompletionKey(i), SplitCompletionValue(i));
        }
    }

    private static SemaphoreSlim LeafSplitGate(BPlusLeafGrain grain)
    {
        var field = typeof(BPlusLeafGrain).GetField("_splitGate", BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.That(field, Is.Not.Null, "_splitGate was renamed; update this fixture.");
        return (SemaphoreSlim)field!.GetValue(grain)!;
    }

    /// <summary>
    /// THE acceptance test for issue #5847, and red on the inline implementation:
    /// the write that tipped the leaf over capacity ran the whole division - head
    /// capture, drain, intent, sibling marker, transfer and close - and returned
    /// its <see cref="SplitResult"/> for the root to link inside the client's call.
    /// </summary>
    [Test]
    public async Task SetAsync_over_capacity_registers_the_division_with_the_shard_root_and_does_not_divide()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);
        await WriteSplitCompletionKeysAsync(rig, 0, 3);

        var result = await rig.Grain.SetAsync(SplitCompletionKey(3), SplitCompletionValue(3));

        var watchdog = rig.LiveWatchdog();
        Assert.Multiple(() =>
        {
            Assert.That(result, Is.Null,
                "THE ASSERTION. The triggering write must not carry the division on its latency.");
            Assert.That(rig.Requests, Is.EqualTo(new[] { SplitCompletionLeafId }),
                "the division is registered with the shard root before the write returns");
            Assert.That(rig.RequestsByWrite, Is.EqualTo(new[] { true }),
                "and offered as a write's, which the shard root takes only under concurrent load");
            Assert.That(rig.Grain.EntriesForTest, Has.Count.EqualTo(4),
                "the leaf is over capacity but holds every acknowledged row until it divides");
            Assert.That(rig.State.State.SplitInFlight, Is.False);
            Assert.That(rig.State.State.UnlinkedSplitSiblingId, Is.Null);
            Assert.That(rig.Grain.DivisionRequestedForTest, Is.True);
            Assert.That(watchdog.Options.Interleave, Is.True, "the watchdog must not convoy writes");
            Assert.That(watchdog.Options.DueTime, Is.EqualTo(BPlusLeafGrain.DivisionWatchdogInitialDelay));
            Assert.That(watchdog.Options.Period, Is.EqualTo(Timeout.InfiniteTimeSpan));
        });
    }

    [Test]
    public async Task CompleteRequestedDivisionAsync_divides_the_leaf_and_returns_the_division_for_the_shard_root_to_link()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);
        await WriteSplitCompletionKeysAsync(rig, 0, 4);
        var watchdog = rig.LiveWatchdog();

        var division = await rig.Grain.CompleteRequestedDivisionAsync();

        Assert.That(division, Is.Not.Null);
        Assert.Multiple(() =>
        {
            Assert.That(division!.Donor, Is.EqualTo(SplitCompletionLeafId),
                "the shard root acknowledges the donor once the link is recorded");
            Assert.That(division.ChildIsLeaf, Is.True);
            Assert.That(rig.Grain.EntriesForTest.Keys,
                Has.All.Matches<string>(k => string.CompareOrdinal(k, division.PromotedKey) < 0),
                "the donor keeps only the keys below the separator");
            Assert.That(rig.State.State.UnlinkedSplitSiblingId, Is.EqualTo(division.NewSiblingId),
                "the link obligation stays durable until the shard root acknowledges it");
        });

        // The shard root links it and acknowledges the donor; its next pass finds
        // nothing to do, which retires the request and the watchdog.
        await rig.Grain.AcknowledgeSplitLinkRecordedAsync(division!.NewSiblingId);
        Assert.That(await rig.Grain.CompleteRequestedDivisionAsync(), Is.Null);
        Assert.Multiple(() =>
        {
            Assert.That(rig.State.State.UnlinkedSplitSiblingId, Is.Null);
            Assert.That(rig.Grain.DivisionRequestedForTest, Is.False);
        });
        watchdog.Timer.Received(1).Dispose();
    }

    /// <summary>
    /// While the shard root drives the division, a write to the donor leaves a
    /// completed but unlinked division to the root's next pass rather than handing
    /// it back on its own latency. Red if <c>RecoverSplitForWriteAsync</c> re-surfaced
    /// it: the write would return the division for the shard root to link.
    /// </summary>
    [Test]
    public async Task SetAsync_leaves_an_unlinked_division_the_shard_root_is_driving_to_the_shard_root()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);
        await WriteSplitCompletionKeysAsync(rig, 0, 4);
        var division = await rig.Grain.CompleteRequestedDivisionAsync();
        Assert.That(division, Is.Not.Null, "precondition: the shard root's pass divided the leaf");
        Assert.That(rig.State.State.UnlinkedSplitSiblingId, Is.EqualTo(division!.NewSiblingId),
            "precondition: the division is complete and not yet linked");

        var result = await rig.Grain.SetAsync(SplitCompletionKey(0), SplitCompletionValue(100));

        Assert.Multiple(() =>
        {
            Assert.That(result, Is.Null, "the write must not carry the link of a division the shard root is driving");
            Assert.That(rig.Grain.DivisionRequestedForTest, Is.True, "the shard root's drive still owns the link");
            Assert.That(rig.State.State.UnlinkedSplitSiblingId, Is.EqualTo(division.NewSiblingId));
        });
    }

    [Test]
    public async Task SetAsync_while_a_division_is_requested_does_not_request_it_again()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);
        await WriteSplitCompletionKeysAsync(rig, 0, 4);

        await WriteSplitCompletionKeysAsync(rig, 4, 5);

        Assert.Multiple(() =>
        {
            Assert.That(rig.Requests, Has.Count.EqualTo(1), "single-flight: one request is outstanding per leaf");
            Assert.That(rig.Timers, Has.Count.EqualTo(1), "and one watchdog");
        });
    }

    [Test]
    public async Task CompleteRequestedDivisionAsync_that_declines_keeps_the_request_and_the_watchdog_re_requests_it()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);
        await WriteSplitCompletionKeysAsync(rig, 0, 4);
        var watchdog = rig.LiveWatchdog();
        var gate = LeafSplitGate(rig.Grain);
        Assert.That(gate.Wait(0), Is.True, "gate should start free");
        SplitResult? declined;
        try
        {
            // Another turn holds the split gate, so the division declines to start.
            declined = await rig.Grain.CompleteRequestedDivisionAsync();
        }
        finally
        {
            gate.Release();
        }

        Assert.Multiple(() =>
        {
            Assert.That(declined, Is.Null);
            Assert.That(rig.Grain.DivisionRequestedForTest, Is.True,
                "a declined division keeps its request; 'the next write retries' is not a driver here");
        });

        await watchdog.Turn(CancellationToken.None);

        var rearmed = rig.LiveWatchdog();
        Assert.Multiple(() =>
        {
            Assert.That(rig.Requests, Has.Count.EqualTo(2), "the watchdog re-requests the division with no write");
            Assert.That(rig.RequestsByWrite[1], Is.False,
                "as a request with no write behind it, which the shard root always takes");
            Assert.That(rearmed, Is.Not.SameAs(watchdog));
            Assert.That(rearmed.Options.DueTime, Is.GreaterThan(BPlusLeafGrain.DivisionWatchdogInitialDelay),
                "the watchdog backs off");
            Assert.That(rearmed.Options.Interleave, Is.True);
        });

        Assert.That(await rig.Grain.CompleteRequestedDivisionAsync(), Is.Not.Null,
            "the re-requested division completes once the gate is free");
    }

    /// <summary>
    /// A lone writer: the shard root has no other write in flight and declines the
    /// division, so the write divides inline exactly as before and nothing is left
    /// outstanding. Red if the leaf treated a declined request as taken.
    /// </summary>
    [Test]
    public async Task SetAsync_divides_inline_when_the_shard_root_declines_the_division()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);
        rig.TakesWriteRequests = false;
        await WriteSplitCompletionKeysAsync(rig, 0, 3);

        var result = await rig.Grain.SetAsync(SplitCompletionKey(3), SplitCompletionValue(3));

        Assert.Multiple(() =>
        {
            Assert.That(result, Is.Not.Null, "the write carries the division the shard root declined");
            Assert.That(rig.Requests, Is.EqualTo(new[] { SplitCompletionLeafId }));
            Assert.That(rig.State.State.UnlinkedSplitSiblingId, Is.EqualTo(result!.NewSiblingId),
                "the link obligation is recorded as for any inline division");
            Assert.That(rig.Grain.DivisionRequestedForTest, Is.False, "no request is left outstanding");
        });
        rig.Timers.Single().Timer.Received(1).Dispose();
    }

    [Test]
    public async Task SetAsync_with_async_split_completion_off_divides_within_the_write()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3, asyncCompletion: false);
        await WriteSplitCompletionKeysAsync(rig, 0, 3);

        var result = await rig.Grain.SetAsync(SplitCompletionKey(3), SplitCompletionValue(3));

        Assert.Multiple(() =>
        {
            Assert.That(result, Is.Not.Null, "AsyncLeafSplitCompletion=false keeps the inline division");
            Assert.That(rig.Requests, Is.Empty);
            Assert.That(rig.Timers, Is.Empty);
        });
    }

    [Test]
    public async Task SetAsync_divides_inline_when_the_shard_root_predates_root_driven_division()
    {
        // A rolling upgrade: the shard root's silo does not know the method.
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);
        await WriteSplitCompletionKeysAsync(rig, 0, 3);
        rig.RequestFault = new TypeLoadException(WalAppendFenceMethodProbe.UnresolvedAliasPrefix + " 'RequestLeafDivisionAsync'");

        var result = await rig.Grain.SetAsync(SplitCompletionKey(3), SplitCompletionValue(3));

        Assert.Multiple(() =>
        {
            Assert.That(result, Is.Not.Null, "an older shard root cannot drive the division, so the write divides inline");
            Assert.That(rig.Grain.DivisionRequestedForTest, Is.False);
        });
        rig.Timers.Single().Timer.Received(1).Dispose();
    }

    private static List<KeyValuePair<string, byte[]>> SplitCompletionBatch(int from, int to)
        => [.. Enumerable.Range(from, to - from).Select(i => new KeyValuePair<string, byte[]>(SplitCompletionKey(i), SplitCompletionValue(i)))];

    /// <summary>
    /// The acceptance test for issue #6942: a batch write that leaves its leaf over
    /// capacity offers the division and returns. Red on the inline implementation,
    /// where the batch divided the leaf and carried about 18 dependent writes.
    /// </summary>
    [Test]
    public async Task SetManyAsync_over_capacity_offers_the_division_to_the_shard_root_and_does_not_divide()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);

        var result = await rig.Grain.SetManyAsync(SplitCompletionBatch(0, 5));

        Assert.Multiple(() =>
        {
            Assert.That(result, Is.Null, "the batch write must not carry the division on its latency");
            Assert.That(rig.Requests, Is.EqualTo(new[] { SplitCompletionLeafId }));
            Assert.That(rig.RequestsByWrite, Is.EqualTo(new[] { true }));
            Assert.That(rig.Grain.EntriesForTest, Has.Count.EqualTo(5), "every acknowledged row stays until the leaf divides");
            Assert.That(rig.State.State.SplitInFlight, Is.False);
            Assert.That(rig.Grain.DivisionRequestedForTest, Is.True);
        });
    }

    /// <summary>
    /// A batch write divides its own leaf unless the tree turns its deferral on, even
    /// with a point write's request outstanding, and a point write still offers.
    /// </summary>
    [Test]
    public async Task SetManyAsync_without_batch_completion_divides_inline_and_a_point_write_still_offers()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3, asyncBatchCompletion: LatticeOptions.DefaultAsyncBatchLeafSplitCompletion);
        await WriteSplitCompletionKeysAsync(rig, 0, 4);
        Assert.That(rig.Requests, Has.Count.EqualTo(1), "a point write still offers its division");

        var result = await rig.Grain.SetManyAsync(SplitCompletionBatch(4, 5));

        Assert.Multiple(() =>
        {
            Assert.That(result, Is.Not.Null, "THE ASSERTION. The batch write carries its division.");
            Assert.That(rig.Requests, Has.Count.EqualTo(1), "and offers none");
            Assert.That(rig.Grain.EntriesForTest, Has.Count.LessThanOrEqualTo(3));
        });
    }

    [Test]
    public async Task SetManyAsync_divides_inline_when_the_shard_root_declines_the_division()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);
        rig.TakesWriteRequests = false;

        var result = await rig.Grain.SetManyAsync(SplitCompletionBatch(0, 5));

        Assert.Multiple(() =>
        {
            Assert.That(result, Is.Not.Null, "the batch write carries the division the shard root declined");
            Assert.That(rig.Requests, Has.Count.EqualTo(1));
            Assert.That(rig.Grain.EntriesForTest, Has.Count.LessThanOrEqualTo(3));
            Assert.That(rig.Grain.DivisionRequestedForTest, Is.False);
        });
    }

    [Test]
    public async Task SetManyWherePredicateAsync_over_capacity_offers_the_division_to_the_shard_root()
    {
        // A conditional write only replaces values, so arrange a leaf already over
        // its key bound with no request outstanding: every division declined to start.
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);
        rig.TakesWriteRequests = false;
        var gate = LeafSplitGate(rig.Grain);
        Assert.That(gate.Wait(0), Is.True, "gate should start free");
        try
        {
            await rig.Grain.SetManyAsync([.. Enumerable.Range(0, 4).Select(i =>
                new KeyValuePair<string, byte[]>(SplitCompletionKey(i), Encoding.UTF8.GetBytes("{\"Score\":1}")))]);
        }
        finally
        {
            gate.Release();
        }

        Assert.That(rig.Grain.DivisionRequestedForTest, Is.False, "precondition: no request is outstanding");
        rig.TakesWriteRequests = true;

        var predicate = LatticePredicateNode.Compare(
            LatticeComparisonOperator.Equal, LatticePredicateNode.Member("Score"), LatticePredicateNode.Const(LatticeConstant.Integer(1)));
        var result = await rig.Grain.SetManyWherePredicateAsync(
            [new(SplitCompletionKey(0), Encoding.UTF8.GetBytes("{\"Score\":2}"))], predicate);

        Assert.Multiple(() =>
        {
            Assert.That(result.WrittenKeys, Is.EqualTo(new[] { SplitCompletionKey(0) }), "precondition: the guard matched");
            Assert.That(result.Split, Is.Null, "the conditional batch write must not carry the division");
            Assert.That(rig.Requests, Has.Count.EqualTo(2));
            Assert.That(rig.Grain.DivisionRequestedForTest, Is.True);
        });
    }

    /// <summary>
    /// A merge is a serial turn at the shard root, which takes no division during
    /// one, so it divides inline without asking.
    /// </summary>
    [Test]
    public async Task MergeManyAsync_over_capacity_divides_inline_without_offering_the_division()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);
        var clock = HybridLogicalClock.Tick(HybridLogicalClock.Zero);

        var result = await rig.Grain.MergeManyAsync(Enumerable.Range(0, 5).ToDictionary(
            SplitCompletionKey, i => LwwValue<byte[]>.Create(SplitCompletionValue(i), clock)));

        Assert.Multiple(() =>
        {
            Assert.That(result, Is.Not.Null, "the merge divides the leaf itself and returns the division to link");
            Assert.That(rig.Requests, Is.Empty);
        });
    }

    /// <summary>
    /// The backpressure bound of issue #6942: a request whose run is parked behind
    /// serial turns must not let the leaf grow without limit. Red if an outstanding
    /// request suppresses the inline division at any size.
    /// </summary>
    [TestCase(false)]
    [TestCase(true)]
    public async Task A_write_that_finds_its_leaf_at_twice_its_capacity_divides_inline_with_a_request_outstanding(bool batch)
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);
        await rig.Grain.SetManyAsync(SplitCompletionBatch(0, 5));
        Assert.That(rig.Grain.DivisionRequestedForTest, Is.True, "precondition: a request is outstanding");

        var result = batch
            ? await rig.Grain.SetManyAsync(SplitCompletionBatch(5, 6))
            : await rig.Grain.SetAsync(SplitCompletionKey(5), SplitCompletionValue(5));

        Assert.Multiple(() =>
        {
            Assert.That(result, Is.Not.Null, "THE ASSERTION. The write that takes the leaf to twice its capacity divides it.");
            Assert.That(rig.Grain.EntriesForTest, Has.Count.EqualTo(3));
            Assert.That(rig.Requests, Has.Count.EqualTo(1));
        });
    }

    /// <summary>
    /// The writer holds a mutation scope the division under way may be draining, so
    /// waiting for the split gate would deadlock with it until the drain's deadline.
    /// </summary>
    [Test]
    public async Task A_write_that_finds_its_leaf_at_twice_its_capacity_does_not_wait_for_a_division_under_way()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);
        await rig.Grain.SetManyAsync(SplitCompletionBatch(0, 5));
        var gate = LeafSplitGate(rig.Grain);
        Assert.That(gate.Wait(0), Is.True, "gate should start free");
        try
        {
            var result = await rig.Grain.SetManyAsync(SplitCompletionBatch(5, 7)).WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Multiple(() =>
            {
                Assert.That(result, Is.Null, "the division under way carries the overflow");
                Assert.That(rig.Grain.EntriesForTest, Has.Count.EqualTo(7));
                Assert.That(rig.Grain.DivisionRequestedForTest, Is.True, "and the shard root's request stands");
            });
        }
        finally
        {
            gate.Release();
        }
    }

    [Test]
    public async Task A_write_that_finds_its_leaf_at_twice_its_byte_bound_divides_inline_with_a_request_outstanding()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 100, maxLeafBytes: 1000);
        await rig.Grain.SetManyAsync([new("k0", new byte[600]), new("k1", new byte[600])]);
        Assert.That(rig.Grain.DivisionRequestedForTest, Is.True, "precondition: a request is outstanding");

        var result = await rig.Grain.SetManyAsync([new("k2", new byte[900])]);

        Assert.Multiple(() =>
        {
            Assert.That(result, Is.Not.Null);
            Assert.That(rig.Requests, Has.Count.EqualTo(1));
        });
    }

    /// <summary>
    /// A shard root at its cap refuses the leaf's own re-request too. That is "not
    /// now", not a division that keeps failing, so it must not use up the attempts
    /// after which the leaf waits for its next write: here the sibling is not linked,
    /// and no write is coming. Red if a refusal counts towards that limit.
    /// </summary>
    [Test]
    public async Task An_unlinked_division_refused_at_the_cap_past_the_request_limit_is_linked_once_a_slot_frees()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);
        await rig.Grain.SetManyAsync(SplitCompletionBatch(0, 4));
        var division = await rig.Grain.CompleteRequestedDivisionAsync();
        Assert.That(division, Is.Not.Null, "precondition: divided, and its link not acknowledged");

        rig.TakesWatchdogRequests = false;
        for (var i = 0; i < 2 * BPlusLeafGrain.MaxDivisionWatchdogRequests; i++)
        {
            await rig.LiveWatchdog().Turn(CancellationToken.None);
            Assert.That(rig.Grain.DivisionRequestedForTest, Is.True, "a refused request stands");
        }

        Assert.That(rig.LiveWatchdog().Options.DueTime, Is.GreaterThan(TimeSpan.Zero), "each retry backs off");
        rig.TakesWatchdogRequests = true;
        await rig.LiveWatchdog().Turn(CancellationToken.None);
        Assert.That(rig.Requests, Has.Count.EqualTo(2 + (2 * BPlusLeafGrain.MaxDivisionWatchdogRequests)));

        var linked = await rig.Grain.CompleteRequestedDivisionAsync();
        Assert.That(linked?.NewSiblingId, Is.EqualTo(division!.NewSiblingId), "THE ASSERTION. The shard root is handed the division to link.");
        await rig.Grain.AcknowledgeSplitLinkRecordedAsync(linked!.NewSiblingId);
        Assert.That(await rig.Grain.CompleteRequestedDivisionAsync(), Is.Null);
        Assert.That(rig.Grain.DivisionRequestedForTest, Is.False);
    }

    [Test]
    public async Task A_write_hands_back_an_unlinked_division_the_shard_root_has_refused()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);
        await rig.Grain.SetManyAsync(SplitCompletionBatch(0, 4));
        var division = await rig.Grain.CompleteRequestedDivisionAsync();
        rig.TakesWatchdogRequests = false;
        await rig.LiveWatchdog().Turn(CancellationToken.None);

        var refused = await rig.Grain.SetAsync(SplitCompletionKey(0), SplitCompletionValue(100));

        rig.TakesWatchdogRequests = true;
        await rig.LiveWatchdog().Turn(CancellationToken.None);
        var driven = await rig.Grain.SetAsync(SplitCompletionKey(0), SplitCompletionValue(101));

        Assert.Multiple(() =>
        {
            Assert.That(refused?.NewSiblingId, Is.EqualTo(division!.NewSiblingId), "nothing else is delivering the link");
            Assert.That(driven, Is.Null, "once taken, the link is the shard root's again");
        });
    }

    /// <summary>
    /// A batch write divides its leaf and then fails, so the division it reports is lost with
    /// its result (issue #7072). The leaf has it linked with no further write.
    /// </summary>
    [Test]
    public async Task A_division_whose_report_is_lost_with_its_write_is_linked_with_no_further_write()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3, asyncBatchCompletion: false, logsWrites: true);
        await LoseADivisionReportAsync(rig);
        var lost = rig.State.State.UnlinkedSplitSiblingId!.Value;

        var watchdog = rig.LiveWatchdog();
        await watchdog.Turn(CancellationToken.None);
        var division = await rig.Grain.CompleteRequestedDivisionAsync();

        Assert.Multiple(() =>
        {
            Assert.That(watchdog.Options.DueTime, Is.EqualTo(BPlusLeafGrain.DivisionWatchdogInitialDelay));
            Assert.That(rig.RequestsByWrite, Is.EqualTo(new[] { false }));
            Assert.That(division?.NewSiblingId, Is.EqualTo(lost), "THE ASSERTION. The shard root is handed the division to link.");
        });
        await rig.Grain.AcknowledgeSplitLinkRecordedAsync(lost);
        await rig.LiveWatchdog().Turn(CancellationToken.None);
        Assert.That(rig.Requests, Has.Count.EqualTo(1), "a linked division is not requested again");
    }

    /// <summary>
    /// During an update from v10.6.0 the shard root can still be on the older version, which cannot be asked for a division. The leaf
    /// tells it of one whose report was lost. If that fails, the next write reports it, and the leaf tries again.
    /// </summary>
    [Test]
    public async Task A_division_whose_report_is_lost_is_linked_by_a_shard_root_that_cannot_be_asked([Values] bool failsOnce)
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3, asyncBatchCompletion: false, logsWrites: true);
        await LoseADivisionReportAsync(rig);
        var (lost, key) = (rig.State.State.UnlinkedSplitSiblingId, rig.State.State.UnlinkedSplitKey);
        rig.ShardRoot.RequestLeafDivisionAsync(default, default).ReturnsForAnyArgs(Task.FromException<bool>(
            new TypeLoadException(WalAppendFenceMethodProbe.UnresolvedAliasPrefix + " 'RequestLeafDivisionAsync'")));
        var told = new List<SplitResult>();
        rig.ShardRoot.LinkLeafSplitFromCaptureAsync(Arg.Do<SplitResult>(told.Add))
            .Returns(_ => failsOnce && told.Count == 1 ? Task.FromException(new TimeoutException("busy")) : Task.CompletedTask);

        await rig.LiveWatchdog().Turn(CancellationToken.None);
        if (failsOnce)
        {
            Assert.That(rig.State.State.UnlinkedSplitSiblingId, Is.EqualTo(lost), "it is still owed");
            var reported = await rig.Grain.SetAsync(SplitCompletionKey(0), SplitCompletionValue(100));
            Assert.That(reported?.NewSiblingId, Is.EqualTo(lost), "nobody else delivers the link, so the write does");
            await rig.LiveWatchdog().Turn(CancellationToken.None);
        }

        Assert.That(told, Has.Count.EqualTo(failsOnce ? 2 : 1));
        Assert.That(told, Has.All.Matches<SplitResult>(split => split.NewSiblingId == lost && split.PromotedKey == key && split.Donor == SplitCompletionLeafId && split.ChildIsLeaf));
        Assert.That(rig.State.State.UnlinkedSplitSiblingId, Is.Null, "the shard root has it");
        await rig.LiveWatchdog().Turn(CancellationToken.None);
        Assert.That(told, Has.Count.EqualTo(failsOnce ? 2 : 1), "once");
        Assert.That(rig.Grain.DivisionRequestedForTest, Is.False);
    }

    /// <summary>
    /// The shard root counts a request, and serial reads there wait for it. A division that a write
    /// reports, or is running now, needs none, however long its link takes (issues #6951, #6958).
    /// </summary>
    [Test]
    public async Task A_division_that_a_batch_reports_or_is_running_is_not_requested_of_the_shard_root()
    {
        var reported = CreateSplitCompletionRig(maxLeafKeys: 3, asyncBatchCompletion: false, logsWrites: true);
        Assert.That(await reported.Grain.SetManyAsync(SplitCompletionBatch(0, 4)), Is.Not.Null, "precondition: the write divided the leaf itself");
        Assert.That(reported.State.State.UnlinkedSplitSiblingId, Is.Not.Null, "precondition: not linked yet");
        reported.AppendFault = new TimeoutException("the append failed");
        await Assert.ThatAsync(() => reported.Grain.SetManyAsync(SplitCompletionBatch(0, 1)), Throws.TypeOf<TimeoutException>());
        Assert.That(reported.Timers, Is.Empty, "nor when another batch fails before it is linked");

        var running = CreateSplitCompletionRig(maxLeafKeys: 3, asyncBatchCompletion: false, logsWrites: true);
        await LoseADivisionReportAsync(running);
        var gate = LeafSplitGate(running.Grain);
        Assert.That(gate.Wait(0), Is.True, "gate should start free");
        await running.LiveWatchdog().Turn(CancellationToken.None);
        Assert.That(running.Requests, Is.Empty, "another turn is dividing the leaf");
        gate.Release();
        await running.LiveWatchdog().Turn(CancellationToken.None);
        Assert.That(running.Requests, Has.Count.EqualTo(1), "the watchdog has stayed armed");
    }

    /// <summary>A batch is cut off while it divides the leaf; the next completes the division, then its own append fails.</summary>
    private static async Task LoseADivisionReportAsync(SplitCompletionRig rig)
    {
        rig.TransferFault = new TimeoutException("the new leaf did not answer");
        await Assert.ThatAsync(() => rig.Grain.SetManyAsync(SplitCompletionBatch(0, 4)), Throws.TypeOf<TimeoutException>());
        Assert.That(rig.State.State.SplitInFlight, Is.True, "precondition: the division is unfinished");
        rig.AppendFault = new TimeoutException("the append failed");
        await Assert.ThatAsync(() => rig.Grain.SetManyAsync(SplitCompletionBatch(0, 1)), Throws.TypeOf<TimeoutException>());
        Assert.That(rig.State.State.UnlinkedSplitSiblingId, Is.Not.Null, "precondition: divided, and not reported");
    }

    /// <summary>
    /// A leaf that comes online holding a completed division whose link was never
    /// recorded has it linked with no write. Red without the activation request:
    /// only a later write would re-surface the division.
    /// </summary>
    [Test]
    public async Task OnActivateAsync_with_an_unlinked_division_requests_it_of_the_shard_root_with_no_write()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3, activatable: true);
        var sibling = GrainId.Create("leaf", Guid.NewGuid().ToString("N"));
        rig.State.State.UnlinkedSplitSiblingId = sibling;
        rig.State.State.UnlinkedSplitKey = "m";

        await LeafActivationHarness.ActivateAsync(rig.Grain, CancellationToken.None);

        var watchdog = rig.LiveWatchdog();
        Assert.That(watchdog.Options.DueTime, Is.EqualTo(TimeSpan.Zero),
            "THE ASSERTION. Activation must arm the watchdog for the unfinished division itself.");

        await watchdog.Turn(CancellationToken.None);
        var division = await rig.Grain.CompleteRequestedDivisionAsync();

        Assert.Multiple(() =>
        {
            Assert.That(rig.Requests, Is.EqualTo(new[] { SplitCompletionLeafId }));
            Assert.That(division, Is.Not.Null);
            Assert.That(division!.NewSiblingId, Is.EqualTo(sibling), "the unlinked division is handed back to be linked");
            Assert.That(division.PromotedKey, Is.EqualTo("m"));
        });
    }

    /// <summary>
    /// Issue #6997: many rows come at once and the leaf divides once in the call, or it is the new half and is given them. The
    /// shard root that divides the leaves further can stop, and nobody else knows of them. So a leaf that is still over its
    /// limit asks by itself, also if it stays open.
    /// </summary>
    [Test]
    public async Task A_leaf_that_a_merge_left_over_its_limit_asks_for_its_next_division(
        [Values("a merge", "as the new half")] string rowsCome, [Values(4, 20)] int rows, [Values] bool asyncSplits)
    {
        const int MaxKeys = 3;
        var rig = CreateSplitCompletionRig(maxLeafKeys: MaxKeys, asyncCompletion: asyncSplits, asyncBatchCompletion: false);
        var given = Enumerable.Range(0, rowsCome == "as the new half" ? rows / 2 : rows)
            .ToDictionary(SplitCompletionKey, i => LwwValue<byte[]>.Create(SplitCompletionValue(i), new HybridLogicalClock { WallClockTicks = i + 1 }));
        if (rowsCome == "a merge")
            await rig.Grain.MergeManyAsync(given);
        else
            await SplitTransferScope.RunAsync(() => rig.Grain.MergeEntriesAsync(given), new(null, null, null, DividesOn: true));

        Assert.That(rig.Requests, Is.Empty, "not in the call");
        if (rows == 4 || !asyncSplits)
        {
            Assert.That(rig.Timers, Is.Empty);
            return;
        }

        Assert.That(rig.Grain.EntriesForTest, Has.Count.GreaterThan(MaxKeys), "precondition");
        await rig.LiveWatchdog().Turn(CancellationToken.None);
        Assert.That(rig.Requests, Is.EqualTo(new[] { SplitCompletionLeafId }));
        Assert.That(rig.RequestsByWrite, Is.EqualTo(new[] { false }));

        await DivideAsTheShardRootDoesAsync(rig);
        Assert.That(rig.Grain.EntriesForTest, Has.Count.LessThanOrEqualTo(MaxKeys));
        Assert.That(rig.Grain.DivisionRequestedForTest, Is.False);
        Assert.That(() => rig.LiveWatchdog(), Throws.InstanceOf<AssertionException>(), "no timer once it is within its limit");
    }

    /// <summary>
    /// A load of large batches leaves many leaves over the limit. The shard root lets every count, scan and reshard wait for
    /// a division that a leaf asks for, so there must be none to ask for: neither the leaf that took the batch nor its new half.
    /// </summary>
    [Test]
    public async Task A_batch_write_leaves_no_division_for_a_serial_turn_to_wait_for([Values] bool asTheNewHalf)
    {
        const int MaxKeys = 3;
        var rig = CreateSplitCompletionRig(maxLeafKeys: MaxKeys, asyncBatchCompletion: false);
        if (asTheNewHalf)
            await SplitTransferScope.RunAsync(() => rig.Grain.MergeEntriesAsync(Enumerable.Range(0, 10).ToDictionary(
                SplitCompletionKey, i => LwwValue<byte[]>.Create(SplitCompletionValue(i), new HybridLogicalClock { WallClockTicks = i + 1 }))));
        else
            await rig.Grain.SetManyAsync([.. Enumerable.Range(0, 20).Select(i => new KeyValuePair<string, byte[]>(SplitCompletionKey(i), SplitCompletionValue(i)))]);

        Assert.That(rig.Grain.EntriesForTest, Has.Count.GreaterThan(MaxKeys), "precondition");
        Assert.That(rig.Timers, Is.Empty);
        Assert.That(rig.Requests, Is.Empty);
    }

    /// <summary>The new half does not see where its rows come from, so the division tells it. A batch write does not, also not one that comes after a large merge.</summary>
    [Test]
    public async Task A_division_tells_the_new_half_to_divide_on_only_after_a_large_merge([Values("a merge", "a batch write", "a batch write later")] string rowsCome)
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3, asyncBatchCompletion: false);
        static List<KeyValuePair<string, byte[]>> Batch(Func<int, string> key) => [.. Enumerable.Range(0, 20).Select(i => new KeyValuePair<string, byte[]>(key(i), SplitCompletionValue(i)))];
        if (rowsCome == "a batch write")
        {
            await rig.Grain.SetManyAsync(Batch(SplitCompletionKey));
        }
        else
        {
            await rig.Grain.MergeManyAsync(Enumerable.Range(0, 20).ToDictionary(
                SplitCompletionKey, i => LwwValue<byte[]>.Create(SplitCompletionValue(i), new HybridLogicalClock { WallClockTicks = i + 1 })));
        }

        if (rowsCome == "a batch write later")
        {
            await DivideAsTheShardRootDoesAsync(rig);
            rig.TransfersToldToDivideOn.Clear();
            await rig.Grain.SetManyAsync(Batch(static i => $"{SplitCompletionKey(0)}-{i:D2}"));
        }

        Assert.That(rig.TransfersToldToDivideOn, Is.Not.Empty.And.All.EqualTo(rowsCome == "a merge"));
    }

    /// <summary>Has the leaf divide until it is within its limit, and acknowledges the link of each new leaf.</summary>
    private static async Task DivideAsTheShardRootDoesAsync(SplitCompletionRig rig)
    {
        for (var calls = 0; await rig.Grain.CompleteRequestedDivisionAsync() is { } division; calls++)
        {
            Assert.That(calls, Is.LessThan(8), "every division halves the leaf");
            await rig.Grain.AcknowledgeSplitLinkRecordedAsync(division.NewSiblingId);
        }
    }

    /// <summary>The shard root was faster: the leaf's timer finds nothing to do and asks for nothing.</summary>
    [Test]
    public async Task A_leaf_that_the_shard_root_has_divided_by_then_asks_for_nothing()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);
        await rig.Grain.MergeManyAsync(Enumerable.Range(0, 20).ToDictionary(
            SplitCompletionKey, i => LwwValue<byte[]>.Create(SplitCompletionValue(i), new HybridLogicalClock { WallClockTicks = i + 1 })));
        var timer = rig.LiveWatchdog();
        await DivideAsTheShardRootDoesAsync(rig);

        await timer.Turn(CancellationToken.None);
        Assert.That(rig.Requests, Is.Empty);
    }

    /// <summary>
    /// Issue #6997: a leaf that a large merge left over its limit asks its shard root to divide it when it opens. No
    /// write is needed.
    /// </summary>
    [TestCase(4, true, true)]
    [TestCase(3, true, false)]
    [TestCase(4, false, false)]
    public async Task A_leaf_that_opens_over_its_limit_after_a_large_merge_asks_for_its_division(int rows, bool asyncSplits, bool asks)
    {
        var leaf = new DeferredWorkLeaf { MaxLeafKeys = 3, AsyncSplits = asyncSplits, Timers = [] };
        leaf.EditRow(static row => row.DividesOnAfterMerge = true);
        leaf.Wal[1].GrowTo(rows, o => BuildCommittedSet(DeferredWorkKey(1, (int)o), [1], hlcPhysical: 100));

        await leaf.ActivateAsync();
        await RunDueDivisionTimersAsync(leaf);

        await leaf.ShardRoot.Received(asks ? 1 : 0).RequestLeafDivisionAsync(leaf.Id, requestedByWrite: false);
        Assert.That(leaf.State.State.DividesOnAfterMerge, Is.EqualTo(asks), "it forgets the merge once nothing is owed");
    }

    /// <summary>
    /// A leaf over its limit that no large merge left behind, as in a tree that v10.6.0 wrote with atomic batches, waits for
    /// a write. A division makes the log longer for each leaf that opens later, and wakes the leaves beside it: with
    /// one at each opening, an update of a tree of such leaves did not come to an end.
    /// </summary>
    [Test]
    public Task Leaves_that_open_over_their_limit_neither_divide_nor_wake_a_neighbour_until_a_write() => OneTurnAtATimeAsync(async () =>
    {
        var queue = new OpenedLeafDivisionQueue(static () => false, new ManualTimeProvider());
        var neighbour = GrainId.Create("leaf", Guid.NewGuid().ToString("N"));
        var leaves = Enumerable.Range(0, 5).Select(_ => new DeferredWorkLeaf { Key = Guid.NewGuid(), MaxLeafKeys = 3, Timers = [], DivisionQueue = queue, WritesLog = true }).ToArray();
        foreach (var leaf in leaves)
        {
            leaf.Wal[1].GrowTo(8, o => BuildCommittedSet(DeferredWorkKey(1, (int)o), [1], hlcPhysical: 100));
            leaf.EditRow(row => (row.LowKeyInclusive, row.HighKeyExclusive, row.PrevSibling, row.NextSibling) = ("!", "~", neighbour, neighbour));
            await leaf.ActivateAsync();
        }

        foreach (var leaf in leaves)
        {
            await leaf.ShardRoot.DidNotReceiveWithAnyArgs().RequestLeafDivisionAsync(default, default);
            await leaf.Sibling.DidNotReceive().GetKeyRangeAndPrevSiblingAsync();
            await leaf.Sibling.DidNotReceiveWithAnyArgs().SetPrevSiblingAsync(default);
            Assert.That(ArmedDivisionWatchdog(leaf), Is.Null, "nor will one later");
        }

        Assert.That(queue.Waiting, Is.Zero);
        leaves[0].Sibling.GetKeyRangeAndPrevSiblingAsync().Returns(new LeafPrevChainLink { KeyRange = new LeafKeyRange { HighKeyExclusive = "!" } });
        var division = await leaves[0].Grain.SetAsync(DeferredWorkKey(1, 0), [2]);
        Assert.That(division, Is.Not.Null, "a write divides it");
    });

    private static SplitCompletionTimer[] DueDivisionTimers(DeferredWorkLeaf leaf) =>
        [.. leaf.Timers!.Where(static t => t.Options is { DueTime.Ticks: 0, Interleave: true })];

    private static async Task RunDueDivisionTimersAsync(DeferredWorkLeaf leaf)
    {
        foreach (var timer in DueDivisionTimers(leaf))
            await timer.Turn(CancellationToken.None);
    }

    /// <summary>
    /// The row says what the shard root would forget. The division that follows the merge writes it anyway, and the new half
    /// is told at its birth.
    /// </summary>
    [TestCase("a merge", 20, true)]
    [TestCase("a merge", 4, false)]
    [TestCase("a batch write", 20, false)]
    public async Task A_large_merge_is_noted_in_the_rows_that_its_division_writes(string rowsCome, int rows, bool noted)
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3, asyncBatchCompletion: false);
        var writes = new List<bool>();
        rig.State.OnWriteState = row => writes.Add(row.DividesOnAfterMerge);
        if (rowsCome == "a merge")
        {
            await rig.Grain.MergeManyAsync(Enumerable.Range(0, rows).ToDictionary(
                SplitCompletionKey, i => LwwValue<byte[]>.Create(SplitCompletionValue(i), new HybridLogicalClock { WallClockTicks = i + 1 })));
        }
        else
        {
            await rig.Grain.SetManyAsync([.. Enumerable.Range(0, rows).Select(i => new KeyValuePair<string, byte[]>(SplitCompletionKey(i), SplitCompletionValue(i)))]);
        }

        Assert.That(writes[^1], Is.EqualTo(noted));
        Assert.That(rig.ToldAtBirth, Is.EqualTo(new[] { rowsCome == "a merge" }), "the new half forgets it itself if it holds few enough");
        await DivideAsTheShardRootDoesAsync(rig);
        Assert.That(writes[^1], Is.False, "no longer once it is within its limit");
    }

    [Test]
    public async Task A_leaf_stores_with_its_birth_that_it_divides_on([Values] bool told)
    {
        var state = new FakePersistentState<LeafNodeState>();
        var born = CreateGrain(state, maxLeafKeys: 3);
        await born.InitializeSiblingAsync(new SiblingInitialization { TreeId = "tree", LowKeyInclusive = "m", SplitBirth = true, DividesOnAfterMerge = told });
        Assert.That(state.State.DividesOnAfterMerge, Is.EqualTo(told));
        Assert.That(state.WriteCount, Is.EqualTo(1));
    }

    /// <summary>
    /// A silo opens many leaves at once that a large merge left over their limit. One that waits its turn has no timer and asks for
    /// nothing. It gives its place back when it has divided, and when it closes, before its turn or after.
    /// </summary>
    [Test]
    public async Task A_leaf_that_opens_with_divisions_owed_waits_until_others_of_its_silo_have_divided(
        [Values("divides", "closes in its turn", "closes before its turn", "is divided by a write before its turn")] string then)
    {
        var queue = new OpenedLeafDivisionQueue(static () => false, new ManualTimeProvider());
        var others = Enumerable.Range(0, OpenedLeafDivisionQueue.Places).Select(_ => queue.Enter()).ToArray();
        var leaf = new DeferredWorkLeaf { MaxLeafKeys = 3, Timers = [], DivisionQueue = queue };
        leaf.EditRow(static row => row.DividesOnAfterMerge = true);
        leaf.Wal[1].GrowTo(4, o => BuildCommittedSet(DeferredWorkKey(1, (int)o), [1], hlcPhysical: 100));
        leaf.ShardRoot.RequestLeafDivisionAsync(Arg.Any<GrainId>(), Arg.Any<bool>()).Returns(true);
        await leaf.ActivateAsync();
        SplitCompletionTimer[] DivisionTimers() => DueDivisionTimers(leaf);
        Assert.That(DivisionTimers(), Is.Empty);
        Assert.That(queue.Waiting, Is.EqualTo(1));

        Task CloseAsync() => ((IGrainBase)leaf.Grain).OnDeactivateAsync(new(DeactivationReasonCode.ActivationIdle, "idle"), CancellationToken.None);
        if (then == "closes before its turn")
            await CloseAsync();
        else if (then == "is divided by a write before its turn")
            await DivideAndLinkAsync();

        others[0].Dispose();
        if (then is "divides" or "closes in its turn")
        {
            await TestPoll.UntilAsync(() => DivisionTimers().Length == 1, "the leaf to have its turn");
            await DivisionTimers()[0].Turn(CancellationToken.None);
            await leaf.ShardRoot.Received(1).RequestLeafDivisionAsync(leaf.Id, requestedByWrite: false);
            var next = queue.Enter();
            Assert.That(next.IsTurn, Is.False, "the leaf holds its place while it divides");
            if (then == "divides")
                await DivideAndLinkAsync();
            else
                await CloseAsync();
            Assert.That(next.IsTurn, Is.True);
            return;
        }

        var follows = queue.Enter();
        await TestPoll.UntilAsync(() => follows.IsTurn, "the place to pass on");
        Assert.That(DivisionTimers(), Is.Empty);
        await leaf.ShardRoot.DidNotReceiveWithAnyArgs().RequestLeafDivisionAsync(default, default);

        async Task DivideAndLinkAsync()
        {
            while (await leaf.Grain.CompleteRequestedDivisionAsync() is { } division)
                await leaf.Grain.AcknowledgeSplitLinkRecordedAsync(division.NewSiblingId);
        }
    }
}
