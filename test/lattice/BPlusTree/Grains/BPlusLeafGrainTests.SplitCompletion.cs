using System.Reflection;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Asynchronous leaf-split completion (issue #5847). A write that leaves its
/// leaf over capacity is acknowledged without dividing it; the leaf divides on
/// an interleaving turn of its own and links the division through its shard
/// root with no further write.
/// </summary>
/// <remarks>
/// Every fixture enters through a public seam - <c>SetAsync</c>,
/// <c>SetManyAsync</c> or <see cref="IGrainBase.OnActivateAsync"/> - and runs
/// the completion through the callback the leaf handed to the real
/// <see cref="ITimerRegistry"/>, so the wiring from each write path and from
/// activation is exercised, not only the pass. Reflection is used only to
/// arrange: to hold the split gate, and to pick the leaf's own completion timer
/// out of the timers activation registers.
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

        public List<SplitResult> Links { get; } = [];

        public List<SplitCompletionTimer> Timers { get; } = [];

        /// <summary>Faults for successive <c>LinkLeafSplitFromDonorAsync</c> calls, consumed in order.</summary>
        public Queue<Exception> LinkFaults { get; } = new();

        /// <summary>
        /// The timer currently armed as this leaf's completion, read from the
        /// grain so a timer some other concern registers is never mistaken for it.
        /// </summary>
        public SplitCompletionTimer ArmedCompletion()
        {
            var field = typeof(BPlusLeafGrain).GetField("_splitCompletion", BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.That(field, Is.Not.Null, "_splitCompletion was renamed; update this fixture.");
            var armed = field!.GetValue(Grain);
            Assert.That(armed, Is.Not.Null, "no split completion is armed on the leaf");
            return Timers.Single(t => ReferenceEquals(t.Timer, armed));
        }

        public int CompletionRegistrations => Timers.Count(t => t.Options.Interleave && t.Options.Period == Timeout.InfiniteTimeSpan);
    }

    private static SplitCompletionRig CreateSplitCompletionRig(
        int maxLeafKeys = 3,
        bool asyncCompletion = true,
        bool activatable = false)
    {
        var state = new FakePersistentState<LeafNodeState>();
        state.State.TreeId = SplitCompletionTreeId;
        state.State.ShardIndex = 0;

        var sibling = Substitute.For<IBPlusLeafGrain, IGrainBase>();
        var siblingContext = Substitute.For<IGrainContext>();
        siblingContext.GrainId.Returns(GrainId.Create("leaf", Guid.NewGuid().ToString("N")));
        ((IGrainBase)sibling).GrainContext.Returns(siblingContext);
        sibling.MergeEntriesAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>())
            .Returns(Task.FromResult<SplitResult?>(null));

        var shardRoot = Substitute.For<IShardRootGrain>();
        var grainFactory = Substitute.For<IGrainFactory>();
        grainFactory.GetGrain<IShardRootGrain>(Arg.Any<string>()).Returns(shardRoot);
        grainFactory.GetGrain<IBPlusLeafGrain>(Arg.Any<GrainId>()).Returns(sibling);
        grainFactory.GetGrain<IBPlusLeafGrain>(Arg.Any<Guid>()).Returns(sibling);

        var timers = new List<SplitCompletionTimer>();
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
            baseOptions: new LatticeOptions { AsyncLeafSplitCompletion = asyncCompletion, WalPartitions = 1 },
            maxLeafKeys: maxLeafKeys,
            shardCount: 1,
            factory: grainFactory);
        var grain = new BPlusLeafGrain(
            context, state, grainFactory, resolver,
            TestMutationObservers.NoObservers(),
            TestOriginClusterIdResolver.Default());

        var rig = new SplitCompletionRig { Grain = grain, State = state, ShardRoot = shardRoot };
        registry.RegisterGrainTimer(
                Arg.Any<IGrainContext>(),
                Arg.Any<Func<Func<CancellationToken, Task>, CancellationToken, Task>>(),
                Arg.Any<Func<CancellationToken, Task>>(),
                Arg.Any<GrainTimerCreationOptions>())
            .Returns(ci =>
            {
                var timer = Substitute.For<IGrainTimer>();
                rig.Timers.Add(new SplitCompletionTimer(
                    ci.ArgAt<Func<CancellationToken, Task>>(2),
                    ci.ArgAt<GrainTimerCreationOptions>(3),
                    timer));
                return timer;
            });
        rig.Timers.AddRange(timers);

        shardRoot.LinkLeafSplitFromDonorAsync(Arg.Any<SplitResult>())
            .Returns(ci =>
            {
                rig.Links.Add(ci.Arg<SplitResult>());
                return rig.LinkFaults.TryDequeue(out var fault) ? Task.FromException(fault) : Task.CompletedTask;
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
    public async Task SetAsync_over_capacity_is_acknowledged_before_the_leaf_divides()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);
        await WriteSplitCompletionKeysAsync(rig, 0, 3);

        var result = await rig.Grain.SetAsync(SplitCompletionKey(3), SplitCompletionValue(3));

        var armed = rig.ArmedCompletion();
        Assert.Multiple(() =>
        {
            Assert.That(result, Is.Null,
                "THE ASSERTION. The triggering write must not carry the division on its latency.");
            Assert.That(rig.Grain.EntriesForTest, Has.Count.EqualTo(4),
                "the leaf is over capacity but holds every acknowledged row until it divides");
            Assert.That(rig.State.State.SplitInFlight, Is.False);
            Assert.That(rig.State.State.UnlinkedSplitSiblingId, Is.Null);
            Assert.That(rig.Links, Is.Empty);
            Assert.That(rig.CompletionRegistrations, Is.EqualTo(1));
            Assert.That(armed.Options.Interleave, Is.True,
                "the completion must interleave, so it can neither convoy writes nor deadlock a root re-parent");
            Assert.That(armed.Options.DueTime, Is.EqualTo(TimeSpan.Zero));
            Assert.That(armed.Options.Period, Is.EqualTo(Timeout.InfiniteTimeSpan));
        });
    }

    [Test]
    public async Task SetAsync_over_capacity_divides_and_links_on_the_leafs_own_turn_with_no_further_write()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);
        await WriteSplitCompletionKeysAsync(rig, 0, 4);
        var armed = rig.ArmedCompletion();

        await armed.Turn(CancellationToken.None);

        Assert.That(rig.Links, Has.Count.EqualTo(1));
        var link = rig.Links[0];
        Assert.Multiple(() =>
        {
            Assert.That(link.Donor, Is.EqualTo(SplitCompletionLeafId),
                "the root must know which leaf retires the obligation");
            Assert.That(link.ChildIsLeaf, Is.True);
            Assert.That(rig.Grain.EntriesForTest.Keys,
                Has.All.Matches<string>(k => string.CompareOrdinal(k, link.PromotedKey) < 0),
                "the donor keeps only the keys below the separator");
            Assert.That(rig.Grain.EntriesForTest, Has.Count.LessThan(4));
            Assert.That(rig.State.State.SplitInFlight, Is.False);
            Assert.That(rig.State.State.UnlinkedSplitSiblingId, Is.Null,
                "the donor retires its link obligation once the root has linked the division");
            Assert.That(rig.Grain.SplitCompletionPendingForTest, Is.False);
            Assert.That(rig.CompletionRegistrations, Is.EqualTo(1), "a completed pass schedules nothing further");
        });
        armed.Timer.Received(1).Dispose();
        await rig.ShardRoot.DidNotReceive().LinkLeafSplitFromCaptureAsync(Arg.Any<SplitResult>());
    }

    [Test]
    public async Task SetAsync_while_a_division_is_requested_re_requests_rather_than_scheduling_another()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);
        await WriteSplitCompletionKeysAsync(rig, 0, 4);
        var armed = rig.ArmedCompletion();

        await WriteSplitCompletionKeysAsync(rig, 4, 6);
        Assert.Multiple(() =>
        {
            Assert.That(rig.CompletionRegistrations, Is.EqualTo(1), "single-flight: a pending completion is only re-requested");
            Assert.That(rig.ArmedCompletion(), Is.SameAs(armed));
        });

        await armed.Turn(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(rig.Links, Has.Count.EqualTo(1), "one division absorbs every request made while it was pending");
            Assert.That(rig.Grain.EntriesForTest, Has.Count.LessThanOrEqualTo(3));
            Assert.That(rig.CompletionRegistrations, Is.EqualTo(1));
        });
    }

    [Test]
    public async Task SetAsync_over_capacity_whose_division_declines_is_re_driven_after_a_back_off()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);
        await WriteSplitCompletionKeysAsync(rig, 0, 4);
        var first = rig.ArmedCompletion();
        var gate = LeafSplitGate(rig.Grain);
        Assert.That(gate.Wait(0), Is.True, "gate should start free");
        try
        {
            // Another turn holds the split gate, so the pass declines to start.
            await first.Turn(CancellationToken.None);
        }
        finally
        {
            gate.Release();
        }

        var redrive = rig.ArmedCompletion();
        Assert.Multiple(() =>
        {
            Assert.That(rig.Links, Is.Empty);
            Assert.That(redrive, Is.Not.SameAs(first),
                "a declined pass must re-drive itself; 'the next write retries' is not a driver here");
            Assert.That(redrive.Options.DueTime, Is.EqualTo(BPlusLeafGrain.SplitCompletionInitialBackoff));
            Assert.That(redrive.Options.Interleave, Is.True);
        });
        first.Timer.Received(1).Dispose();

        await redrive.Turn(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(rig.Links, Has.Count.EqualTo(1));
            Assert.That(rig.State.State.UnlinkedSplitSiblingId, Is.Null);
            Assert.That(rig.Grain.SplitCompletionPendingForTest, Is.False);
        });
    }

    [Test]
    public async Task SetAsync_does_not_resurface_a_division_whose_refused_link_the_leaf_is_re_driving()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);
        await WriteSplitCompletionKeysAsync(rig, 0, 4);
        rig.LinkFaults.Enqueue(new InvalidOperationException("the sibling's marker could not be closed"));

        await rig.ArmedCompletion().Turn(CancellationToken.None);

        var sibling = rig.Links.Single().NewSiblingId;
        var redrive = rig.ArmedCompletion();
        Assert.Multiple(() =>
        {
            Assert.That(rig.State.State.UnlinkedSplitSiblingId, Is.EqualTo(sibling),
                "the division is complete but unlinked, so its link obligation must stay durable");
            Assert.That(redrive.Options.DueTime, Is.EqualTo(BPlusLeafGrain.SplitCompletionInitialBackoff));
        });

        // Inline, every write re-surfaced the unlinked division for the root to
        // link on that write's latency. While the leaf's own completion owns the
        // link, a write leaves it alone.
        var write = await rig.Grain.SetAsync("a", SplitCompletionValue(9));
        Assert.That(write, Is.Null, "a write must not re-surface a division the leaf is already linking");

        await redrive.Turn(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(rig.Links, Has.Count.EqualTo(2));
            Assert.That(rig.Links[1].NewSiblingId, Is.EqualTo(sibling), "the re-drive re-links the same division");
            Assert.That(rig.State.State.UnlinkedSplitSiblingId, Is.Null);
            Assert.That(rig.Grain.SplitCompletionPendingForTest, Is.False);
        });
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
            Assert.That(rig.CompletionRegistrations, Is.Zero);
            Assert.That(rig.Grain.SplitCompletionPendingForTest, Is.False);
            Assert.That(rig.Links, Is.Empty, "inline, the shard root links the returned result itself");
        });
    }

    [Test]
    public async Task SetManyAsync_over_capacity_is_acknowledged_before_the_leaf_divides()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3);

        var result = await rig.Grain.SetManyAsync(
            [.. Enumerable.Range(0, 5).Select(i => new KeyValuePair<string, byte[]>(SplitCompletionKey(i), SplitCompletionValue(i)))]);

        Assert.Multiple(() =>
        {
            Assert.That(result, Is.Null);
            Assert.That(rig.Grain.EntriesForTest, Has.Count.EqualTo(5));
            Assert.That(rig.CompletionRegistrations, Is.EqualTo(1));
        });

        await rig.ArmedCompletion().Turn(CancellationToken.None);

        Assert.That(rig.Links, Is.Not.Empty);
        Assert.That(rig.Grain.EntriesForTest, Has.Count.LessThanOrEqualTo(3));
    }

    /// <summary>
    /// A leaf that comes online holding a completed division whose link was
    /// never recorded links it with no write. Red without the activation request:
    /// only a later write would re-surface the division.
    /// </summary>
    [Test]
    public async Task OnActivateAsync_with_an_unlinked_division_links_it_with_no_write()
    {
        var rig = CreateSplitCompletionRig(maxLeafKeys: 3, activatable: true);
        var sibling = GrainId.Create("leaf", Guid.NewGuid().ToString("N"));
        rig.State.State.UnlinkedSplitSiblingId = sibling;
        rig.State.State.UnlinkedSplitKey = "m";

        await LeafActivationHarness.ActivateAsync(rig.Grain, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(rig.Grain.SplitCompletionPendingForTest, Is.True,
                "THE ASSERTION. Activation must request the completion itself.");
            Assert.That(rig.Links, Is.Empty);
            Assert.That(rig.State.State.UnlinkedSplitSiblingId, Is.EqualTo(sibling));
        });

        await rig.ArmedCompletion().Turn(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(rig.Links, Has.Count.EqualTo(1));
            Assert.That(rig.Links[0].NewSiblingId, Is.EqualTo(sibling));
            Assert.That(rig.Links[0].PromotedKey, Is.EqualTo("m"));
            Assert.That(rig.State.State.UnlinkedSplitSiblingId, Is.Null);
            Assert.That(rig.Grain.SplitCompletionPendingForTest, Is.False);
        });
    }
}
