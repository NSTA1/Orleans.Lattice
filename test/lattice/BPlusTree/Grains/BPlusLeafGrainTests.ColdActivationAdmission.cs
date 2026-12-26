using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Regression tests for the cold-activation hydration admission gate
/// (issue #2765).
/// <para>
/// The defect these pin is a <b>managed</b> <see cref="OutOfMemoryException"/>.
/// Orleans activates many leaves concurrently on a cold start and each one
/// materialised its whole persisted snapshot blob with nothing bounding how
/// many did so at once, so the aggregate transient allocation was a function of
/// the activation storm rather than of the process's heap. Under a container
/// memory limit the .NET heap hard limit is sized from the cgroup, so the
/// process is never OOM-killed: it throws, exits 0, and restarts, which is why
/// the loop read for a long time as an unexplained clean exit. Nothing ever
/// divided the oversized leaves, so every restart faced the same corpus and the
/// write-ahead log never shrank.
/// </para>
/// <para>
/// Three clauses are load-bearing and each is tested separately here, because
/// they fail independently: the gate that bounds aggregate in-flight bytes, the
/// escalation break that stops a memory failure asking for more memory, and the
/// durable size hint that stops every restart re-learning what the last one
/// measured. A test that only asserted "the process survives" would be
/// satisfied by any one of them and would tell you nothing about the other two.
/// </para>
/// </summary>
[TestFixture]
public class BPlusLeafGrainColdActivationAdmissionTests
{
    private static string UniqueAdmissionTree()
        => $"tree-admission-{Guid.NewGuid():N}";

    /// <summary>
    /// Builds a leaf wired to an explicit admission gate. The gate is injected
    /// through the activation's services rather than a static, so concurrently
    /// running fixtures cannot see each other's budget.
    /// </summary>
    private static (BPlusLeafGrain Grain, FakePersistentState<LeafNodeState> State, ILeafSnapshotStorageGrain Snapshot, ILeafReplayCoordinatorGrain Coordinator) CreateGatedGrain(
        LeafSnapshotHydrationAdmission admission,
        string treeId,
        Func<Task<LeafSnapshotBlob?>> load,
        long maxLeafBytes = 64L * 1024 * 1024,
        FallOffLogDecision? fallOffDecision = null,
        long projectionCheckpoint = 0L,
        long walHead = 10L)
    {
        var snapshotStub = Substitute.For<ILeafSnapshotStorageGrain>();
        snapshotStub.LoadAsync(Arg.Any<CancellationToken>()).Returns(_ => load());

        var coord = Substitute.For<ILeafReplayCoordinatorGrain>();
        coord.GetHeadOffsetAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult(FakeLogEnd.Above(walHead, projectionCheckpoint)));
        coord.ReadSliceAsync(
                Arg.Any<long>(),
                Arg.Any<long>(),
                Arg.Any<int>(),
                Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<IReadOnlyList<CommitLogSliceEntry>>(Array.Empty<CommitLogSliceEntry>()));

        var grainFactory = Substitute.For<IGrainFactory>();
        grainFactory.GetGrain<ILeafSnapshotStorageGrain>(Arg.Any<Guid>()).Returns(snapshotStub);
        grainFactory.GetGrain<ILeafReplayCoordinatorGrain>(Arg.Any<string>()).Returns(coord);

        var sc = new ServiceCollection();
        sc.AddSingleton(Substitute.For<ICommitLogReader>());
        sc.AddSingleton(Substitute.For<ILeafCursorReporter>());
        sc.AddSingleton(admission);
        if (fallOffDecision is { } decision)
        {
            var detector = Substitute.For<ILatticeFallOffLogDetector>();
            detector.ClassifyAsync(
                    Arg.Any<string>(),
                    Arg.Any<int>(),
                    Arg.Any<long>(),
                    Arg.Any<TimeSpan>(),
                    Arg.Any<ResolvedLatticeOptions>(),
                    Arg.Any<CancellationToken>())
                .Returns(Task.FromResult(decision));
            sc.AddSingleton(detector);
        }

        var services = sc.BuildServiceProvider();

        var leafKey = Guid.NewGuid();
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("leaf", leafKey.ToString("N")));
        context.ActivationServices.Returns(services);

        var state = new FakePersistentState<LeafNodeState>();
        state.State.TreeId = treeId;
        state.State.ProjectionCheckpointOffset = projectionCheckpoint;

        var optionsResolver = TestOptionsResolver.Create(
            baseOptions: new LatticeOptions
            {
                MaterialiserCheckpointInterval = TimeSpan.Zero,
                MaxLeafBytes = maxLeafBytes,
                WalPartitions = 1,
            },
            maxLeafKeys: 128,
            shardCount: 1,
            factory: grainFactory);

        var grain = new BPlusLeafGrain(
            context, state, grainFactory, optionsResolver,
            TestMutationObservers.NoObservers(),
            TestOriginClusterIdResolver.Default());

        return (grain, state, snapshotStub, coord);
    }

    private static LeafSnapshotBlob NewSizedBlob(long offset, long snapshotBytes)
        => new()
        {
            SnapshotOffset = offset,
            Rows = new List<LeafSnapshotRow>
            {
                new("a", new LwwValue<byte[]> { Value = [1], Timestamp = HybridLogicalClock.Zero }),
            },
            CapturedAtTicks = 1L,
            SnapshotBytes = snapshotBytes,
        };

    /// <summary>
    /// The fixture's bounded-poll barrier, routed to the shared
    /// <see cref="TestPoll"/>. The 15-second budget is carried over verbatim, so
    /// the barrier is no weaker than the private copy it replaces; what changes
    /// is that the deadline is now monotonic instead of being derived from
    /// <see cref="DateTime.UtcNow"/>, and that a condition which becomes true
    /// during the final sampling delay is still observed rather than failing the
    /// test on a scheduling hiccup that straddled the deadline.
    /// </summary>
    private static Task SpinUntilAsync(Func<bool> condition, string because) =>
        TestPoll.UntilAsync(condition, because, TimeSpan.FromSeconds(15));

    // Every rehydrate below is driven through a bounded token rather than
    // CancellationToken.None. Abandoning the await alone is not enough: the
    // grain call would keep waiting on the gate forever, and an orphaned
    // in-flight activation hangs the test host at shutdown - which aborts a
    // perturbation run and names nothing. Cancelling the claim itself means a
    // clause that has been reverted reddens a test and the run continues.
    private static CancellationTokenSource ClaimDeadline()
        => new(TimeSpan.FromSeconds(15));

    // ---------------------------------------------------------------------
    // Clause 1 - the gate bounds AGGREGATE in-flight hydration bytes.
    // ---------------------------------------------------------------------

    [Test]
    public async Task Concurrent_cold_hydrations_are_bounded_by_the_aggregate_byte_budget()
    {
        // The headline regression. Six leaves activate together against a budget
        // that fits three of them, so exactly three may be materialising a blob
        // at any instant and the other three wait. Before the gate, all six read
        // their blobs simultaneously, which is the shape that crossed the heap
        // hard limit in the deployed process.
        const long PerLeafBytes = 100L;
        const int Capacity = 3;
        const int Leaves = 6;

        var admission = new LeafSnapshotHydrationAdmission(
            LeafSnapshotHydrationAdmission.ToHeapCostBytes(PerLeafBytes) * Capacity);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var inFlight = 0;
        var peakInFlight = 0;

        async Task<LeafSnapshotBlob?> LoadAsync()
        {
            var now = Interlocked.Increment(ref inFlight);
            int observed;
            do
            {
                observed = Volatile.Read(ref peakInFlight);
            }
            while (now > observed
                && Interlocked.CompareExchange(ref peakInFlight, now, observed) != observed);

            try
            {
                await release.Task;
                return NewSizedBlob(offset: 10L, snapshotBytes: PerLeafBytes);
            }
            finally
            {
                Interlocked.Decrement(ref inFlight);
            }
        }

        var treeId = UniqueAdmissionTree();
        using var deadline = ClaimDeadline();
        var rehydrates = new List<Task<bool>>(Leaves);
        for (var i = 0; i < Leaves; i++)
        {
            var (grain, state, _, _) = CreateGatedGrain(admission, treeId, LoadAsync);

            // A known per-leaf size, so the arithmetic under test is the gate's
            // and not an estimate the test cannot predict.
            state.State.SnapshotLoadHintBytes = PerLeafBytes;
            rehydrates.Add(Task.Run(() => grain.TryRehydrateFromSnapshotAsync(deadline.Token)));
        }

        await SpinUntilAsync(
            () => admission.AdmittedCount + admission.QueuedCount == Leaves,
            "every leaf to reach the admission gate");

        Assert.Multiple(() =>
        {
            Assert.That(admission.AdmittedCount, Is.EqualTo(Capacity),
                "the budget admits exactly three concurrent hydrations");
            Assert.That(admission.QueuedCount, Is.EqualTo(Leaves - Capacity),
                "and the remaining three wait rather than all reading their blobs at once, "
                + "which is the unbounded fan-out that exhausted the heap");
            Assert.That(admission.InFlightBytes, Is.LessThanOrEqualTo(admission.BudgetBytes),
                "reserved bytes never exceed the budget");
        });

        release.SetResult();
        var results = await Task.WhenAll(rehydrates).WaitAsync(TimeSpan.FromSeconds(20));

        Assert.Multiple(() =>
        {
            Assert.That(results, Is.All.True, "every leaf must still rehydrate - the gate defers work, "
                + "it does not drop it");
            Assert.That(Volatile.Read(ref peakInFlight), Is.LessThanOrEqualTo(Capacity),
                "and at no point were more blobs being materialised than the budget allows");
            Assert.That(admission.InFlightBytes, Is.Zero,
                "every lease is released, so a later storm starts from a clean budget rather than "
                + "inheriting a leak");
        });
    }

    [Test]
    public async Task A_snapshot_larger_than_the_whole_budget_is_still_admitted_alone()
    {
        // Forward progress. The corpus this issue is about is precisely the one
        // whose leaves exceed their own size bound, so a gate that refused a
        // claim larger than its budget would convert a crash loop into a
        // permanent stall - the leaf could never activate, so it could never
        // divide, so it could never shrink.
        var admission = new LeafSnapshotHydrationAdmission(budgetBytes: 1_000L);

        // Bounded rather than CancellationToken.None so that a gate which does
        // NOT admit the sole occupant fails this test instead of hanging it. A
        // hang is a real signal but a useless one: it aborts the run, produces
        // no per-assertion detail, and is indistinguishable from a deadlock
        // somewhere else.
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var lease = await admission.AcquireAsync(50_000_000L, deadline.Token);

        Assert.Multiple(() =>
        {
            Assert.That(lease.HeldBytes,
                Is.EqualTo(LeafSnapshotHydrationAdmission.ToHeapCostBytes(50_000_000L)),
                "and it reserves the heap the hydration costs, not the bytes on disk");
            Assert.That(lease.Queued, Is.False,
                "the sole occupant is admitted immediately; waiting for a budget it can never fit "
                + "inside would be waiting forever");
        });
    }

    [Test]
    public async Task A_queued_claim_is_never_barged_by_a_later_smaller_one()
    {
        // Fairness is load-bearing, not decoration. Admission is by arrival, so
        // a stream of small claims cannot starve the oversized leaf behind them,
        // and the oversized leaves are the only ones whose division ever brings
        // the corpus back under bound.
        // Budget leaves 100 heap bytes spare while the first claim is held, so
        // the tiny claim below genuinely FITS. That is what makes the assertion
        // non-vacuous: only the arrival-order rule holds it back.
        var admission = new LeafSnapshotHydrationAdmission(
            LeafSnapshotHydrationAdmission.ToHeapCostBytes(100L) + 100L);

        var first = await admission.AcquireAsync(100L, CancellationToken.None);
        var large = admission.AcquireAsync(100L, CancellationToken.None);
        var small = admission.AcquireAsync(1L, CancellationToken.None);

        await SpinUntilAsync(() => admission.QueuedCount == 2, "both later claims to queue");

        Assert.Multiple(() =>
        {
            Assert.That(large.IsCompleted, Is.False, "the large claim does not fit yet");
            Assert.That(small.IsCompleted, Is.False,
                "and the small one - which WOULD fit in the spare budget - must not overtake it");
        });

        first.Dispose();
        var admittedLarge = await large.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.That(admittedLarge.Queued, Is.True, "the head of the queue is admitted first");

        admittedLarge.Dispose();
        (await small.WaitAsync(TimeSpan.FromSeconds(10))).Dispose();
    }

    [Test]
    public async Task Reconciling_a_measured_size_tightens_admission_within_the_same_storm()
    {
        // An estimate is enough to get admitted, but an estimate that is never
        // corrected bounds nothing: a run of underestimates would let the gate
        // admit far past its budget, which is the unbounded behaviour with extra
        // steps. Correcting on measurement clamps the rest of THIS cold start,
        // not merely the next one.
        var admission = new LeafSnapshotHydrationAdmission(
            LeafSnapshotHydrationAdmission.ToHeapCostBytes(100L));

        using var lease = await admission.AcquireAsync(10L, CancellationToken.None);
        Assert.That(admission.InFlightBytes,
            Is.EqualTo(LeafSnapshotHydrationAdmission.ToHeapCostBytes(10L)));

        lease.Reconcile(100L);

        Assert.That(admission.InFlightBytes,
            Is.EqualTo(LeafSnapshotHydrationAdmission.ToHeapCostBytes(100L)),
            "the reservation now reflects what was actually loaded");

        var next = admission.AcquireAsync(10L, CancellationToken.None);
        await SpinUntilAsync(() => admission.QueuedCount == 1, "the next claim to queue");

        Assert.That(next.IsCompleted, Is.False,
            "so the next claim waits - before reconciliation the gate still believed it had nine "
            + "tenths of its budget spare that the loaded blob had already consumed");

        lease.Reconcile(10L);

        // Bounded: perturbing the drain out of Reconcile would otherwise hang
        // here rather than redden, and a hang carries no per-assertion detail.
        (await next.WaitAsync(TimeSpan.FromSeconds(10))).Dispose();
    }

    [Test]
    public async Task A_queued_claim_that_fits_is_still_held_behind_a_queued_one_that_does_not()
    {
        // The arrival-order rule has to hold at the moment capacity is HANDED
        // BACK, not merely at the moment a claim arrives. A gate that refuses to
        // barge on arrival but then scans its queue for whatever happens to fit
        // when a lease is released has the same starvation behaviour by a slower
        // route: the oversized leaf at the head is passed over every time a
        // smaller one is waiting behind it.
        var admission = new LeafSnapshotHydrationAdmission(
            LeafSnapshotHydrationAdmission.ToHeapCostBytes(200L));

        var held = await admission.AcquireAsync(100L, CancellationToken.None);
        var transient = await admission.AcquireAsync(50L, CancellationToken.None);

        var head = admission.AcquireAsync(150L, CancellationToken.None);
        var tail = admission.AcquireAsync(40L, CancellationToken.None);
        await SpinUntilAsync(() => admission.QueuedCount == 2, "both later claims to queue");

        // Releasing the transient lease leaves 100 stored units of headroom.
        // The head wants 150 and still does not fit; the tail wants 40 and
        // plainly does. Only the head-of-line rule keeps the tail waiting, so
        // the assertion below is about that rule and nothing else.
        transient.Dispose();
        await SpinUntilAsync(() => admission.AdmittedCount == 1, "the released lease to settle");

        Assert.Multiple(() =>
        {
            Assert.That(head.IsCompleted, Is.False, "the head does not fit in the freed capacity");
            Assert.That(tail.IsCompleted, Is.False,
                "and the tail - which WOULD fit - must not be admitted over it");
        });

        held.Dispose();
        (await head.WaitAsync(TimeSpan.FromSeconds(10))).Dispose();
        (await tail.WaitAsync(TimeSpan.FromSeconds(10))).Dispose();
    }

    [Test]
    public void The_budget_is_derived_from_the_heap_hard_limit_and_never_configured()
    {
        // Self-sizing is a requirement, not an implementation detail: a bound
        // that only works once an operator sets a knob cannot fix a process that
        // is already restart-looping, and raising the container's memory limit
        // was explicitly ruled out as a remedy.
        Assert.Multiple(() =>
        {
            Assert.That(
                LeafSnapshotHydrationAdmission.ResolveBudgetBytes(8L * 1024 * 1024 * 1024),
                Is.EqualTo(1024L * 1024 * 1024),
                "one eighth of the heap hard limit, leaving the rest for resident projections, the "
                + "replay path and the foreground request path, all of which are live during a cold start");
            Assert.That(
                LeafSnapshotHydrationAdmission.ResolveBudgetBytes(8L * 1024 * 1024),
                Is.EqualTo(LeafSnapshotHydrationAdmission.MinimumBudgetBytes),
                "a very small heap takes the floor rather than serialising every hydration end to end");
            Assert.That(
                LeafSnapshotHydrationAdmission.ResolveBudgetBytes(0L),
                Is.EqualTo(LeafSnapshotHydrationAdmission.UnknownHeapLimitBudgetBytes),
                "and an unreported limit takes a fixed conservative bound - an unknown ceiling is not "
                + "licence to be unbounded, since unbounded is the defect");

            // Adaptivity stated as a property over two synthetic limits rather
            // than as a single point. A constant tuned to one container passes a
            // point assertion and fails this one, which is the whole difference
            // between a bound that travels to a 2 GiB host and one that does not.
            Assert.That(
                LeafSnapshotHydrationAdmission.ResolveBudgetBytes(16L * 1024 * 1024 * 1024),
                Is.EqualTo(2 * LeafSnapshotHydrationAdmission.ResolveBudgetBytes(8L * 1024 * 1024 * 1024)),
                "halving the heap hard limit halves the budget - the gate scales with the container it "
                + "is actually running in, and carries no assumption about how large that container is");
        });
    }

    [Test]
    public void The_shared_gate_is_sized_from_the_heap_hard_limit_and_not_from_a_last_GC_reading()
    {
        // ResolveBudgetBytes being correct proves nothing about which signal the
        // process-wide gate feeds it, and that choice is the load-bearing half:
        // a derivation that is tested but unused ships a constant, and the
        // obvious alternative signals are actively wrong here. GCMemoryInfo's
        // MemoryLoadBytes and HeapSizeBytes are LAST-GC values that read zero
        // until a collection has happened - so during a cold-activation storm,
        // which is the exact window this gate exists to protect, a gate reading
        // them sees no pressure and admits everything. HighMemoryLoadThresholdBytes
        // is worse still: it tracks physical host RAM and ignores the hard limit
        // entirely, so inside a container it can sit several times above the
        // ceiling and never trip.
        //
        // Both sides are computed, so this asserts the derivation rather than a
        // machine-dependent constant and holds on any host or CI agent.
        Assert.That(
            LeafSnapshotHydrationAdmission.Shared.BudgetBytes,
            Is.EqualTo(LeafSnapshotHydrationAdmission.ResolveBudgetBytes(
                GC.GetGCMemoryInfo().TotalAvailableMemoryBytes)),
            "the shared gate must derive its budget from TotalAvailableMemoryBytes, which is the same "
            + "cgroup-derived figure the heap hard limit itself is sized from");
    }

    [Test]
    public void A_claim_is_sized_by_the_peak_heap_a_hydration_costs_not_by_bytes_on_disk()
    {
        // The amplification, pinned. Reading a blob back is not a byte copy: a
        // current binary LGB1 blob costs about 2x its frame, and a legacy JSON
        // blob written before issue #2516 - still read as JSON, because reads
        // route on the payload - costs roughly 10-13x, the shape of the original
        // OutOfMemory in String.Ctor. LeafSnapshotHydrationAmplificationTests
        // measures both paths against the factor (issue #2858); this test pins
        // only the arithmetic that applies it.
        //
        // A gate sized against stored bytes would therefore be several times too
        // permissive and would fail in exactly the same way on the next deploy -
        // the single most likely way this fix could look right and not work.
        Assert.Multiple(() =>
        {
            Assert.That(
                LeafSnapshotHydrationAdmission.ToHeapCostBytes(226L * 1000 * 1000),
                Is.GreaterThan(1_000_000_000L),
                "the measured 226 MB maximum costs over a gigabyte of peak heap, so against the "
                + "deployed 1.5 GiB budget exactly one such hydration is admitted at a time");
            Assert.That(
                LeafSnapshotHydrationAdmission.ToHeapCostBytes(613L * 1024),
                Is.LessThan(4L * 1024 * 1024),
                "while the 613 KB mean leaf costs a few megabytes, so several hundred ordinary "
                + "leaves still activate together - the gate binds on the oversized population only");
            Assert.That(
                LeafSnapshotHydrationAdmission.ToHeapCostBytes(long.MaxValue / 2),
                Is.EqualTo(long.MaxValue),
                "and the conversion saturates rather than overflowing negative, which would make an "
                + "enormous claim look free and admit it unconditionally");
            Assert.That(LeafSnapshotHydrationAdmission.ToHeapCostBytes(0L), Is.Zero);
        });
    }

    // ---------------------------------------------------------------------
    // Clause 2 - a memory failure must not escalate into a larger allocation.
    // ---------------------------------------------------------------------

    [Test]
    public void A_hydration_that_exhausts_memory_declines_the_activation_instead_of_replaying_the_whole_WAL()
    {
        // The feedback loop, pinned. A leaf that failed for want of heap used to
        // fall through to the -1 replay-start override and replay its entire
        // readable WAL window, which allocates MORE than the load that had just
        // failed. Under a container limit that is positive feedback, and it is
        // what turned a memory shortage into a restart loop.
        var admission = new LeafSnapshotHydrationAdmission(budgetBytes: 1024L * 1024);
        var treeId = UniqueAdmissionTree();
        var (grain, _, _, coord) = CreateGatedGrain(
            admission,
            treeId,
            () => throw new InvalidOperationException(
                "activation failed",
                new OutOfMemoryException("Exception of type 'System.OutOfMemoryException' was thrown.")));

        var thrown = Assert.ThrowsAsync<LeafSnapshotUnaffordableException>(
            async () => await LeafActivationHarness.ActivateAsync(grain, ClaimDeadline().Token));

        Assert.Multiple(() =>
        {
            Assert.That(thrown!.TreeId, Is.EqualTo(treeId));
            Assert.That(thrown.BudgetBytes, Is.EqualTo(admission.BudgetBytes),
                "the verdict carries the budget it was measured against, so an operator reading one "
                + "line can tell a genuinely oversized corpus from a badly sized host");
        });

        // The negative assertion is the one that matters. Without it, a fix that
        // threw AND still replayed would pass.
        coord.DidNotReceive().ReadSliceAsync(
            -1L,
            Arg.Any<long>(),
            Arg.Any<int>(),
            Arg.Any<CancellationToken>());

        Assert.That(admission.InFlightBytes, Is.Zero,
            "and the reservation is released on the throwing path too, or one memory failure would "
            + "permanently shrink the budget for every leaf after it");
    }

    [Test]
    public void An_ordinary_storage_fault_fails_closed_as_unavailable_not_as_unaffordable()
    {
        // The control, and it is what keeps the clause above honest: the two
        // arms must stay distinct. Only the MEMORY arm is self-defeating and
        // banks a tightened admission estimate. An ordinary storage fault used
        // to fall through to the cold WAL replay; since issue #4450 it fails the
        // replay closed too - under coverage-gated trim the snapshot may be the
        // only durable copy of the prefix it covers - but as a retryable
        // LeafSnapshotUnavailableException, with no memory verdict attached.
        var admission = new LeafSnapshotHydrationAdmission(budgetBytes: 1024L * 1024);
        var (grain, state, _, coord) = CreateGatedGrain(
            admission,
            UniqueAdmissionTree(),
            () => throw new InvalidOperationException("storage unreachable"));

        state.State.ProjectionCheckpointOffset = 5L;

        var thrown = Assert.ThrowsAsync<LeafSnapshotUnavailableException>(
            async () => await LeafActivationHarness.ActivateAsync(grain, ClaimDeadline().Token));

        Assert.Multiple(() =>
        {
            Assert.That(thrown!.InnerException?.Message, Is.EqualTo("storage unreachable"));
            Assert.That(admission.InFlightBytes, Is.Zero);
        });
        coord.DidNotReceive().ReadSliceAsync(
            Arg.Any<long>(),
            Arg.Any<long>(),
            Arg.Any<int>(),
            Arg.Any<CancellationToken>());
    }

    // ---------------------------------------------------------------------
    // Clause 3 - the measured size is banked durably.
    // ---------------------------------------------------------------------

    [Test]
    public async Task A_successful_hydration_banks_the_measured_size_for_the_next_activation()
    {
        // Durability of progress. Without this the gate re-learns every leaf's
        // size by overshooting on every single restart, so a process that died
        // part-way through a storm restarts knowing exactly nothing more than
        // the one before it.
        var admission = new LeafSnapshotHydrationAdmission(budgetBytes: 1024L * 1024);
        var (grain, state, _, _) = CreateGatedGrain(
            admission,
            UniqueAdmissionTree(),
            () => Task.FromResult<LeafSnapshotBlob?>(NewSizedBlob(offset: 10L, snapshotBytes: 4242L)));

        Assert.That(state.State.SnapshotLoadHintBytes, Is.Zero, "nothing observed yet");

        using var deadline = ClaimDeadline();
        var rehydrated = await grain.TryRehydrateFromSnapshotAsync(deadline.Token);

        Assert.Multiple(() =>
        {
            Assert.That(rehydrated, Is.True);
            Assert.That(state.State.SnapshotLoadHintBytes, Is.EqualTo(4242L),
                "the observed wire size is stamped onto the persisted state, so it rides the next "
                + "ordinary write rather than costing a write of its own during the storm");
        });
    }

    /// <summary>
    /// The half of clause 3 that makes progress genuinely survive a restart.
    /// The rehydrate-path stamp above records the size in memory only - it must,
    /// because forcing a state write per leaf during a cold-start storm would
    /// add back exactly the unbounded concurrent work being removed. So the
    /// value only becomes durable by riding a write the leaf was making anyway,
    /// and the capture path is that write.
    /// </summary>
    [Test]
    public async Task A_capture_banks_the_measured_size_onto_a_write_it_was_already_making()
    {
        var admission = new LeafSnapshotHydrationAdmission(budgetBytes: 1024L * 1024);
        var (grain, state, snapshot, _) = CreateGatedGrain(
            admission,
            UniqueAdmissionTree(),
            () => Task.FromResult<LeafSnapshotBlob?>(null),
            fallOffDecision: FallOffLogDecision.SnapshotPending,
            projectionCheckpoint: 12L,
            walHead: 12L);

        LeafSnapshotBlob? saved = null;
        snapshot
            .When(x => x.SaveAsync(Arg.Any<LeafSnapshotBlob>(), Arg.Any<CancellationToken>()))
            .Do(ci => saved = ci.Arg<LeafSnapshotBlob>());

        // The hint observed at each persist, so the test can tell "stamped onto
        // the state object" from "stamped and actually written down" - which is
        // the whole difference between surviving a restart and not.
        var hintAtEachWrite = new List<long>();
        state.OnWriteState = s => hintAtEachWrite.Add(s.SnapshotLoadHintBytes);

        grain.EntriesForTest["k"] = new LwwValue<byte[]>
        {
            Value = [1, 2, 3, 4, 5],
            Timestamp = HybridLogicalClock.Zero,
        };

        await LeafActivationHarness.ActivateAsync(grain, ClaimDeadline().Token);
        await ((IBPlusLeafGrain)grain).CaptureSnapshotAsync();

        Assert.That(saved, Is.Not.Null,
            "precondition: the capture must actually have reached the store, otherwise there "
            + "is no measured size to bank and this test would pass for the wrong reason.");

        var measured = saved!.EncodedRows is { Length: > 0 } frame
            ? frame.Length
            : saved.SnapshotBytes;

        Assert.That(measured, Is.GreaterThan(0),
            "precondition: a zero-sized capture would make the assertions below vacuous.");

        Assert.That(hintAtEachWrite, Does.Not.Contain(measured),
            "precondition, and the reason the assertion below is worth making: the capture "
            + "itself buys no write. Like the durable snapshot-coverage record stamped beside "
            + "it, the hint reaches storage only on the leaf's NEXT ordinary persist, and that "
            + "is deliberate - forcing a write per leaf here would add back exactly the "
            + "unbounded concurrent work this issue removes.");

        // An ordinary checkpoint advance: the persist the leaf was going to make
        // anyway, which is the write the hint is designed to ride.
        await ((ILeafProjection)grain).SetCheckpointOffsetAsync(13L, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(state.State.SnapshotLoadHintBytes, Is.EqualTo(measured),
                "the size the leaf will have to read back is learned at the one moment it is "
                + "known for free - immediately after the blob has been written.");
            Assert.That(hintAtEachWrite, Does.Contain(measured),
                "and it must land on PERSISTED state rather than an activation-local field, or "
                + "a restart inherits nothing and the gate overshoots every leaf all over "
                + "again. That failure is invisible in memory: a transient stamp is plainly "
                + "there for the rest of this activation's life.");
        });
    }

    [Test]
    public async Task A_banked_size_hint_sizes_the_next_activations_claim()
    {
        // Stamping the hint is worthless if nothing reads it, and "it is
        // persisted" and "it is used" fail independently. Here the banked hint
        // is far larger than the configured leaf bound, so a claim sized from
        // the hint queues behind an existing lease while a claim sized from the
        // bound would have been admitted immediately.
        var admission = new LeafSnapshotHydrationAdmission(budgetBytes: 1_000L);
        using var occupant = await admission.AcquireAsync(180L, CancellationToken.None);
        using var deadline = ClaimDeadline();

        var (grain, state, _, _) = CreateGatedGrain(
            admission,
            UniqueAdmissionTree(),
            () => Task.FromResult<LeafSnapshotBlob?>(NewSizedBlob(offset: 10L, snapshotBytes: 10L)),
            maxLeafBytes: 10L);

        state.State.SnapshotLoadHintBytes = 5_000L;

        var rehydrate = Task.Run(() => grain.TryRehydrateFromSnapshotAsync(deadline.Token));
        await SpinUntilAsync(() => admission.QueuedCount == 1, "the hinted claim to queue");

        Assert.That(rehydrate.IsCompleted, Is.False,
            "a claim sized from the 10-byte leaf bound would have fitted in the spare budget; only "
            + "a claim sized from the banked 5000-byte hint queues here");

        occupant.Dispose();

        Assert.That(await rehydrate, Is.True);
    }

    // ---------------------------------------------------------------------
    // Observability.
    // ---------------------------------------------------------------------

    [Test]
    public async Task The_admission_series_is_primed_to_zero_so_a_quiet_gate_is_distinguishable_from_an_absent_one()
    {
        // A counter that is only ever incremented reads as an absent series in
        // three different situations - the gate never queued, the build does not
        // carry the gate, nothing has activated yet - and those have opposite
        // responses. Priming turns the healthy steady state into an explicit
        // zero.
        var treeId = UniqueAdmissionTree();
        var records = new List<(string Outcome, long Value)>();
        using var listener = MeterListening.StartForInstrument(
            LatticeMetrics.LeafSnapshotHydrationAdmissions,
            l => l.SetMeasurementEventCallback<long>((_, value, tags, _) =>
            {
                var copied = tags.ToArray();
                if (!copied.Any(t => t.Key == LatticeMetrics.TagTree && (t.Value as string) == treeId))
                {
                    return;
                }

                var outcome = copied.Single(t => t.Key == LatticeMetrics.TagOutcome).Value as string;
                lock (records)
                {
                    records.Add((outcome ?? string.Empty, value));
                }
            }));

        var admission = new LeafSnapshotHydrationAdmission(budgetBytes: 1024L * 1024);
        var (grain, _, _, _) = CreateGatedGrain(
            admission,
            treeId,
            () => Task.FromResult<LeafSnapshotBlob?>(NewSizedBlob(offset: 10L, snapshotBytes: 10L)));

        Assert.That(
            await grain.TryRehydrateFromSnapshotAsync(ClaimDeadline().Token),
            Is.True);

        List<(string Outcome, long Value)> observed;
        lock (records)
        {
            observed = [.. records];
        }

        Assert.Multiple(() =>
        {
            Assert.That(
                observed.Where(r => r.Value == 0).Select(r => r.Outcome),
                Is.EquivalentTo(new[]
                {
                    LatticeMetrics.SnapshotHydrationAdmittedImmediately.Value as string,
                    LatticeMetrics.SnapshotHydrationQueued.Value as string,
                    LatticeMetrics.SnapshotHydrationSoleOccupancy.Value as string,
                }),
                "EVERY arm is primed, or the ratio is unreadable until each has happened at least once");
            Assert.That(
                observed.Where(r => r.Value == 1).Select(r => r.Outcome),
                Is.EquivalentTo(new[] { LatticeMetrics.SnapshotHydrationAdmittedImmediately.Value as string }),
                "and the hydration that actually happened is counted on the immediate arm");
        });
    }

    [Test]
    public async Task A_hydration_serialised_for_contiguity_is_counted_on_its_own_outcome_arm()
    {
        // Issue #2844. A hydration serialised because its contiguous
        // requirement was too large is reported as sole_occupancy rather than
        // folded into queued, because the two call for opposite responses: a
        // queued hydration waited on aggregate bytes and drains as the storm
        // clears, whereas this one was serialised on a predicate that a larger
        // memory grant does not relax at all. Folding them together would leave
        // an operator reading a rising queue rate and provisioning more memory,
        // which admits more of exactly these claims.
        var treeId = UniqueAdmissionTree();
        var records = new List<(string Outcome, long Value)>();
        using var listener = MeterListening.StartForInstrument(
            LatticeMetrics.LeafSnapshotHydrationAdmissions,
            l => l.SetMeasurementEventCallback<long>((_, value, tags, _) =>
            {
                var copied = tags.ToArray();
                if (!copied.Any(t => t.Key == LatticeMetrics.TagTree && (t.Value as string) == treeId))
                {
                    return;
                }

                var outcome = copied.Single(t => t.Key == LatticeMetrics.TagOutcome).Value as string;
                lock (records)
                {
                    records.Add((outcome ?? string.Empty, value));
                }
            }));

        // Oversized by contiguity, and comfortable in aggregate: the budget is
        // four times what this claim reserves, so nothing about the byte
        // accounting holds it back.
        const long OversizedStoredBytes = 200L * 1024 * 1024;
        var admission = new LeafSnapshotHydrationAdmission(
            LeafSnapshotHydrationAdmission.ToHeapCostBytes(OversizedStoredBytes) * 4);

        var (grain, state, _, _) = CreateGatedGrain(
            admission,
            treeId,
            () => Task.FromResult<LeafSnapshotBlob?>(
                NewSizedBlob(offset: 10L, snapshotBytes: OversizedStoredBytes)));
        state.State.SnapshotLoadHintBytes = OversizedStoredBytes;

        Assert.That(
            await grain.TryRehydrateFromSnapshotAsync(ClaimDeadline().Token),
            Is.True,
            "the hydration still happens - the rule serialises, it never refuses");

        List<(string Outcome, long Value)> observed;
        lock (records)
        {
            observed = [.. records];
        }

        Assert.Multiple(() =>
        {
            Assert.That(
                observed.Where(r => r.Value == 1).Select(r => r.Outcome),
                Is.EquivalentTo(new[] { LatticeMetrics.SnapshotHydrationSoleOccupancy.Value as string }),
                "counted on the sole-occupancy arm");
            Assert.That(
                observed.Where(r => r.Value == 1).Select(r => r.Outcome),
                Has.None.EqualTo(LatticeMetrics.SnapshotHydrationAdmittedImmediately.Value as string),
                "and NOT also on the immediate arm - the three outcomes partition the admitted "
                + "population, so double-counting would make them unsummable");
        });
    }
}
