using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests;

/// <summary>
/// Estate load shedding in the WAL GC scheduler (epic #6907, item #6912): a
/// shedding census target defers the whole pass until it is overdue, a
/// shedding WAL target skips only its partitions, deferred reactivation drives
/// run one at a time, and a resume spreads deferred trees rather than herding
/// them (#3402). Driven by a scripted gate that answers as
/// <see cref="IEstateLoadGate"/>'s contract says - admit while nothing touched
/// sheds, overdue once the carried stamp is old enough, defer otherwise - so the
/// scheduler's own bookkeeping is what is under test.
/// </summary>
public sealed partial class LatticeWalGcSchedulerCadenceTests
{
    private static readonly StorageTargetKey CensusTarget = StorageTargetKey.ForGrainStorage(LatticeOptions.StorageProviderName);
    private static readonly StorageTargetKey WalAccount = StorageTargetKey.ForWalProvider("c1-wal-account");
    private static readonly TimeSpan MaxDeferral = TimeSpan.FromMinutes(15);

    /// <summary>
    /// A gate whose per-target states the test sets, deciding as the gate
    /// contract does from the stamp the caller carries, and recording every
    /// question.
    /// </summary>
    private sealed class ScriptedLoadGate(TimeProvider time, TimeSpan maxDeferral) : IEstateLoadGate
    {
        private readonly object _lock = new();
        private readonly Dictionary<StorageTargetKey, EstateLoadState> _states = [];
        private long _ticket;
        private int _released;

        /// <summary>Whether a resuming target defers non-overdue work, as one whose release batch is spent does.</summary>
        public bool DeferWhileResuming { get; set; }

        public List<Ask> Asks { get; } = [];

        public int TokensReleased => Volatile.Read(ref _released);

        public void Set(StorageTargetKey target, EstateLoadState state)
        {
            lock (_lock)
            {
                _states[target] = state;
            }
        }

        public bool IsEnabled => true;

        public bool IsAnyTargetShedding
        {
            get
            {
                lock (_lock)
                {
                    return _states.Values.Any(s => s == EstateLoadState.Shedding);
                }
            }
        }

        public EstateLoadState GetState(StorageTargetKey target)
        {
            lock (_lock)
            {
                return _states.TryGetValue(target, out var state) ? state : EstateLoadState.Normal;
            }
        }

        public EstateAdmission TryAdmit(EstateWorkKind kind, StorageTargetKey target, DateTimeOffset? deferredSince)
            => TryAdmit(kind, new ReadOnlySpan<StorageTargetKey>(in target), deferredSince);

        public EstateAdmission TryAdmit(EstateWorkKind kind, ReadOnlySpan<StorageTargetKey> targets, DateTimeOffset? deferredSince)
        {
            var named = targets.ToArray();
            var now = time.GetUtcNow();
            var gated = named.Any(t => GetState(t) == EstateLoadState.Shedding
                || (DeferWhileResuming && GetState(t) == EstateLoadState.Resuming));

            EstateAdmission admission;
            if (!gated)
            {
                admission = EstateAdmission.Admit(deferredSince);
            }
            else if (deferredSince is { } since && now - since >= maxDeferral)
            {
                admission = EstateAdmission.Overdue(since, this, Interlocked.Increment(ref _ticket));
            }
            else
            {
                admission = EstateAdmission.Defer(deferredSince ?? now);
            }

            lock (_lock)
            {
                Asks.Add(new Ask(kind, named, deferredSince, admission.Decision, now));
            }

            return admission;
        }

        public void ReleaseTrickleTokens(long ticket) => Interlocked.Increment(ref _released);

        public Ask[] AsksOf(EstateWorkKind kind)
        {
            lock (_lock)
            {
                return Asks.Where(a => a.Kind == kind).ToArray();
            }
        }
    }

    private sealed record Ask(
        EstateWorkKind Kind,
        StorageTargetKey[] Targets,
        DateTimeOffset? DeferredSince,
        EstateAdmissionDecision Decision,
        DateTimeOffset At);

    private static LatticeWalGcScheduler CreateSheddingScheduler(
        IGrainFactory factory,
        ILatticeWalGc gc,
        LatticeOptions options,
        TimeProvider time,
        IEstateLoadGate gate,
        Orleans.Storage.IGrainStorage? leafStateStorage = null)
    {
        // The census target resolves from the silo's Lattice grain storage; with
        // none registered it is the provider's registration key.
        var targets = new StorageTargetResolver(
            new LatticeOptionsResolver(factory, Monitor(options)),
            new ServiceCollection().BuildServiceProvider());
        return new LatticeWalGcScheduler(
            factory,
            gc,
            Monitor(options),
            Substitute.For<Microsoft.Extensions.Logging.ILogger<LatticeWalGcScheduler>>(),
            time,
            leafStateStorage: leafStateStorage,
            estateLoadGate: gate,
            storageTargets: targets);
    }

    /// <summary>
    /// A collector that can skip partitions, whose partitions all sit on
    /// <see cref="WalAccount"/>: each pass asks the admission about that
    /// account and returns <paramref name="report"/>.
    /// </summary>
    private static ILatticeWalGc PartitionedGc(Func<LatticeWalGcReport> report, List<bool>? collected = null)
    {
        var gc = Substitute.For<ILatticeWalGc, IWalGcPartitionShedding>();
        ((IWalGcPartitionShedding)gc)
            .RunOnceAsync(Arg.Any<string>(), Arg.Any<IWalGcPartitionAdmission>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                var mayCollect = call.ArgAt<IWalGcPartitionAdmission>(1).MayCollect(WalAccount);
                collected?.Add(mayCollect);
                return Task.FromResult(report());
            });
        return gc;
    }

    [Test]
    public async Task A_shedding_census_target_defers_the_pass_and_an_overdue_one_runs()
    {
        // PassDeferredWhileShedding (#6916): while the census target sheds, a
        // due tree is not collected until its deferral is overdue, and the
        // deferral keeps the tree's due time - it is asked about again every
        // re-check rather than pushed out by an interval.
        var ran = new List<DateTimeOffset>();
        var time = new VirtualTimeProvider();
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                ran.Add(time.GetUtcNow());
                return Task.FromResult(Report(entriesTrimmed: 0));
            });
        var gate = new ScriptedLoadGate(time, MaxDeferral);
        gate.Set(CensusTarget, EstateLoadState.Shedding);

        var scheduler = CreateSheddingScheduler(FactoryWithTrees("alpha"), gc, Adaptive(), time, gate);
        await StartAndRunFirstPassAsync(scheduler, time);

        var first = gate.AsksOf(EstateWorkKind.WalGcPass).Single();
        Assert.Multiple(() =>
        {
            Assert.That(ran, Is.Empty, "a shedding census target defers the whole pass.");
            Assert.That(first.Targets, Is.EqualTo(new[] { CensusTarget }));
            Assert.That(first.DeferredSince, Is.Null);
            Assert.That(first.Decision, Is.EqualTo(EstateAdmissionDecision.Defer));
            Assert.That(time.LastScheduledDelay, Is.EqualTo(Floor),
                "a deferred tree is asked about again at the re-check, not after a relaxed interval.");
        });

        var stamp = first.At;
        await AdvanceAtLeastAsync(time, MaxDeferral + TimeSpan.FromMinutes(1));
        await scheduler.StopAsync(CancellationToken.None);

        var asks = gate.AsksOf(EstateWorkKind.WalGcPass);
        Assert.Multiple(() =>
        {
            Assert.That(ran, Has.Count.EqualTo(1), "the overdue pass runs once; the next is deferred afresh.");
            Assert.That(ran[0], Is.EqualTo(stamp + MaxDeferral),
                "the pass runs on the first re-check at which its deferral is overdue.");
            Assert.That(asks.Skip(1).TakeWhile(a => a.Decision == EstateAdmissionDecision.Defer).Select(a => a.DeferredSince),
                Is.All.EqualTo(stamp), "every re-check carries the first deferral's stamp.");
            Assert.That(asks.Count(a => a.Decision == EstateAdmissionDecision.Overdue), Is.EqualTo(1));
            Assert.That(gate.TokensReleased, Is.EqualTo(1), "the overdue admission's trickle token is returned once the pass completes.");
        });
    }

    [Test]
    public async Task A_deferral_keeps_its_stamp_through_a_recovery_and_a_new_episode_and_runs_overdue_at_max_deferral()
    {
        // DeferralExpires (#6916): the deferral stamp is cleared only by the
        // pass running. A recovery in which the pass did not run - a resuming
        // target whose release batch is spent - and the new shedding episode
        // after it both leave it, so the tree runs overdue at the first
        // deferral plus EstateLoadSheddingMaxDeferral, not at the new episode's.
        var ran = new List<DateTimeOffset>();
        var time = new VirtualTimeProvider();
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                ran.Add(time.GetUtcNow());
                return Task.FromResult(Report(entriesTrimmed: 0));
            });
        var gate = new ScriptedLoadGate(time, MaxDeferral) { DeferWhileResuming = true };
        gate.Set(CensusTarget, EstateLoadState.Shedding);

        var scheduler = CreateSheddingScheduler(FactoryWithTrees("alpha"), gc, Adaptive(), time, gate);
        await StartAndRunFirstPassAsync(scheduler, time);
        var stamp = gate.AsksOf(EstateWorkKind.WalGcPass).Single().At;
        await TickAsync(time);
        await TickAsync(time);

        // Recovery without the pass running: the resume moves the tree to a
        // jittered point in the resume window, then the spent release batch
        // defers it.
        gate.Set(CensusTarget, EstateLoadState.Resuming);
        var asksBeforeResume = gate.AsksOf(EstateWorkKind.WalGcPass).Length;
        await TickAsync(time);
        Assert.That(gate.AsksOf(EstateWorkKind.WalGcPass), Has.Length.EqualTo(asksBeforeResume),
            "the first re-check after the target stops shedding spreads the tree instead of asking.");
        await TickAsync(time);

        // A new shedding episode.
        gate.Set(CensusTarget, EstateLoadState.Shedding);
        await AdvanceAtLeastAsync(time, MaxDeferral);
        await scheduler.StopAsync(CancellationToken.None);

        var asks = gate.AsksOf(EstateWorkKind.WalGcPass);
        Assert.That(ran, Is.Not.Empty, "the tree must run as overdue under perpetual shedding.");
        var beforeRun = asks.Where(a => a.At <= ran[0]).ToArray();
        Assert.Multiple(() =>
        {
            Assert.That(beforeRun.Skip(1).Select(a => a.DeferredSince), Is.All.EqualTo(stamp),
                "neither the recovery nor the new episode may reset the deferral's age.");
            Assert.That(beforeRun.Last().Decision, Is.EqualTo(EstateAdmissionDecision.Overdue));
            Assert.That(ran[0], Is.GreaterThanOrEqualTo(stamp + MaxDeferral));
            Assert.That(ran[0], Is.LessThan(stamp + MaxDeferral + Floor),
                "it runs at the first re-check past the first deferral plus the maximum deferral.");
        });
    }

    [Test]
    public async Task A_resume_spreads_deferred_trees_over_the_resume_window_instead_of_collecting_them_together()
    {
        // Paced resume (#3402): eight trees deferred together must not all be
        // collected on the re-check that finds the target recovered.
        var trees = Enumerable.Range(0, 8).Select(i => $"tree-{i}").ToArray();
        var ran = new List<(string Tree, DateTimeOffset At)>();
        var time = new VirtualTimeProvider();
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                lock (ran)
                {
                    ran.Add((call.ArgAt<string>(0), time.GetUtcNow()));
                }

                return Task.FromResult(Report(entriesTrimmed: 0));
            });
        var gate = new ScriptedLoadGate(time, MaxDeferral);
        gate.Set(CensusTarget, EstateLoadState.Shedding);

        var options = Adaptive();
        var scheduler = CreateSheddingScheduler(FactoryWithTrees(trees), gc, options, time, gate);
        await StartAndRunFirstPassAsync(scheduler, time);
        Assert.That(ran, Is.Empty, "Precondition: every tree is deferred.");

        gate.Set(CensusTarget, EstateLoadState.Normal);
        await TickAsync(time);
        var resumedAt = time.GetUtcNow();
        Assert.That(ran, Is.Empty, "the re-check that finds the target recovered spreads the trees rather than collecting them.");

        var guard = 0;
        while (ran.Count < trees.Length && ++guard < 100)
        {
            await TickAsync(time);
        }

        await scheduler.StopAsync(CancellationToken.None);

        var window = options.EstateLoadSheddingRecoveryWindow;
        Assert.Multiple(() =>
        {
            Assert.That(ran.Select(r => r.Tree), Is.EquivalentTo(trees), "every deferred tree is collected once it comes due.");
            Assert.That(ran.Select(r => r.At), Is.All.InRange(resumedAt + TimeSpan.FromTicks(1), resumedAt + window),
                "each lands inside the resume window.");
            Assert.That(ran.Select(r => r.At).Distinct().Count(), Is.GreaterThan(1),
                "a resume that collects every deferred tree at one instant is the herd #3402 forbids.");
        });
    }

    [Test]
    public async Task A_shedding_wal_target_skips_its_partitions_without_relaxing_the_tree_and_its_skip_runs_overdue()
    {
        // The census target is clean, so the pass runs; only the WAL account
        // sheds. The pass skips that account's partitions, keeps the tree's
        // interval (it learned nothing about them), carries the account's
        // deferral stamp to the next pass, and runs them overdue.
        var collected = new List<bool>();
        var time = new VirtualTimeProvider();
        var gc = PartitionedGc(() => Report(entriesTrimmed: 0), collected);
        var gate = new ScriptedLoadGate(time, MaxDeferral);
        gate.Set(WalAccount, EstateLoadState.Shedding);

        var scheduler = CreateSheddingScheduler(FactoryWithTrees("alpha"), gc, Adaptive(), time, gate);
        await StartAndRunFirstPassAsync(scheduler, time);

        await gc.DidNotReceive().RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>());
        Assert.Multiple(() =>
        {
            Assert.That(collected, Is.EqualTo(new[] { false }), "the shedding account's partitions are skipped.");
            Assert.That(time.LastScheduledDelay, Is.EqualTo(Floor), "a pass that skipped partitions keeps its interval rather than relaxing.");
        });

        await AdvanceAtLeastAsync(time, MaxDeferral);
        var walAsks = gate.AsksOf(EstateWorkKind.WalGcPass).Where(a => a.Targets.SequenceEqual(new[] { WalAccount })).ToArray();
        await scheduler.StopAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(walAsks.Skip(1).Select(a => a.DeferredSince), Is.All.EqualTo(walAsks[0].At),
                "the account's deferral stamp is carried from pass to pass.");
            Assert.That(collected, Does.Contain(true), "the skipped partitions run once their deferral is overdue.");
            Assert.That(walAsks.Count(a => a.Decision == EstateAdmissionDecision.Overdue), Is.EqualTo(1));
            Assert.That(gate.TokensReleased, Is.EqualTo(1));
        });
    }

    [Test]
    public async Task Reactivation_drives_wait_while_a_target_they_touch_sheds_and_run_under_the_pass_token_once_it_is_overdue()
    {
        // The blocked tree's census target is clean, but its WAL account sheds,
        // and a drive replays that account's WAL. The drive waits, uncharged,
        // past the minimum block age; once the pass's skip of that account is
        // overdue the pass holds the account's trickle token, which covers the
        // drive too, so it runs then rather than queueing behind its own pass.
        var time = new VirtualTimeProvider();
        var gc = PartitionedGc(() => BlockedReportNaming(BlockedConsumerId()));
        var (factory, leaf) = FactoryWithBlockedLeaf(StrandedTree);
        var gate = new ScriptedLoadGate(time, MaxDeferral);
        gate.Set(WalAccount, EstateLoadState.Shedding);

        var scheduler = CreateSheddingScheduler(factory, gc, Adaptive(), time, gate);
        await StartAndRunFirstPassAsync(scheduler, time);
        var firstPass = time.GetUtcNow();

        await AdvanceAtLeastAsync(time, TimeSpan.FromMinutes(10));
        await leaf.DidNotReceive().DriveStarvedCheckpointAsync();
        var deferredDrives = gate.AsksOf(EstateWorkKind.GcReactivationDrive);
        Assert.Multiple(() =>
        {
            Assert.That(deferredDrives, Is.Not.Empty, "a drive past the minimum block age asks the gate.");
            Assert.That(deferredDrives.Select(a => a.Decision), Is.All.EqualTo(EstateAdmissionDecision.Defer));
            Assert.That(deferredDrives[0].Targets, Is.EquivalentTo(new[] { CensusTarget, WalAccount }),
                "a drive touches the census target and every WAL account the pass read.");
            Assert.That(deferredDrives.Skip(1).Select(a => a.DeferredSince), Is.All.EqualTo(deferredDrives[0].At));
        });

        await AdvanceAtLeastAsync(time, firstPass + MaxDeferral + Floor - time.GetUtcNow());
        await scheduler.StopAsync(CancellationToken.None);

        await leaf.Received(1).DriveStarvedCheckpointAsync();
        var admitted = gate.AsksOf(EstateWorkKind.GcReactivationDrive).Last();
        Assert.Multiple(() =>
        {
            Assert.That(admitted.Decision, Is.EqualTo(EstateAdmissionDecision.Admit));
            Assert.That(admitted.Targets, Is.EqualTo(new[] { CensusTarget }),
                "the account whose token the overdue pass holds no longer gates its own drives.");
        });
    }

    /// <summary>
    /// Reads the virtual clock but never fires a timer, so a real governor
    /// sharing it arms nothing the scheduler harness synchronises on. The
    /// governor evaluates its targets on every admission, so its window timer
    /// is not needed.
    /// </summary>
    private sealed class ClockOnlyTimeProvider(TimeProvider clock) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => clock.GetUtcNow();

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) => new InertTimer();

        private sealed class InertTimer : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period) => true;

            public void Dispose()
            {
            }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }

    [Test]
    public async Task Overdue_passes_take_the_census_trickle_token_oldest_first_whatever_the_registry_order()
    {
        // The real governor, its census target shedding for the whole test. Two
        // trees are deferred a minute apart, "old" first, and the registry lists
        // "young" first. While another overdue item holds the target's single
        // trickle token both become overdue and queue for it; once it is
        // returned, the older deferral runs first even though the younger tree
        // asks first on every pass - which holds only if each re-check carries
        // the tree's first deferral stamp.
        var ran = new List<string>();
        var time = new VirtualTimeProvider();
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                lock (ran)
                {
                    ran.Add(call.ArgAt<string>(0));
                }

                return Task.FromResult(Report(entriesTrimmed: 0));
            });

        var governorOptions = new LatticeOptions { EstateLoadSheddingRecoveryWindow = TimeSpan.FromHours(4) };
        using var governor = new EstateLoadGovernor(
            governorOptions,
            Microsoft.Extensions.Logging.Abstractions.NullLogger<EstateLoadGovernor>.Instance,
            new ClockOnlyTimeProvider(time));
        governor.ReportTrip(CensusTarget, EstateLoadCause.StorageStall, "census stalled");

        string[] trees = ["old"];
        var scheduler = CreateSheddingScheduler(FactoryFor(() => trees), gc, Adaptive(), time, governor);
        await StartAndRunFirstPassAsync(scheduler, time);
        var oldDeferredAt = time.GetUtcNow();
        await TickAsync(time);
        trees = ["young", "old"];
        await TickAsync(time);

        // Another overdue item takes the census target's token shortly before
        // either tree is overdue - well inside the token's lease, which would
        // otherwise reclaim it - and holds it until both have queued for it.
        await AdvanceAtLeastAsync(time, oldDeferredAt + MaxDeferral - TimeSpan.FromMinutes(1) - time.GetUtcNow());
        Assert.That(ran, Is.Empty, "Precondition: neither tree is overdue yet.");
        var holder = governor.TryAdmit(EstateWorkKind.StorageUsagePoll, CensusTarget, time.GetUtcNow() - MaxDeferral - MaxDeferral);
        Assert.That(holder.Decision, Is.EqualTo(EstateAdmissionDecision.Overdue), "Precondition: the holder took the token.");
        await AdvanceAtLeastAsync(time, TimeSpan.FromMinutes(3));
        Assert.That(ran, Is.Empty, "no deferred pass runs while another item holds the trickle token.");

        holder.Dispose();
        var guard = 0;
        while (ran.Count < 2 && ++guard < 10)
        {
            await TickAsync(time);
        }

        await scheduler.StopAsync(CancellationToken.None);

        Assert.That(ran, Is.EqualTo(new[] { "old", "young" }),
            "the older deferral takes the returned token first, though the younger tree asks first.");
    }

    [Test]
    public void The_coordinated_orphan_sweep_asks_for_a_census_admission_and_carries_its_stamp()
    {
        // The sweep reads the grain-state census on its coordinator grain's
        // timer, outside any pass, so the scheduler answers for it as it does
        // for a pass: one WalGcPass item on the census target.
        var time = new VirtualTimeProvider();
        var gate = new ScriptedLoadGate(time, MaxDeferral);
        gate.Set(CensusTarget, EstateLoadState.Shedding);
        IWalOrphanPinSweepRunner runner = CreateSheddingScheduler(
            FactoryWithTrees(), Substitute.For<ILatticeWalGc>(), Adaptive(), time, gate);

        var deferred = runner.AdmitSweep(null);
        time.Advance(TimeSpan.FromSeconds(5));
        var stillDeferred = runner.AdmitSweep(deferred.DeferredSince);
        gate.Set(CensusTarget, EstateLoadState.Normal);
        var admitted = runner.AdmitSweep(stillDeferred.DeferredSince);

        var asks = gate.AsksOf(EstateWorkKind.WalGcPass);
        Assert.Multiple(() =>
        {
            Assert.That(deferred.MayRun, Is.False);
            Assert.That(asks.Select(a => a.Targets.Single()), Is.All.EqualTo(CensusTarget));
            Assert.That(asks.Select(a => a.DeferredSince), Is.EqualTo(new DateTimeOffset?[] { null, deferred.DeferredSince, deferred.DeferredSince }));
            Assert.That(stillDeferred.MayRun, Is.False);
            Assert.That(admitted.MayRun, Is.True);
        });

        IWalOrphanPinSweepRunner ungated = CreateScheduler(FactoryWithTrees(), Substitute.For<ILatticeWalGc>(), Adaptive(), time);
        Assert.That(ungated.AdmitSweep(null).Decision, Is.EqualTo(EstateAdmissionDecision.Admit),
            "a scheduler built without a gate never defers the sweep.");
    }

    [Test]
    public void The_scheduler_an_AddLattice_silo_resolves_is_wired_to_the_silos_estate_load_gate()
    {
        // The gate and the target resolver are optional constructor parameters,
        // so a registration that stopped supplying them would switch shedding
        // off silently. Resolve the scheduler exactly as the host does - by type,
        // through its hosted-service registration - and check it holds both.
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(Substitute.For<IGrainFactory>());
        var builder = Substitute.For<ISiloBuilder>();
        builder.Services.Returns(services);
        builder.AddLattice((_, _) => { });
        builder.AddLatticeWalGc();

        var registration = services.Single(d =>
            d.ServiceType == typeof(Microsoft.Extensions.Hosting.IHostedService)
            && d.ImplementationType == typeof(LatticeWalGcScheduler));
        IServiceCollection schedulerOnly = new ServiceCollection();
        foreach (var descriptor in services)
        {
            if (descriptor.ServiceType != typeof(Microsoft.Extensions.Hosting.IHostedService) || ReferenceEquals(descriptor, registration))
            {
                schedulerOnly.Add(descriptor);
            }
        }

        using var provider = schedulerOnly.BuildServiceProvider();
        var scheduler = provider.GetServices<Microsoft.Extensions.Hosting.IHostedService>().OfType<LatticeWalGcScheduler>().Single();

        Assert.Multiple(() =>
        {
            Assert.That(scheduler.EstateLoadGate, Is.Not.Null.And.SameAs(provider.GetRequiredService<IEstateLoadGate>()),
                "the scheduler must be built with the silo's estate load gate.");
            Assert.That(scheduler.StorageTargets, Is.Not.Null.And.SameAs(provider.GetRequiredService<StorageTargetResolver>()),
                "and with its storage target resolver, or no census target can ever shed.");
            Assert.That(provider.GetRequiredService<IWalOrphanPinSweepRunner>(), Is.SameAs(scheduler),
                "the coordinated orphan sweep asks the same scheduler, and so the same gate.");
        });
    }

    [Test]
    [NonParallelizable]
    public async Task Reactivation_fan_out_is_one_while_a_target_of_the_drives_sheds()
    {
        // Four floor holders behind a GC share of eight would launch together.
        // While the census target sheds they run one at a time - here under the
        // overdue pass's token, with an immediate maximum deferral so every
        // other pass is overdue.
        var storage = new LeafStateBook();
        var pins = new FakePinStore();
        for (var i = 0; i < 4; i++)
        {
            storage.PutLive(LivenessLeafGrainId(i), OrphanSweepTree);
            pins.Seed(OrphanSweepTree, LivenessConsumerId(i), UsablePin, FloorOffset + (i * 10));
        }

        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromResult(OverCeilingReport()));

        var leaves = new OneAtATimeLeafBook();
        var factory = FactoryWithTrees(OrphanSweepTree);
        factory.GetGrain<IBPlusLeafGrain>(Arg.Any<GrainId>())
            .Returns(call => leaves.For(call.ArgAt<GrainId>(0)));
        factory.GetGrain<IWalMaterialiserPinGrain>(Arg.Any<string>())
            .Returns(call => pins.For(call.ArgAt<string>(0)));

        BPlusLeafGrain.SeedReplayAdmissionStateForTest(ceiling: 16, queued: 0);
        try
        {
            Assert.That(BPlusLeafGrain.SweepStarvationShare, Is.GreaterThan(1), "Precondition: the share alone would launch the touches together.");

            var time = new VirtualTimeProvider();
            var gate = new ScriptedLoadGate(time, TimeSpan.Zero);
            gate.Set(CensusTarget, EstateLoadState.Shedding);
            var scheduler = CreateSheddingScheduler(
                factory, gc, OrphanSweepOptions(walPartitions: 1), time, gate, leafStateStorage: storage);

            await StartAndRunFirstPassAsync(scheduler, time);
            await AdvanceAtLeastAsync(time, PastMinBlockAge + TimeSpan.FromMinutes(2));
            await scheduler.StopAsync(CancellationToken.None);

            Assert.Multiple(() =>
            {
                Assert.That(leaves.Driven.Distinct(), Is.EquivalentTo(Enumerable.Range(0, 4).Select(LivenessLeafGrainId)),
                    "every floor holder is still driven.");
                Assert.That(leaves.MaxInFlight, Is.EqualTo(1), "while a target of the drives sheds, they run one at a time.");
                Assert.That(leaves.Refused, Is.Zero);
            });
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }
}
